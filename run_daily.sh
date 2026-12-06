#!/usr/bin/env bash
# run_daily.sh - DRK VSSL daily pipeline: Phases 1-4, then the maps.
#
#   1. Sync AIS Parquet from Google Drive   (rclone copy gdrive:drk-vssl/ais ./data/ais)
#   2. Audit the data                       (audit_phase1.py)
#   3. Detect dark gaps                     (detect_gaps_phase1.py)
#   4. Phase 2 SAR: fetch new Sentinel-1 crops, detect ships, match to AIS
#   5. Phase 3-1 anchorages                 (build_anchorages_phase3.py)
#   6. Phase 3-2 AIS analytics              (ais_analytics_phase3.py)
#   7. Phase 4 review queue + optical check (review_queue_phase4.py, fetch_s2_optical_phase4.py)
#   8. Maps, always last                    (map/build_map.py: local map + anonymized --public map)
#
# map/build_map.py is the only map builder. It runs last so the map always carries
# the Phase 2 SAR detections and the Phase 3/4 outputs from this run.
#
# Usage:
#   ./run_daily.sh                 # everything
#   ./run_daily.sh --no-sync       # skip the download, re-run on local data
#   ./run_daily.sh --no-sar        # skip the Sentinel downloads (step 4 and the optical part of 7)
#   ./run_daily.sh --phase1-only   # steps 1-3, then the maps (Phase 1 layers only)
#
# Steps 4 and 7 need Copernicus keys (see .env.example). They are read from
# ~/.config/drk-vssl/cdse.env, outside the repo (override with CDSE_ENV=/path);
# a git-ignored ./.env in the repo is used only if that file is missing. Without keys they
# are skipped and the maps are built without new SAR / review layers.
# A failed Sentinel download (step 4, optical part of 7) only warns, so the maps are
# still built; any other failed step stops the run.
#
# Environment overrides:
#   SAR_CENTER="1.85 104.75"   fixed crop centre "LAT LON" (keep it fixed: Phase 4
#                              persistence compares the same spot across passes)
#   CDSE_ENV=/path/to/file     Copernicus keys file (default ~/.config/drk-vssl/cdse.env)
#   PYTHON=/path/to/python     default: .venv/bin/python if present, else python3
#
# Works with the stock macOS bash 3.2.

set -euo pipefail

# Always run from the folder this script lives in.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

RCLONE_SRC="gdrive:drk-vssl/ais"
AIS_PARQUET="./data/ais/parquet"
SAR_DIR="./data/sar"
SAR_OUT="./outputs/sar"
OSM_ANCHOR_RAW="./data/osm_anchorages_raw.json"
COAST_MASK="./masks/osm_coast_ports.geojson"
REVIEW_DB="./outputs/review_queue/review_queue.sqlite"
MAP_LOCAL="./outputs/opl_map_phase1.html"
MAP_PUBLIC="./outputs/opl_map_public.html"
SAR_CENTER="${SAR_CENTER:-1.85 104.75}"
TOTAL=8

DO_SYNC=1
DO_SAR=1
PHASE1_ONLY=0

usage() {
  sed -n '2,33p' "$0" | sed 's/^# \{0,1\}//'
}

for arg in "$@"; do
  case "$arg" in
    --no-sync) DO_SYNC=0 ;;
    --no-sar) DO_SAR=0 ;;
    --phase1-only) PHASE1_ONLY=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $arg" >&2; usage >&2; exit 2 ;;
  esac
done
[ "$PHASE1_ONLY" -eq 1 ] && TOTAL=4

if [ -n "${PYTHON:-}" ]; then
  PY="$PYTHON"
elif [ -x ./.venv/bin/python ]; then
  PY="./.venv/bin/python"
else
  PY="python3"
fi

step() {
  echo
  echo "==> [$1/$TOTAL] $2"
}

warn() {
  echo "    WARNING: $*" >&2
}

fail() {
  echo
  echo "FAILED: step $CURRENT_STEP did not finish. Fix the error above and re-run." >&2
}
CURRENT_STEP=0
trap 'rc=$?; if [ "$rc" -ne 0 ] && [ "$CURRENT_STEP" -gt 0 ]; then fail; fi' EXIT

START=$SECONDS
echo "DRK VSSL daily run - $(date '+%Y-%m-%d %H:%M:%S %Z')"
echo "Folder: $SCRIPT_DIR"
echo "Python: $PY"

# Pre-flight: fail fast with a clear hint instead of a Python traceback.
if ! "$PY" -c "import duckdb, h3, pandas, pyarrow" >/dev/null 2>&1; then
  echo "Missing Python packages. Run:  $PY -m pip install -r requirements.txt" >&2
  exit 1
fi
if [ "$PHASE1_ONLY" -eq 0 ] && ! "$PY" -c "import shapely, pyproj, numpy" >/dev/null 2>&1; then
  echo "Missing Python packages for Phases 3-4. Run:  $PY -m pip install -r requirements.txt" >&2
  echo "(or run with --phase1-only)" >&2
  exit 1
fi

# Copernicus keys live outside the repo so they can never be committed.
CDSE_ENV="${CDSE_ENV:-$HOME/.config/drk-vssl/cdse.env}"
if [ ! -f "$CDSE_ENV" ] && [ -f ./.env ]; then CDSE_ENV="./.env"; fi

# True when the keys file holds a non-empty Copernicus client id and secret.
have_cdse_keys() {
  [ -f "$CDSE_ENV" ] &&
    grep -Eq '^[[:space:]]*SH_CLIENT_ID[[:space:]]*=[[:space:]]*[^[:space:]#]' "$CDSE_ENV" &&
    grep -Eq '^[[:space:]]*SH_CLIENT_SECRET[[:space:]]*=[[:space:]]*[^[:space:]#]' "$CDSE_ENV"
}

# ---------------------------------------------------------------- Phase 1 --
CURRENT_STEP=1
if [ "$DO_SYNC" -eq 1 ]; then
  step 1 "Syncing $RCLONE_SRC -> ./data/ais"
  if ! command -v rclone >/dev/null 2>&1; then
    echo "rclone not found. Install it (brew install rclone) or run with --no-sync." >&2
    exit 1
  fi
  mkdir -p ./data/ais
  rclone copy "$RCLONE_SRC" ./data/ais --progress
else
  step 1 "Sync skipped (--no-sync), using local ./data/ais"
fi

CURRENT_STEP=2
step 2 "Auditing data (audit_phase1.py)"
"$PY" audit_phase1.py

CURRENT_STEP=3
step 3 "Detecting dark gaps (detect_gaps_phase1.py)"
"$PY" detect_gaps_phase1.py

SAR_STATUS="not run"
P4_STATUS="not run"

if [ "$PHASE1_ONLY" -eq 0 ]; then

# ---------------------------------------------------------------- Phase 2 --
# Every sub-step here can fail on the network. Warn and move on so the
# Phase 3-4 outputs and the maps are still built from what is already on disk.
CURRENT_STEP=4
step 4 "Phase 2 SAR: fetch Sentinel-1 crops, detect, match to AIS"
sar_phase() {
  if [ "$DO_SAR" -eq 0 ]; then
    echo "    Skipped (--no-sar)."; SAR_STATUS="skipped (--no-sar)"; return 0
  fi
  if ! have_cdse_keys; then
    echo "    Skipped: no Copernicus keys in $CDSE_ENV (fill in SH_CLIENT_ID / SH_CLIENT_SECRET, see .env.example)."
    SAR_STATUS="skipped (no Copernicus keys)"; return 0
  fi

  # One-time: coastline/port mask, so the detector does not flag the shore.
  if [ ! -f "$COAST_MASK" ]; then
    echo "    Building coastline/port mask (one-time, live Overpass call)"
    if ! "$PY" masks_phase2a.py --fetch-osm --init-manual-mask; then
      warn "could not build $COAST_MASK; skipping SAR so the coastline is not flagged as ships."
      SAR_STATUS="FAILED (coast mask)"; return 0
    fi
  fi

  # Passes inside the AIS window only: matching needs AIS around the pass time.
  local first last pass_dates d n_new=0 n_fail=0 tif stem
  first=$(ls -1 "$AIS_PARQUET/ais_positions" 2>/dev/null | sed -n 's/^date=//p' | sort | head -1)
  last=$(ls -1 "$AIS_PARQUET/ais_positions" 2>/dev/null | sed -n 's/^date=//p' | sort | tail -1)
  if [ -z "$first" ]; then
    warn "no AIS date folders under $AIS_PARQUET/ais_positions; skipping SAR."
    SAR_STATUS="skipped (no AIS)"; return 0
  fi
  echo "    Listing Sentinel-1 passes $first .. $last"
  if ! pass_dates=$("$PY" fetch_sar_phase2a.py --env "$CDSE_ENV" --list-passes --json --start "$first" --end "$last" |
       "$PY" -c 'import json,sys; print("\n".join(sorted({p["acquisition_utc"][:10] for p in json.load(sys.stdin)})))'); then
    warn "could not list Sentinel-1 passes; skipping SAR fetch this run."
    SAR_STATUS="FAILED (pass list)"; return 0
  fi

  # Existing crops are skipped by fetch_sar_phase2a.py, so only new passes download.
  # shellcheck disable=SC2086
  for d in $pass_dates; do
    "$PY" fetch_sar_phase2a.py --env "$CDSE_ENV" --crop-center $SAR_CENTER --date "$d" || {
      rc=$?
      if [ "$rc" -eq 2 ]; then echo "    $d: no pass covers $SAR_CENTER"; else warn "crop fetch failed for $d"; n_fail=$((n_fail + 1)); fi
    }
  done

  # Detect only crops that have no detections file yet.
  mkdir -p "$SAR_OUT"
  for tif in "$SAR_DIR"/*/*.tif; do
    [ -f "$tif" ] || continue
    stem=$(basename "$tif" .tif)
    if [ ! -f "$SAR_OUT/detections_$stem.parquet" ]; then
      if "$PY" detect_sar_phase2a.py "$tif"; then n_new=$((n_new + 1)); else warn "detection failed on $tif"; n_fail=$((n_fail + 1)); fi
    fi
  done

  # Re-match every pass (cheap), so late-arriving AIS is picked up.
  set -- "$SAR_OUT"/detections_*.parquet
  if [ -f "$1" ]; then
    if ! "$PY" match_sar_ais_phase2b.py "$@"; then
      warn "SAR-AIS matching failed"; n_fail=$((n_fail + 1))
    fi
  else
    echo "    No SAR detections yet."
  fi

  if [ "$n_fail" -gt 0 ]; then SAR_STATUS="ran with $n_fail warning(s), $n_new new crop(s) detected"
  else SAR_STATUS="ok, $n_new new crop(s) detected"; fi
}
sar_phase

# ---------------------------------------------------------------- Phase 3 --
CURRENT_STEP=5
step 5 "Phase 3-1 anchorages (build_anchorages_phase3.py)"
if [ -f "$OSM_ANCHOR_RAW" ]; then
  "$PY" build_anchorages_phase3.py --osm-file "$OSM_ANCHOR_RAW"
else
  echo "    First run: fetching OSM anchorages (live Overpass call), saved to $OSM_ANCHOR_RAW"
  mkdir -p "$(dirname "$OSM_ANCHOR_RAW")"
  "$PY" build_anchorages_phase3.py --fetch-osm --save-osm-raw "$OSM_ANCHOR_RAW"
fi

CURRENT_STEP=6
step 6 "Phase 3-2 AIS analytics (ais_analytics_phase3.py)"
"$PY" ais_analytics_phase3.py

# ---------------------------------------------------------------- Phase 4 --
CURRENT_STEP=7
step 7 "Phase 4 review queue + optical check"
set -- "$SAR_OUT"/matched_*.parquet
if [ -f "$1" ]; then
  "$PY" review_queue_phase4.py --ingest
  P4_STATUS="queue updated"
  if [ "$DO_SAR" -eq 1 ] && have_cdse_keys && [ -f "$REVIEW_DB" ]; then
    if "$PY" fetch_s2_optical_phase4.py --env "$CDSE_ENV"; then
      P4_STATUS="queue updated, optical checked"
    else
      warn "Sentinel-2 optical check failed; the queue is still updated."
      P4_STATUS="queue updated, optical FAILED"
    fi
  fi
else
  echo "    Skipped: no matched SAR passes in $SAR_OUT yet."
  P4_STATUS="skipped (no SAR matches)"
fi

fi  # PHASE1_ONLY

# ------------------------------------------------------------------- Maps --
# Always the final step, so every layer the run produced is on the map.
CURRENT_STEP=$TOTAL
step "$TOTAL" "Building maps (map/build_map.py): local + anonymized public"
"$PY" map/build_map.py
"$PY" map/build_map.py --public
for m in "$MAP_LOCAL" "$MAP_PUBLIC"; do
  if [ ! -f "$m" ]; then
    echo "Map file not found at $m" >&2
    exit 1
  fi
done

CURRENT_STEP=0
ELAPSED=$((SECONDS - START))

echo
echo "==> Done: $TOTAL steps finished in ${ELAPSED}s"
if [ "$DO_SYNC" -eq 1 ]; then echo "    Sync:     ran"; else echo "    Sync:     skipped"; fi
if [ -f ./outputs/dark_events_phase1.csv ]; then
  # Data rows in the gap CSV (header excluded).
  GAPS=$(($(wc -l < ./outputs/dark_events_phase1.csv) - 1))
  echo "    Gaps:     $GAPS rows in ./outputs/dark_events_phase1.csv"
fi
if [ "$PHASE1_ONLY" -eq 0 ]; then
  echo "    SAR:      $SAR_STATUS"
  echo "    Review:   $P4_STATUS"
fi
echo "    Map:      $SCRIPT_DIR/outputs/opl_map_phase1.html   (local only: real MMSIs, never share)"
echo "    Public:   $SCRIPT_DIR/outputs/opl_map_public.html   (anonymized, no live positions)"
