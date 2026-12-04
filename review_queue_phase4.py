#!/usr/bin/env python3
"""
review_queue_phase4.py - Phase 4-1: persistent SAR target Review Queue.

Input : outputs/sar/matched_<stem>.parquet  (match_sar_ais_phase2b.py), one per S1 pass.
Output: outputs/review_queue/review_queue.sqlite          persistent queue (SQLite)
        outputs/review_queue/evidence/<target_id>.json    evidence bundle per queued target
        outputs/review_queue/monitored_stationary_vessels.geojson  (on STATIONARY disposition)
        masks/manual_infra_mask.geojson                   (append ONLY on VERIFIED_UNLISTED_INFRA)

Persistence (pre-registered, fixed, do NOT tune). Same code path as Phase 2B
benchmark_phase2b.persistence():
  UNMATCHED_SAR_TARGET detections clustered across time-ordered passes in UTM 48N
  (EPSG:32648). Watch circle centre = FIRST sighting, radius 500 m, never moves
  (no chain drift; > 500 m from first sighting starts a new circle). 1-to-1
  assignment per pass. Queue when hit in >= 3 of the last 4 passes whose crop
  bbox COVERS the circle centre (non-covering passes never dilute the window).
  Observable label only: PERSISTENT_UNVERIFIED_TARGET.

SAR classification priors (guidance only, never a gate, never auto-masks):
  LIKELY_UNLISTED_INFRA     centroid_spread_m <= 50 and heading_var_deg <= 5
  LIKELY_STATIONARY_VESSEL  50 < centroid_spread_m <= 500, heading_var_deg >= 20,
                            mean hull aspect (est_length_m / est_width_m) >= 3
  AMBIGUOUS                 everything else
  heading_var_deg = axial circular std dev (doubled-angle method), so 0 and 180
  deg are the same hull orientation.

Human disposition (only a human sets it, via --dispose):
  VERIFIED_UNLISTED_INFRA      -> 150 m buffer polygon appended once (by target_id)
                                  to --manual-mask (atomic write)
  STATIONARY_UNMATCHED_VESSEL  -> never masked; added to monitored list (200 m watch)
  DEFERRED_CLOUD_COVER         -> never masked; stays in queue for optical re-check
  PENDING                      -> reset; never masked
  Changing a disposition removes the target from the layer it no longer belongs to.

Re-ingest is idempotent: sighting stats update, human fields (disposition,
reviewer_notes, s2_optical_chip_path, optical_status) are never overwritten.

Never writes Phase 1/2/3 outputs, anchorages.geojson or anchorages_phase3.geojson.
Python 3.10+ compatible. No network calls.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from pyproj import Transformer
from shapely.geometry import Point, mapping

import benchmark_phase2b as bench
import masks_phase2a as masks

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_SAR_DIR = SCRIPT_DIR / "outputs" / "sar"
DEFAULT_OUT_DIR = SCRIPT_DIR / "outputs" / "review_queue"
DEFAULT_DB_PATH = DEFAULT_OUT_DIR / "review_queue.sqlite"
DEFAULT_EVIDENCE_DIR = DEFAULT_OUT_DIR / "evidence"
DEFAULT_MONITORED_PATH = DEFAULT_OUT_DIR / "monitored_stationary_vessels.geojson"
DEFAULT_MANUAL_MASK = SCRIPT_DIR / "masks" / masks.MANUAL_FILE
METRIC_CRS = "EPSG:32648"

# ---- Pre-registered constants (do NOT tune) ----
PERSISTENT_MIN_PASSES = bench.PERSISTENT_MIN_PASSES          # 3
PERSISTENT_LAST_N_PASSES = bench.PERSISTENT_LAST_N_PASSES    # 4
PERSISTENT_WATCH_CIRCLE_M = bench.PERSISTENT_WATCH_CIRCLE_M  # 500.0
INFRA_MAX_SPREAD_M = 50.0
INFRA_MAX_HEADING_VAR_DEG = 5.0
VESSEL_MIN_HEADING_VAR_DEG = 20.0
VESSEL_MIN_ASPECT = 3.0
INFRA_BUFFER_M = masks.GFW_BUFFER_M                          # 150.0, same as GFW infra
MONITOR_RADIUS_M = 200.0

LABEL_UNMATCHED = bench.LABEL_UNMATCHED
LABEL_PERSISTENT = "PERSISTENT_UNVERIFIED_TARGET"
PRIOR_INFRA = "LIKELY_UNLISTED_INFRA"
PRIOR_VESSEL = "LIKELY_STATIONARY_VESSEL"
PRIOR_AMBIGUOUS = "AMBIGUOUS"
OPTICAL_STATUSES = ("CLEAR", "CLOUD_BLOCKED", "NOT_FOUND")
DISPOSITIONS = ("PENDING", "VERIFIED_UNLISTED_INFRA", "STATIONARY_UNMATCHED_VESSEL", "DEFERRED_CLOUD_COVER")

# Files this script must never write.
PROTECTED_NAMES = {"anchorages.geojson", "anchorages_phase3.geojson", "osm_coast_ports.geojson",
                   "gfw_offshore_infra.geojson", "dark_events_phase1.csv", "dark_events_phase1.parquet",
                   "h3_coverage_phase1.parquet", "opl_map_phase1.html",
                   "benchmark_summary_phase2b.json", "benchmark_summary_phase2b.md"}
PROTECTED_PREFIXES = ("matched_", "ais_truth_", "detections_", "s1_grd_")
PROTECTED_DIRS = ("ais_phase3", "sar")

_TO_M = Transformer.from_crs("EPSG:4326", METRIC_CRS, always_xy=True)
_TO_LL = Transformer.from_crs(METRIC_CRS, "EPSG:4326", always_xy=True)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS review_queue (
    target_id              TEXT PRIMARY KEY,
    lat                    REAL NOT NULL,
    lon                    REAL NOT NULL,
    centroid_spread_m      REAL,
    centroid_std_m         REAL,
    heading_var_deg        REAL,
    first_seen_ts          TEXT NOT NULL,
    last_seen_ts           TEXT NOT NULL,
    pass_count             INTEGER NOT NULL,
    pass_hit_rate          REAL,
    s1_sar_chip_paths_json TEXT NOT NULL DEFAULT '[]',
    s2_optical_chip_path   TEXT,
    optical_status         TEXT NOT NULL DEFAULT 'NOT_FOUND'
                           CHECK (optical_status IN ('CLEAR','CLOUD_BLOCKED','NOT_FOUND')),
    disposition            TEXT NOT NULL DEFAULT 'PENDING'
                           CHECK (disposition IN ('PENDING','VERIFIED_UNLISTED_INFRA',
                                  'STATIONARY_UNMATCHED_VESSEL','DEFERRED_CLOUD_COVER')),
    reviewer_notes         TEXT,
    classification_prior   TEXT NOT NULL DEFAULT 'AMBIGUOUS'
                           CHECK (classification_prior IN ('LIKELY_UNLISTED_INFRA',
                                  'LIKELY_STATIONARY_VESSEL','AMBIGUOUS')),
    evidence_bundle_path   TEXT
);
CREATE TABLE IF NOT EXISTS target_sightings (
    target_id      TEXT NOT NULL,
    pass_ts_utc    TEXT NOT NULL,
    stem           TEXT,
    detection_id   TEXT,
    lat            REAL,
    lon            REAL,
    dist_from_first_m REAL,
    est_length_m   REAL,
    est_width_m    REAL,
    est_heading_deg REAL,
    chip_path      TEXT,
    coverage_verified INTEGER,
    PRIMARY KEY (target_id, pass_ts_utc)
);
CREATE TABLE IF NOT EXISTS target_meta (
    target_id          TEXT PRIMARY KEY,
    mean_aspect_ratio  REAL,
    covering_passes    INTEGER,
    hits_in_last_window INTEGER,
    window_passes      INTEGER,
    trigger_pass_ts    TEXT,
    confidence         TEXT,
    coverage_verified  INTEGER,
    updated_utc        TEXT
);
CREATE TABLE IF NOT EXISTS disposition_log (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    target_id    TEXT NOT NULL,
    disposition  TEXT NOT NULL,
    reviewer     TEXT,
    notes        TEXT,
    logged_utc   TEXT NOT NULL
);
"""

STAT_COLS = ("lat", "lon", "centroid_spread_m", "centroid_std_m", "heading_var_deg", "first_seen_ts",
             "last_seen_ts", "pass_count", "pass_hit_rate", "s1_sar_chip_paths_json",
             "classification_prior", "evidence_bundle_path")


class ReviewQueueError(ValueError):
    pass


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _f(v) -> float | None:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _bool_db(v):
    return None if v is None else int(bool(v))


# --------------------------------------------------------------------------
# Safety
# --------------------------------------------------------------------------
def guard_write_path(path: Path, allow_manual_mask: bool = False) -> Path:
    """Refuse to write Phase 1/2/3 outputs or protected masks."""
    p = Path(path).resolve()
    name = p.name
    if name in PROTECTED_NAMES or name.startswith(PROTECTED_PREFIXES):
        raise ReviewQueueError(f"refusing to write protected file: {p}")
    if name == masks.MANUAL_FILE and not allow_manual_mask:
        raise ReviewQueueError(f"only the --manual-mask path may be {masks.MANUAL_FILE}: {p}")
    if not allow_manual_mask and p.parent.name == "masks":
        raise ReviewQueueError(f"refusing to write into a masks/ folder: {p}")
    parts = p.parts
    if len(parts) >= 2 and parts[-2] in PROTECTED_DIRS and "outputs" in parts[:-2]:
        raise ReviewQueueError(f"refusing to write into Phase 2/3 output folder: {p}")
    if p.parent.name == "outputs":
        raise ReviewQueueError(f"refusing to write in outputs/ root (Phase 1 lives there): {p}")
    return p


def atomic_write_text(path: Path, text: str) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def atomic_write_json(path: Path, obj) -> None:
    atomic_write_text(path, json.dumps(obj, indent=1, default=str) + "\n")


# --------------------------------------------------------------------------
# Inputs
# --------------------------------------------------------------------------
def find_matched(sar_dir) -> list[Path]:
    d = Path(sar_dir)
    if d.is_file():
        return [d]
    return sorted(p for p in d.glob("matched_*.parquet") if p.is_file())


def load_pass(path: Path) -> dict:
    import pyarrow.parquet as pq
    t = pq.read_table(path)
    meta = bench._meta(t)
    rows = t.to_pylist()
    ts = meta.get("pass_ts_utc")
    if not ts:
        vals = {r.get("pass_ts_utc") for r in rows if r.get("pass_ts_utc")}
        if len(vals) != 1:
            raise ReviewQueueError(f"{path.name}: cannot read one pass_ts_utc")
        ts = vals.pop()
    tsd = bench._parse_ts(ts)
    cov = (meta.get("summary") or {}).get("coverage_verified")
    stem = path.stem[len("matched_"):] if path.stem.startswith("matched_") else path.stem
    return {"stem": stem, "path": str(path), "pass_ts_utc": tsd.strftime("%Y-%m-%dT%H:%M:%SZ"), "ts": tsd,
            "bbox": meta.get("crop_bbox"), "coverage_verified": cov, "rows": rows}


def load_passes(sar_dir) -> list[dict]:
    files = find_matched(sar_dir)
    if not files:
        raise ReviewQueueError(f"no matched_*.parquet in {sar_dir}")
    passes = sorted((load_pass(p) for p in files), key=lambda p: p["ts"])
    seen = {}
    for p in passes:
        if p["pass_ts_utc"] in seen:
            raise ReviewQueueError(f"two files share pass_ts_utc {p['pass_ts_utc']}: "
                                   f"{seen[p['pass_ts_utc']]} and {p['stem']}")
        seen[p["pass_ts_utc"]] = p["stem"]
    # Keys let us map each benchmark hit back to its full matched row.
    for k, p in enumerate(passes):
        p["dets"] = [dict(r, detection_id=f"{k}|{i}", _orig_detection_id=r.get("detection_id"))
                     for i, r in enumerate(p["rows"])]
    return passes


# --------------------------------------------------------------------------
# Stats + priors
# --------------------------------------------------------------------------
def axial_heading_var_deg(headings) -> float | None:
    """Circular std dev (deg) of hull axes; 0 and 180 deg are the same axis."""
    h = [x for x in (_f(v) for v in headings) if x is not None]
    if len(h) < 2:
        return None
    a = np.radians(np.asarray(h) * 2.0)
    R = float(np.hypot(np.mean(np.cos(a)), np.mean(np.sin(a))))
    if R >= 1.0 - 1e-12:
        return 0.0
    if R <= 1e-12:
        return 90.0
    return float(min(90.0, math.degrees(math.sqrt(-2.0 * math.log(R))) / 2.0))


def sighting_stats(lats, lons) -> dict:
    x, y = _TO_M.transform(list(lons), list(lats))
    xy = np.column_stack([np.asarray(x, float), np.asarray(y, float)])
    c = xy.mean(axis=0)
    clon, clat = _TO_LL.transform(float(c[0]), float(c[1]))
    if len(xy) > 1:
        d = np.hypot(xy[:, None, 0] - xy[None, :, 0], xy[:, None, 1] - xy[None, :, 1])
        spread = float(d.max())
    else:
        spread = 0.0
    std = float(np.sqrt(np.mean(np.sum((xy - c) ** 2, axis=1))))
    return {"lat": float(clat), "lon": float(clon), "centroid_spread_m": round(spread, 2),
            "centroid_std_m": round(std, 2)}


def mean_aspect(lengths, widths) -> float | None:
    r = [L / W for L, W in zip((_f(v) for v in lengths), (_f(v) for v in widths))
         if L is not None and W is not None and L > 0 and W > 0]
    return round(float(np.mean(r)), 3) if r else None


def classify_prior(spread_m: float | None, heading_var: float | None, aspect: float | None) -> str:
    if spread_m is None:
        return PRIOR_AMBIGUOUS
    if spread_m <= INFRA_MAX_SPREAD_M and heading_var is not None and heading_var <= INFRA_MAX_HEADING_VAR_DEG:
        return PRIOR_INFRA
    if (INFRA_MAX_SPREAD_M < spread_m <= PERSISTENT_WATCH_CIRCLE_M and heading_var is not None
            and heading_var >= VESSEL_MIN_HEADING_VAR_DEG and aspect is not None and aspect >= VESSEL_MIN_ASPECT):
        return PRIOR_VESSEL
    return PRIOR_AMBIGUOUS


def coverage_flag(values) -> bool | None:
    vals = list(values)
    if any(v is False for v in vals):
        return False
    if vals and all(v is True for v in vals):
        return True
    return None


def confidence_level(prior: str, pass_count: int, window_hits: int, coverage: bool | None) -> str:
    if coverage is False or prior == PRIOR_AMBIGUOUS:
        return "Low"
    if coverage is True and window_hits >= PERSISTENT_LAST_N_PASSES and pass_count >= PERSISTENT_LAST_N_PASSES:
        return "High"
    return "Medium"


def time_offset_stats(ts_list: list[datetime]) -> dict:
    ts = sorted(ts_list)
    offs = [(t - ts[0]).total_seconds() for t in ts]
    gaps = [b - a for a, b in zip(offs, offs[1:])]
    return {"n_sightings": len(ts), "offsets_from_first_sec": offs,
            "span_sec": offs[-1] if offs else 0.0,
            "min_interval_sec": min(gaps) if gaps else None,
            "median_interval_sec": float(np.median(gaps)) if gaps else None,
            "max_interval_sec": max(gaps) if gaps else None}


def make_target_id(first_ts: str, lat: float, lon: float) -> str:
    """Stable id: first sighting time + position (adding later passes never changes it)."""
    h = hashlib.sha1(f"{first_ts}|{lat:.6f}|{lon:.6f}".encode()).hexdigest()[:12]
    return f"PUT_{first_ts[:10].replace('-', '')}_{h}"


# --------------------------------------------------------------------------
# Build queue
# --------------------------------------------------------------------------
def build_targets(passes: list[dict]) -> list[dict]:
    clusters = bench.persistence(passes, PERSISTENT_WATCH_CIRCLE_M, PERSISTENT_MIN_PASSES, PERSISTENT_LAST_N_PASSES)
    targets = []
    for c in clusters:
        if not c["triggered"]:
            continue
        ks = sorted(c["hits"])
        sight = []
        for k in ks:
            key = c["hits"][k]["detection_id"]
            i = int(key.split("|")[1])
            r = passes[k]["dets"][i]
            sight.append({"k": k, "pass_ts_utc": passes[k]["pass_ts_utc"], "ts": passes[k]["ts"],
                          "stem": passes[k]["stem"], "detection_id": r.get("_orig_detection_id"),
                          "lat": _f(r.get("lat")), "lon": _f(r.get("lon")),
                          "dist_from_first_m": c["hits"][k]["dist_m"],
                          "est_length_m": _f(r.get("est_length_m")), "est_width_m": _f(r.get("est_width_m")),
                          "est_heading_deg": _f(r.get("est_heading_deg")), "chip_path": r.get("chip_path"),
                          "coverage_verified": passes[k]["coverage_verified"]})
        st = sighting_stats([s["lat"] for s in sight], [s["lon"] for s in sight])
        hv = axial_heading_var_deg(s["est_heading_deg"] for s in sight)
        hv = None if hv is None else round(hv, 3)
        asp = mean_aspect([s["est_length_m"] for s in sight], [s["est_width_m"] for s in sight])
        cover = [k for k, p in enumerate(passes) if k >= c["first_pass"] and bench._covers(p["bbox"], c["lat"], c["lon"])]
        window = cover[-PERSISTENT_LAST_N_PASSES:]
        w_hits = sum(1 for k in window if k in c["hits"])
        prior = classify_prior(st["centroid_spread_m"], hv, asp)
        cov = coverage_flag(s["coverage_verified"] for s in sight)
        first_ts = sight[0]["pass_ts_utc"]
        chips = list(dict.fromkeys(s["chip_path"] for s in sight if s["chip_path"]))
        targets.append({
            "target_id": make_target_id(first_ts, float(c["lat"]), float(c["lon"])),
            "first_lat": float(c["lat"]), "first_lon": float(c["lon"]), **st,
            "heading_var_deg": hv, "mean_aspect_ratio": asp,
            "first_seen_ts": first_ts, "last_seen_ts": sight[-1]["pass_ts_utc"],
            "pass_count": len(sight), "pass_hit_rate": round(w_hits / len(window), 4) if window else None,
            "hits_in_last_window": w_hits, "window_passes": len(window), "covering_passes": len(cover),
            "trigger_pass_ts": c["trigger_pass_ts"], "s1_sar_chip_paths": chips,
            "classification_prior": prior, "coverage_verified": cov,
            "confidence": confidence_level(prior, len(sight), w_hits, cov),
            "time_offsets": time_offset_stats([s["ts"] for s in sight]), "sightings": sight,
        })
    return targets


# --------------------------------------------------------------------------
# SQLite
# --------------------------------------------------------------------------
def connect(db_path: Path) -> sqlite3.Connection:
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(db_path))
    con.row_factory = sqlite3.Row
    con.executescript(SCHEMA_SQL)
    return con


def get_target(con: sqlite3.Connection, target_id: str) -> dict | None:
    r = con.execute("SELECT * FROM review_queue WHERE target_id = ?", (target_id,)).fetchone()
    return dict(r) if r else None


def list_targets(con: sqlite3.Connection, status: str | None = None) -> list[dict]:
    if status:
        rows = con.execute("SELECT * FROM review_queue WHERE disposition = ? ORDER BY first_seen_ts, target_id",
                           (status,)).fetchall()
    else:
        rows = con.execute("SELECT * FROM review_queue ORDER BY first_seen_ts, target_id").fetchall()
    return [dict(r) for r in rows]


def upsert_target(con: sqlite3.Connection, t: dict, bundle_path: str) -> bool:
    """Insert or refresh sighting stats. Never touches human / optical fields. -> True if new."""
    vals = {"lat": round(t["lat"], 7), "lon": round(t["lon"], 7), "centroid_spread_m": t["centroid_spread_m"],
            "centroid_std_m": t["centroid_std_m"], "heading_var_deg": t["heading_var_deg"],
            "first_seen_ts": t["first_seen_ts"], "last_seen_ts": t["last_seen_ts"], "pass_count": t["pass_count"],
            "pass_hit_rate": t["pass_hit_rate"], "s1_sar_chip_paths_json": json.dumps(t["s1_sar_chip_paths"]),
            "classification_prior": t["classification_prior"], "evidence_bundle_path": bundle_path}
    new = get_target(con, t["target_id"]) is None
    cols = ", ".join(("target_id",) + STAT_COLS)
    qs = ", ".join("?" * (len(STAT_COLS) + 1))
    upd = ", ".join(f"{c} = excluded.{c}" for c in STAT_COLS)
    con.execute(f"INSERT INTO review_queue ({cols}) VALUES ({qs}) ON CONFLICT(target_id) DO UPDATE SET {upd}",
                [t["target_id"]] + [vals[c] for c in STAT_COLS])
    con.execute("DELETE FROM target_sightings WHERE target_id = ?", (t["target_id"],))
    con.executemany(
        "INSERT INTO target_sightings VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        [(t["target_id"], s["pass_ts_utc"], s["stem"], s["detection_id"], s["lat"], s["lon"],
          s["dist_from_first_m"], s["est_length_m"], s["est_width_m"], s["est_heading_deg"], s["chip_path"],
          _bool_db(s["coverage_verified"])) for s in t["sightings"]])
    con.execute("INSERT OR REPLACE INTO target_meta VALUES (?,?,?,?,?,?,?,?,?)",
                (t["target_id"], t["mean_aspect_ratio"], t["covering_passes"], t["hits_in_last_window"],
                 t["window_passes"], t["trigger_pass_ts"], t["confidence"], _bool_db(t["coverage_verified"]), _now()))
    return new


# --------------------------------------------------------------------------
# Evidence bundles
# --------------------------------------------------------------------------
def base_caveats(t: dict, row: dict) -> list[str]:
    cav = [
        "Observable label only: an SAR target seen in >= 3 of the last 4 covering passes with no AIS position "
        "within 400 m at pass time. Not proof of a vessel with AIS off.",
        "It can be an unlisted structure, a non-AIS ship, a ghost/sidelobe, or an AIS reception gap.",
        "classification_prior is SAR-geometry guidance only. It is not a decision and never masks anything.",
        "Persistence rule (3 of last 4 covering passes, 500 m fixed watch circle) was pre-registered, not tuned.",
    ]
    if t.get("coverage_verified") is None:
        cav.append("AIS receiver coverage not verified for one or more sightings (no health data).")
    elif t.get("coverage_verified") is False:
        cav.append("AIS receiver had an outage during one or more sightings: unmatched status is weak.")
    oc = t.get("optical_check") or {}
    if oc.get("caveats"):
        cav.extend(oc["caveats"])  # written by fetch_s2_optical_phase4.py (Task 4-2)
    elif row.get("optical_status", "NOT_FOUND") != "CLEAR":
        cav.append(f"Optical check: {row.get('optical_status', 'NOT_FOUND')} (Task 4-2 not run or no clear chip).")
    if t.get("heading_var_deg") is None:
        cav.append("Heading variance unknown (fewer than 2 headings).")
    if t.get("mean_aspect_ratio") is None:
        cav.append("Hull aspect ratio unknown (missing length or width).")
    if t.get("window_passes", 0) < PERSISTENT_LAST_N_PASSES:
        cav.append(f"Only {t.get('window_passes')} covering pass(es) in the current window.")
    return cav


def evidence_bundle(t: dict, row: dict) -> dict:
    return {
        "target_id": t["target_id"], "observable_label": LABEL_PERSISTENT,
        "classification_prior": t["classification_prior"], "confidence": t["confidence"],
        "coverage_verified": t["coverage_verified"],
        "lat": row["lat"], "lon": row["lon"],
        "first_sighting": {"lat": t["first_lat"], "lon": t["first_lon"]},
        "centroid_spread_m": t["centroid_spread_m"], "centroid_std_m": t["centroid_std_m"],
        "heading_var_deg": t["heading_var_deg"], "mean_aspect_ratio": t["mean_aspect_ratio"],
        "first_seen_ts": t["first_seen_ts"], "last_seen_ts": t["last_seen_ts"],
        "pass_count": t["pass_count"], "pass_hit_rate": t["pass_hit_rate"],
        "hits_in_last_window": t["hits_in_last_window"], "window_passes": t["window_passes"],
        "covering_passes": t["covering_passes"], "trigger_pass_ts": t["trigger_pass_ts"],
        "sar_timestamp_offset_sec": t["time_offsets"],
        "s1_sar_chip_paths": t["s1_sar_chip_paths"],
        "s2_optical_chip_path": row.get("s2_optical_chip_path"),
        "optical_status": row.get("optical_status", "NOT_FOUND"),
        "disposition": row.get("disposition", "PENDING"), "reviewer_notes": row.get("reviewer_notes"),
        "sightings": [{k: v for k, v in s.items() if k not in ("k", "ts")} for s in t["sightings"]],
        "rule": {"min_hits": PERSISTENT_MIN_PASSES, "last_n_covering_passes": PERSISTENT_LAST_N_PASSES,
                 "watch_circle_m": PERSISTENT_WATCH_CIRCLE_M, "metric_crs": METRIC_CRS, "anchor": "first sighting"},
        "caveats_json": base_caveats(t, row),
        "generated_utc": _now(),
        **({"optical_check": t["optical_check"]} if t.get("optical_check") else {}),
    }


def _refresh_bundle_fields(path: Path, row: dict) -> None:
    """After a disposition, update human fields in an existing bundle."""
    if not path or not Path(path).is_file():
        return
    b = json.loads(Path(path).read_text(encoding="utf-8"))
    b.update(disposition=row["disposition"], reviewer_notes=row["reviewer_notes"],
             s2_optical_chip_path=row["s2_optical_chip_path"], optical_status=row["optical_status"])
    atomic_write_json(Path(path), b)


# --------------------------------------------------------------------------
# Ingest
# --------------------------------------------------------------------------
def ingest(sar_dir=DEFAULT_SAR_DIR, db_path=DEFAULT_DB_PATH, evidence_dir=DEFAULT_EVIDENCE_DIR) -> dict:
    db_path = guard_write_path(db_path)
    evidence_dir = Path(evidence_dir).resolve()
    guard_write_path(evidence_dir / "x.json")
    passes = load_passes(sar_dir)
    targets = build_targets(passes)
    con = connect(db_path)
    n_new = 0
    try:
        with con:
            for t in targets:
                bp = evidence_dir / f"{t['target_id']}.json"
                n_new += upsert_target(con, t, str(bp))
        for t in targets:
            row = get_target(con, t["target_id"])
            bp = Path(row["evidence_bundle_path"])
            if bp.is_file():  # keep Task 4-2 optical result across re-ingest
                try:
                    old = json.loads(bp.read_text(encoding="utf-8"))
                except ValueError:
                    old = {}
                if old.get("optical_check"):
                    t["optical_check"] = old["optical_check"]
            atomic_write_json(bp, evidence_bundle(t, row))
        total = con.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0]
    finally:
        con.close()
    return {"n_passes": len(passes), "n_queued_this_run": len(targets), "n_new": n_new,
            "n_total_in_db": total, "target_ids": [t["target_id"] for t in targets], "db_path": str(db_path)}


# --------------------------------------------------------------------------
# GeoJSON layers
# --------------------------------------------------------------------------
def _load_fc(path: Path, name: str, rule: str) -> dict:
    path = Path(path)
    if path.is_file():
        fc = json.loads(path.read_text(encoding="utf-8"))
        if fc.get("type") != "FeatureCollection" or not isinstance(fc.get("features"), list):
            raise ReviewQueueError(f"{path} is not a GeoJSON FeatureCollection")
        return fc
    return {"type": "FeatureCollection", "name": name, "features": [],
            "drk_vssl": {"generated_utc": _now(), "rule": rule}}


def _fid(f: dict) -> str | None:
    return (f.get("properties") or {}).get("target_id")


def add_to_manual_mask(path: Path, row: dict, buffer_m: float = INFRA_BUFFER_M,
                       reviewer: str | None = None, note: str | None = None) -> bool:
    """Append a buffered polygon once per target_id. -> True if added."""
    path = guard_write_path(path, allow_manual_mask=True)
    fc = _load_fc(path, "drk_vssl_manual_infra_mask",
                  "Human-verified infrastructure ONLY. Never add anchorages. Coordinates [lon, lat] WGS84.")
    if any(_fid(f) == row["target_id"] for f in fc["features"]):
        return False
    poly = masks.buffer_metric(Point(row["lon"], row["lat"]), buffer_m)
    fc["features"].append({
        "type": "Feature", "id": row["target_id"],
        "properties": {"source": "drk_vssl_phase4_review", "feature_type": "verified_unlisted_infra",
                       "buffer_m": buffer_m, "verified_by": reviewer or "human", "verified_utc": _now(),
                       "note": note, "target_id": row["target_id"]},
        "geometry": masks._round_coords(mapping(poly)),
    })
    atomic_write_json(path, fc)
    return True


def remove_from_fc(path: Path, target_id: str, allow_manual_mask: bool = False) -> bool:
    path = Path(path)
    if not path.is_file():
        return False
    fc = json.loads(path.read_text(encoding="utf-8"))
    keep = [f for f in fc.get("features", []) if _fid(f) != target_id]
    if len(keep) == len(fc.get("features", [])):
        return False
    guard_write_path(path, allow_manual_mask=allow_manual_mask)
    fc["features"] = keep
    atomic_write_json(path, fc)
    return True


def upsert_monitored(path: Path, row: dict, notes: str | None = None, radius_m: float = MONITOR_RADIUS_M) -> None:
    path = guard_write_path(path)
    fc = _load_fc(path, "drk_vssl_monitored_stationary_vessels",
                  "Human-confirmed stationary unmatched vessels. NEVER a mask. Watch within watch_radius_m.")
    fc["features"] = [f for f in fc["features"] if _fid(f) != row["target_id"]]
    fc["features"].append({
        "type": "Feature", "id": row["target_id"],
        "properties": {"target_id": row["target_id"], "disposition": row["disposition"],
                       "watch_radius_m": radius_m, "masked": False, "reviewer_notes": notes,
                       "first_seen_ts": row["first_seen_ts"], "last_seen_ts": row["last_seen_ts"],
                       "added_utc": _now()},
        "geometry": {"type": "Point", "coordinates": [round(row["lon"], 7), round(row["lat"], 7)]},
    })
    fc["features"].sort(key=_fid)
    atomic_write_json(path, fc)


# --------------------------------------------------------------------------
# Disposition
# --------------------------------------------------------------------------
def dispose(target_id: str, status: str, notes: str | None = None, db_path=DEFAULT_DB_PATH,
            manual_mask=DEFAULT_MANUAL_MASK, monitored_path=DEFAULT_MONITORED_PATH,
            reviewer: str | None = None, buffer_m: float = INFRA_BUFFER_M) -> dict:
    if status not in DISPOSITIONS:
        raise ReviewQueueError(f"bad --status {status!r}; pick one of {', '.join(DISPOSITIONS)}")
    db_path = guard_write_path(db_path)
    if not Path(db_path).is_file():
        raise ReviewQueueError(f"no review queue DB at {db_path} (run ingest first)")
    con = connect(db_path)
    try:
        if get_target(con, target_id) is None:
            raise ReviewQueueError(f"unknown target_id {target_id}")
        with con:
            if notes is None:
                con.execute("UPDATE review_queue SET disposition = ? WHERE target_id = ?", (status, target_id))
            else:
                con.execute("UPDATE review_queue SET disposition = ?, reviewer_notes = ? WHERE target_id = ?",
                            (status, notes, target_id))
            con.execute("INSERT INTO disposition_log (target_id, disposition, reviewer, notes, logged_utc) "
                        "VALUES (?,?,?,?,?)", (target_id, status, reviewer, notes, _now()))
        row = get_target(con, target_id)
    finally:
        con.close()

    out = {"target_id": target_id, "disposition": status, "mask_added": False, "mask_removed": False,
           "monitored_added": False, "monitored_removed": False}
    if status == "VERIFIED_UNLISTED_INFRA":
        out["mask_added"] = add_to_manual_mask(manual_mask, row, buffer_m, reviewer, row["reviewer_notes"])
        out["monitored_removed"] = remove_from_fc(monitored_path, target_id)
    else:
        out["mask_removed"] = remove_from_fc(manual_mask, target_id, allow_manual_mask=True)
        if status == "STATIONARY_UNMATCHED_VESSEL":
            upsert_monitored(monitored_path, row, row["reviewer_notes"])
            out["monitored_added"] = True
        else:
            out["monitored_removed"] = remove_from_fc(monitored_path, target_id)
    _refresh_bundle_fields(row.get("evidence_bundle_path"), row)
    return out


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def format_rows(rows: list[dict]) -> str:
    if not rows:
        return "(no targets)"
    L = [f"{'target_id':<30} {'lat':>9} {'lon':>10} {'spread_m':>8} {'hdg_var':>7} {'hits':>4} "
         f"{'rate':>5} {'prior':<25} {'optical':<13} disposition"]
    for r in rows:
        hv = "n/a" if r["heading_var_deg"] is None else f"{r['heading_var_deg']:.1f}"
        rate = "n/a" if r["pass_hit_rate"] is None else f"{r['pass_hit_rate']:.2f}"
        L.append(f"{r['target_id']:<30} {r['lat']:>9.5f} {r['lon']:>10.5f} {r['centroid_spread_m'] or 0:>8.1f} "
                 f"{hv:>7} {r['pass_count']:>4} {rate:>5} {r['classification_prior']:<25} "
                 f"{r['optical_status']:<13} {r['disposition']}")
    return "\n".join(L)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Phase 4-1 persistent SAR target Review Queue (offline).")
    ap.add_argument("--sar-dir", type=Path, default=DEFAULT_SAR_DIR, help="folder with matched_*.parquet")
    ap.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH)
    ap.add_argument("--evidence-dir", type=Path, default=None,
                    help="default: <db-path folder>/evidence")
    ap.add_argument("--manual-mask", type=Path, default=DEFAULT_MANUAL_MASK)
    ap.add_argument("--monitored-path", type=Path, default=None,
                    help="default: <db-path folder>/monitored_stationary_vessels.geojson")
    ap.add_argument("--infra-buffer-m", type=float, default=INFRA_BUFFER_M)
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--ingest", action="store_true", help="ingest matched passes (default action)")
    g.add_argument("--list", action="store_true", help="list queue targets")
    g.add_argument("--pending", action="store_true", help="list PENDING targets")
    g.add_argument("--show", metavar="TARGET_ID", help="print one target and its evidence bundle")
    g.add_argument("--dispose", metavar="TARGET_ID", help="record a human disposition")
    ap.add_argument("--status", help=f"with --dispose: {' | '.join(DISPOSITIONS)}; with --list: filter")
    ap.add_argument("--notes", default=None, help="reviewer notes (with --dispose)")
    ap.add_argument("--reviewer", default=None, help="who reviewed (with --dispose)")
    return ap


def main(argv: list[str] | None = None) -> int:
    a = build_parser().parse_args(argv)
    ev = a.evidence_dir or Path(a.db_path).parent / "evidence"
    mon = a.monitored_path or Path(a.db_path).parent / DEFAULT_MONITORED_PATH.name
    try:
        if a.dispose:
            if not a.status:
                raise ReviewQueueError("--dispose needs --status")
            r = dispose(a.dispose, a.status, a.notes, a.db_path, a.manual_mask, mon, a.reviewer, a.infra_buffer_m)
            print(f"[ok] {r['target_id']} -> {r['disposition']}  mask_added={r['mask_added']} "
                  f"mask_removed={r['mask_removed']} monitored_added={r['monitored_added']} "
                  f"monitored_removed={r['monitored_removed']}")
        elif a.list or a.pending or a.show:
            if not Path(a.db_path).is_file():
                raise ReviewQueueError(f"no review queue DB at {a.db_path} (run ingest first)")
            con = connect(a.db_path)
            try:
                if a.show:
                    row = get_target(con, a.show)
                    if row is None:
                        raise ReviewQueueError(f"unknown target_id {a.show}")
                    print(json.dumps(row, indent=1))
                    bp = row.get("evidence_bundle_path")
                    if bp and Path(bp).is_file():
                        print(Path(bp).read_text(encoding="utf-8"))
                else:
                    st = "PENDING" if a.pending else a.status
                    if st and st not in DISPOSITIONS:
                        raise ReviewQueueError(f"bad --status {st!r}")
                    print(format_rows(list_targets(con, st)))
            finally:
                con.close()
        else:
            r = ingest(a.sar_dir, a.db_path, ev)
            print(f"[ok] {r['n_passes']} pass(es); {r['n_queued_this_run']} persistent target(s), "
                  f"{r['n_new']} new; {r['n_total_in_db']} in queue -> {r['db_path']}")
    except (ReviewQueueError, FileNotFoundError, ValueError, sqlite3.Error) as e:
        print(f"[error] {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
