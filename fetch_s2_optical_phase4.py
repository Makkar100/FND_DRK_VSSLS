#!/usr/bin/env python3
"""
fetch_s2_optical_phase4.py - Phase 4-2: Sentinel-2 L2A optical check for Review Queue targets.

Input : outputs/review_queue/review_queue.sqlite   (review_queue_phase4.py)
Output: outputs/review_queue/optical/s2_l2a_<target_id>_<scene_ts>_5km_rgb.png
        outputs/review_queue/optical/s2_l2a_<target_id>_<scene_ts>_5km_rgb.meta.json
        review_queue.s2_optical_chip_path + optical_status (only these two columns)
        optical_checks table (one audit row per run per target)
        evidence/<target_id>.json refreshed (optical fields + optical caveats)

Same CDSE OAuth + Sentinel Hub Catalog / Process API code as fetch_sar_phase2a.py
(Config, TokenProvider, .env with SH_CLIENT_ID / SH_CLIENT_SECRET, live only).

Tropical cloud fallback (fixed rule):
  reference time = --as-of if given, else target last_seen_ts.
  A. Scenes over the target in [ref - 30 d, ref]. Clear = eo:cloud_cover < 15 %.
     Pick clearest, ties -> most recent.
  B. No clear scene in 30 d -> search [ref - 180 d, ref], same rule.
     A 180-day chip confirms permanent platforms only, not temporary moored vessels.
  C. Clear scene fetched           -> CLEAR, s2_optical_chip_path = chip
     Scenes found, all >= 15 % cloud -> CLOUD_BLOCKED, chip path NULL
     Zero scenes in 180 d            -> NOT_FOUND, chip path NULL
  "Over the target" = scene footprint contains the target point.
  Cloud cover is the scene/tile value, not measured on the 5 km chip.

Targets: disposition PENDING or DEFERRED_CLOUD_COVER (default), or --target-id.
Targets already CLEAR with a chip on disk are skipped unless --recheck.
Never writes masks/ or Phase 1/2/3 outputs. disposition / reviewer_notes never touched.
Python 3.10+ compatible. Tests use a fake session: no network.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import fetch_sar_phase2a as sar
import review_queue_phase4 as rq

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_DB_PATH = rq.DEFAULT_DB_PATH
DEFAULT_OPTICAL_DIR = rq.DEFAULT_OUT_DIR / "optical"

COLLECTION = "sentinel-2-l2a"
CLOUD_MAX_PCT = 15.0          # clear = strictly below
WINDOW_A_DAYS = 30
WINDOW_B_DAYS = 180
CROP_SIZE_M = sar.CROP_SIZE_M  # 5 km
PIXEL_RES_M = 10.0
CROP_PX = int(round(CROP_SIZE_M / PIXEL_RES_M))  # 500
SCENE_WINDOW_SEC = 300        # Process API time range around the picked scene
TRUE_COLOR_GAIN = 2.5
DEFAULT_STATUSES = ("PENDING", "DEFERRED_CLOUD_COVER")

CLEAR, CLOUD_BLOCKED, NOT_FOUND = "CLEAR", "CLOUD_BLOCKED", "NOT_FOUND"

CAVEAT_180 = ("Optical check: CLEAR chip comes from the 180-day archive fallback. Valid for confirming "
              "permanent platforms only, NOT temporary moored vessels.")
CAVEAT_BLOCKED = ("Optical check: CLOUD_BLOCKED. Sentinel-2 scenes exist but all had >= 15% cloud over "
                  "180 days. Fall back to multi-pass SAR geometry (spread, heading variance, aspect).")
CAVEAT_NOT_FOUND = ("Optical check: NOT_FOUND. No Sentinel-2 L2A scene covered the target in 180 days. "
                    "Rely on multi-pass SAR geometry.")
CAVEAT_SCENE_CC = "Optical check: cloud cover is the scene/tile value, not measured on the 5 km chip."
CAVEAT_TIME_GAP = ("Optical check: optical scene is {days:.1f} days from the last SAR sighting; "
                   "the target may have moved or left.")

EVALSCRIPT = f"""//VERSION=3
function setup() {{
  return {{
    input: [{{ bands: ["B04", "B03", "B02", "dataMask"] }}],
    output: {{ bands: 4, sampleType: "AUTO" }}
  }};
}}
function evaluatePixel(s) {{
  return [{TRUE_COLOR_GAIN} * s.B04, {TRUE_COLOR_GAIN} * s.B03, {TRUE_COLOR_GAIN} * s.B02, s.dataMask];
}}
"""


class OpticalFetchError(RuntimeError):
    pass


OPTICAL_SQL = """
CREATE TABLE IF NOT EXISTS optical_checks (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    target_id          TEXT NOT NULL,
    run_utc            TEXT NOT NULL,
    ref_ts_utc         TEXT NOT NULL,
    optical_status     TEXT NOT NULL,
    search_window_days INTEGER,
    scene_id           TEXT,
    scene_ts_utc       TEXT,
    cloud_cover_pct    REAL,
    n_scenes_30d       INTEGER,
    n_clear_30d        INTEGER,
    n_scenes_180d      INTEGER,
    n_clear_180d       INTEGER,
    chip_path          TEXT,
    meta_path          TEXT
);
"""


# --------------------------------------------------------------------------
# Catalog
# --------------------------------------------------------------------------
@dataclass
class Scene:
    scene_id: str
    acquired: datetime
    cloud_cover: float | None
    geometry: dict | None
    bbox: list | None
    properties: dict

    @property
    def is_clear(self) -> bool:
        return self.cloud_cover is not None and self.cloud_cover < CLOUD_MAX_PCT


def feature_to_scene(f: dict) -> Scene:
    props = f.get("properties") or {}
    cc = props.get("eo:cloud_cover")
    try:
        cc = None if cc is None else float(cc)
    except (TypeError, ValueError):
        cc = None
    return Scene(scene_id=str(f.get("id")), acquired=sar.parse_utc(props["datetime"]), cloud_cover=cc,
                 geometry=f.get("geometry"), bbox=f.get("bbox"), properties=props)


def build_search_body(start: datetime, end: datetime, bbox, limit: int = 100) -> dict:
    # No cloud filter on purpose: we must count cloudy scenes to tell CLOUD_BLOCKED from NOT_FOUND.
    return {"bbox": list(bbox), "datetime": f"{sar.iso_z(start)}/{sar.iso_z(end)}",
            "collections": [COLLECTION], "limit": limit}


def search_scenes(session, tokens, cfg, start: datetime, end: datetime, bbox, max_pages: int = 50) -> list[Scene]:
    url = cfg.sh_base_url + sar.CATALOG_SEARCH_PATH
    body = build_search_body(start, end, bbox)
    out: list[Scene] = []
    for _ in range(max_pages):
        r = session.post(url, json=body, headers=tokens.headers(), timeout=sar.HTTP_TIMEOUT_SEC)
        if r.status_code != 200:
            raise OpticalFetchError(f"catalog search failed: HTTP {r.status_code}: {r.text[:300]}")
        data = r.json()
        for f in data.get("features", []):
            try:
                out.append(feature_to_scene(f))
            except (KeyError, ValueError) as e:
                print(f"[warn] skipping feature {f.get('id')}: {e}", file=sys.stderr)
        nxt = (data.get("context") or {}).get("next")
        if nxt is None:
            break
        body = dict(body, next=nxt)
    out.sort(key=lambda s: s.acquired)
    return out


def scenes_covering(scenes: list[Scene], lat: float, lon: float) -> list[Scene]:
    seen, out = set(), []
    for s in scenes:
        cov = sar.point_in_geometry(lat, lon, s.geometry) if s.geometry else (
            s.bbox is not None and sar.in_bbox(lat, lon, s.bbox[:4]))
        if cov and s.scene_id not in seen:
            seen.add(s.scene_id)
            out.append(s)
    return out


def pick_clear(scenes: list[Scene]) -> Scene | None:
    clear = [s for s in scenes if s.is_clear]
    if not clear:
        return None
    return min(clear, key=lambda s: (s.cloud_cover, -s.acquired.timestamp()))


def decide(session, tokens, cfg, lat: float, lon: float, ref: datetime) -> dict:
    """Run steps A/B. -> {status, scene, window_days, counts...}. No chip fetch here."""
    bbox = sar.bbox_around(lat, lon, CROP_SIZE_M)
    a = scenes_covering(search_scenes(session, tokens, cfg, ref - timedelta(days=WINDOW_A_DAYS), ref, bbox), lat, lon)
    res = {"n_scenes_30d": len(a), "n_clear_30d": sum(s.is_clear for s in a),
           "n_scenes_180d": None, "n_clear_180d": None}
    pick = pick_clear(a)
    if pick:
        return dict(res, status=CLEAR, scene=pick, window_days=WINDOW_A_DAYS)
    b = scenes_covering(search_scenes(session, tokens, cfg, ref - timedelta(days=WINDOW_B_DAYS), ref, bbox), lat, lon)
    res.update(n_scenes_180d=len(b), n_clear_180d=sum(s.is_clear for s in b))
    pick = pick_clear(b)
    if pick:
        return dict(res, status=CLEAR, scene=pick, window_days=WINDOW_B_DAYS)
    if a or b:
        return dict(res, status=CLOUD_BLOCKED, scene=None, window_days=WINDOW_B_DAYS)
    return dict(res, status=NOT_FOUND, scene=None, window_days=WINDOW_B_DAYS)


# --------------------------------------------------------------------------
# Process API chip
# --------------------------------------------------------------------------
def build_process_payload(bbox, acquired: datetime) -> dict:
    t0 = acquired - timedelta(seconds=SCENE_WINDOW_SEC)
    t1 = acquired + timedelta(seconds=SCENE_WINDOW_SEC)
    return {
        "input": {
            "bounds": {"bbox": list(bbox), "properties": {"crs": sar.CRS_4326}},
            "data": [{"type": COLLECTION,
                      "dataFilter": {"timeRange": {"from": sar.iso_z(t0), "to": sar.iso_z(t1)},
                                     "maxCloudCoverage": 100, "mosaickingOrder": "leastCC"}}],
        },
        "output": {"width": CROP_PX, "height": CROP_PX,
                   "responses": [{"identifier": "default", "format": {"type": "image/png"}}]},
        "evalscript": EVALSCRIPT,
    }


def chip_paths(optical_dir: Path, target_id: str, acquired: datetime) -> tuple[Path, Path]:
    base = sar.safe_name(f"s2_l2a_{target_id}_{sar.compact_ts(acquired)}_5km_rgb")
    d = Path(optical_dir)
    return d / f"{base}.png", d / f"{base}.meta.json"


def _looks_like_png(blob: bytes) -> bool:
    return blob[:8] == b"\x89PNG\r\n\x1a\n"


def build_metadata(target: dict, scene: Scene, window_days: int, bbox, ref: datetime, png_name: str,
                   caveats: list[str]) -> dict:
    return {
        "schema": "drk_vssl.s2_chip.v1",
        "target_id": target["target_id"],
        "scene_id": scene.scene_id,
        "scene_ts_utc": sar.iso_z(scene.acquired),
        "cloud_cover_pct": scene.cloud_cover,
        "search_window_days": window_days,
        "bbox": list(bbox), "bbox_crs": "EPSG:4326",
        "center_lat": round(float(target["lat"]), 6), "center_lon": round(float(target["lon"]), 6),
        "ref_ts_utc": sar.iso_z(ref),
        "collection": COLLECTION, "platform": scene.properties.get("platform"),
        "crop_size_m": CROP_SIZE_M, "width_px": CROP_PX, "height_px": CROP_PX, "pixel_resolution_m": PIXEL_RES_M,
        "bands": ["B04", "B03", "B02", "dataMask"], "render": f"true color, gain {TRUE_COLOR_GAIN}, PNG RGBA",
        "cloud_max_pct": CLOUD_MAX_PCT,
        "permanent_platform_only": window_days > WINDOW_A_DAYS,
        "caveats": caveats,
        "png_file": png_name,
        "created_utc": sar.iso_z(datetime.now(timezone.utc)),
    }


def fetch_chip(session, tokens, cfg, target: dict, scene: Scene, window_days: int, ref: datetime,
               optical_dir: Path, caveats: list[str], overwrite: bool = False) -> tuple[Path, Path]:
    lat, lon = float(target["lat"]), float(target["lon"])
    bbox = sar.bbox_around(lat, lon, CROP_SIZE_M)
    png, meta = chip_paths(optical_dir, target["target_id"], scene.acquired)
    rq.guard_write_path(png)
    rq.guard_write_path(meta)
    if png.exists() and meta.exists() and not overwrite:
        return png, meta
    headers = dict(tokens.headers(), Accept="image/png")
    r = session.post(cfg.sh_base_url + sar.PROCESS_PATH, json=build_process_payload(bbox, scene.acquired),
                     headers=headers, timeout=sar.HTTP_TIMEOUT_SEC * 2)
    if r.status_code != 200:
        raise OpticalFetchError(f"process request failed: HTTP {r.status_code}: {r.text[:300]}")
    if not _looks_like_png(r.content):
        raise OpticalFetchError("process response is not a PNG")
    m = build_metadata(target, scene, window_days, bbox, ref, png.name, caveats)
    m["processing_units"] = r.headers.get("x-processingunits-spent")
    sar._atomic_write(png, r.content)
    sar._atomic_write(meta, (json.dumps(m, indent=2) + "\n").encode("utf-8"))
    return png, meta


# --------------------------------------------------------------------------
# Caveats + bundle
# --------------------------------------------------------------------------
def optical_caveats(d: dict, last_seen: datetime | None) -> list[str]:
    if d["status"] == CLOUD_BLOCKED:
        return [CAVEAT_BLOCKED]
    if d["status"] == NOT_FOUND:
        return [CAVEAT_NOT_FOUND]
    cav = []
    if d["window_days"] > WINDOW_A_DAYS:
        cav.append(CAVEAT_180)
    else:
        cav.append(f"Optical check: CLEAR chip from the {WINDOW_A_DAYS}-day window "
                   f"({d['scene'].cloud_cover:.1f}% scene cloud).")
    cav.append(CAVEAT_SCENE_CC)
    if last_seen is not None:
        gap = abs((last_seen - d["scene"].acquired).total_seconds()) / 86400.0
        if gap > 1.0:
            cav.append(CAVEAT_TIME_GAP.format(days=gap))
    return cav


def refresh_bundle(path, row: dict, check: dict) -> bool:
    if not path or not Path(path).is_file():
        return False
    p = Path(path)
    rq.guard_write_path(p)
    b = json.loads(p.read_text(encoding="utf-8"))
    b["s2_optical_chip_path"] = row["s2_optical_chip_path"]
    b["optical_status"] = row["optical_status"]
    b["optical_check"] = check
    keep = [c for c in b.get("caveats_json", []) if not str(c).startswith("Optical check")]
    b["caveats_json"] = keep + list(check["caveats"])
    rq.atomic_write_json(p, b)
    return True


# --------------------------------------------------------------------------
# Driver
# --------------------------------------------------------------------------
def select_targets(con: sqlite3.Connection, target_id: str | None = None,
                   statuses=DEFAULT_STATUSES, recheck: bool = False) -> list[dict]:
    if target_id:
        row = rq.get_target(con, target_id)
        if row is None:
            raise OpticalFetchError(f"unknown target_id {target_id}")
        return [row]
    qs = ",".join("?" * len(statuses))
    rows = [dict(r) for r in con.execute(
        f"SELECT * FROM review_queue WHERE disposition IN ({qs}) ORDER BY first_seen_ts, target_id",
        list(statuses)).fetchall()]
    if recheck:
        return rows
    return [r for r in rows if not (r["optical_status"] == CLEAR and r["s2_optical_chip_path"]
                                    and Path(r["s2_optical_chip_path"]).is_file())]


def check_target(session, tokens, cfg, con: sqlite3.Connection, row: dict, optical_dir: Path,
                 as_of: datetime | None = None, overwrite: bool = False) -> dict:
    last_seen = sar.parse_utc(row["last_seen_ts"]) if row.get("last_seen_ts") else None
    ref = as_of or last_seen
    if ref is None:
        raise OpticalFetchError(f"{row['target_id']}: no last_seen_ts and no --as-of")
    d = decide(session, tokens, cfg, float(row["lat"]), float(row["lon"]), ref)
    cav = optical_caveats(d, last_seen)
    chip = meta = None
    if d["status"] == CLEAR:
        chip, meta = fetch_chip(session, tokens, cfg, row, d["scene"], d["window_days"], ref, optical_dir, cav,
                                overwrite)
    sc = d["scene"]
    check = {"optical_status": d["status"], "ref_ts_utc": sar.iso_z(ref), "search_window_days": d["window_days"],
             "scene_id": sc.scene_id if sc else None, "scene_ts_utc": sar.iso_z(sc.acquired) if sc else None,
             "cloud_cover_pct": sc.cloud_cover if sc else None, "cloud_max_pct": CLOUD_MAX_PCT,
             "n_scenes_30d": d["n_scenes_30d"], "n_clear_30d": d["n_clear_30d"],
             "n_scenes_180d": d["n_scenes_180d"], "n_clear_180d": d["n_clear_180d"],
             "permanent_platform_only": bool(d["status"] == CLEAR and d["window_days"] > WINDOW_A_DAYS),
             "chip_meta_path": str(meta) if meta else None, "checked_utc": rq._now(), "caveats": cav}
    with con:
        con.execute("UPDATE review_queue SET s2_optical_chip_path = ?, optical_status = ? WHERE target_id = ?",
                    (str(chip) if chip else None, d["status"], row["target_id"]))
        con.execute("INSERT INTO optical_checks (target_id, run_utc, ref_ts_utc, optical_status, search_window_days, "
                    "scene_id, scene_ts_utc, cloud_cover_pct, n_scenes_30d, n_clear_30d, n_scenes_180d, n_clear_180d, "
                    "chip_path, meta_path) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (row["target_id"], check["checked_utc"], check["ref_ts_utc"], d["status"], d["window_days"],
                     check["scene_id"], check["scene_ts_utc"], check["cloud_cover_pct"], d["n_scenes_30d"],
                     d["n_clear_30d"], d["n_scenes_180d"], d["n_clear_180d"],
                     str(chip) if chip else None, str(meta) if meta else None))
    new = rq.get_target(con, row["target_id"])
    refresh_bundle(new.get("evidence_bundle_path"), new, check)
    return {"target_id": row["target_id"], **{k: v for k, v in check.items() if k != "caveats"},
            "chip_path": str(chip) if chip else None}


def run(session, tokens, cfg, db_path=DEFAULT_DB_PATH, optical_dir=DEFAULT_OPTICAL_DIR, target_id: str | None = None,
        as_of: datetime | None = None, recheck: bool = False, overwrite: bool = False) -> list[dict]:
    db_path = rq.guard_write_path(db_path)
    rq.guard_write_path(Path(optical_dir) / "x.png")
    if not Path(db_path).is_file():
        raise OpticalFetchError(f"no review queue DB at {db_path} (run review_queue_phase4.py first)")
    con = rq.connect(db_path)
    con.executescript(OPTICAL_SQL)
    try:
        return [check_target(session, tokens, cfg, con, r, Path(optical_dir), as_of, overwrite)
                for r in select_targets(con, target_id, recheck=recheck or bool(target_id))]
    finally:
        con.close()


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Phase 4-2 Sentinel-2 L2A optical check for Review Queue targets.")
    ap.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH)
    ap.add_argument("--optical-dir", type=Path, default=None, help="default: <db-path folder>/optical")
    ap.add_argument("--target-id", help="check one target (any disposition)")
    ap.add_argument("--as-of", help="reference time ISO UTC (default: each target's last_seen_ts)")
    ap.add_argument("--recheck", action="store_true", help="also re-check targets already CLEAR")
    ap.add_argument("--overwrite", action="store_true", help="re-download chips that exist")
    ap.add_argument("--env", type=Path, help="path to .env (default: next to fetch_sar_phase2a.py)")
    return ap


def main(argv: list[str] | None = None, session=None, cfg=None) -> int:
    a = build_parser().parse_args(argv)
    try:
        as_of = sar.parse_utc(a.as_of) if a.as_of else None
        cfg = cfg or sar.load_config(a.env)
        if session is None:
            import requests
            session = requests.Session()
        tokens = sar.TokenProvider(cfg, session)
        od = a.optical_dir or Path(a.db_path).parent / "optical"
        res = run(session, tokens, cfg, a.db_path, od, a.target_id, as_of, a.recheck, a.overwrite)
    except (OpticalFetchError, sar.SarFetchError, rq.ReviewQueueError, ValueError, sqlite3.Error) as e:
        print(f"[error] {e}", file=sys.stderr)
        return 1
    if not res:
        print("no targets to check")
    for r in res:
        extra = f" {r['scene_ts_utc']} {r['cloud_cover_pct']}% ({r['search_window_days']} d)" if r["scene_id"] else ""
        print(f"[{r['optical_status']}] {r['target_id']}{extra} {r['chip_path'] or ''}".rstrip())
    return 0


if __name__ == "__main__":
    sys.exit(main())
