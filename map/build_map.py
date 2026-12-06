#!/usr/bin/env python3
"""DRK VSSL operational map: one standalone dark HTML map of every phase's outputs.

Reads (relative to the project root, every input optional; missing ones are skipped):
    data/ais/parquet/ais_positions/date=*/*.parquet    latest ping per MMSI (vessel layer)
    data/ais/parquet/ais_static/date=*/*.parquet       name, ship type, length
    data/ais/parquet/collector_health/date=*/*.parquet Data Integrity panel
    outputs/h3_coverage_phase1.parquet                 H3 r7 AIS coverage hexes
    outputs/dark_events_phase1.parquet                 Phase 1 dark-gap tracks
    outputs/ais_phase3/events_phase3.geojson           COVERED_AIS_GAP / LOITERING / PROXIMITY ...
    outputs/sar/matched_*.parquet                      SAR detections (MATCHED_AIS / UNMATCHED_SAR_TARGET)
    outputs/review_queue/review_queue.sqlite           PERSISTENT_UNVERIFIED_TARGET watch circles (read-only)
    outputs/review_queue/optical/*.png (+ .meta.json)  Phase 4 Sentinel-2 chips, shown in the inspector
    data/sar/*/s1_*.tif (+ .meta.json)                 Phase 2 Sentinel-1 crops: rendered once to PNG quicklooks
                                                       (outputs/sar/quicklook/) for the SAR SCENES layer + inspector
    masks/anchorages_phase3.geojson (else masks/anchorages.geojson), masks/manual_infra_mask.geojson
    map/assets/places.json                             static place-name reference layer (public geography)

Writes:
    outputs/opl_map_phase1.html     local map (real MMSIs and names; never share)
    outputs/opl_map_public.html     with --public: anonymized demo, no live vessel positions or tracks
    ..._embed.html                  with --embed: same map, minimal chrome for an iframe (amrit.co)

This is the project's single map builder; run_daily.sh runs it as the final step (local, then --public),
so the map always carries that run's Phase 2 SAR and Phase 3/4 outputs.
The HTML needs internet only for the Leaflet library (unpkg) and base-map tiles (Esri). S2 chips and S1 quicklooks are
linked by relative path (keep the outputs/ folder together), or embedded as base64 with --standalone.
--public never carries chips, SAR scenes, file paths or SAR scene stems (they give the exact crop centre).
In the browser (map/assets/map.js): the address bar's #hash always holds the current view, base map, layers
and filters, so it is a shareable link (LINK copies it); a vessel search box (MMSI, IMO, name, call sign) on the
local map only; GAPS CSV downloads the gap list that passes the filters. In --public builds the CSV has no vessel
IDs (not even hashed ones), no names, no end points, and positions rounded to 0.1 deg.
Needs: pandas, pyarrow, h3, duckdb (no folium).
Labels are the pipeline's observable telemetry labels, shown unchanged.

Usage:
    python3 map/build_map.py                 # local map
    python3 map/build_map.py --public        # anonymized public demo
    python3 map/build_map.py --public --embed   # iframe build for amrit.co (collapsed panels)
    python3 map/build_map.py --standalone    # one self-contained file: S2 chips + S1 quicklooks embedded as base64
    python3 map/build_map.py --base-dir DIR  # another project folder
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import secrets
import sqlite3
import struct
import sys
import zlib
from datetime import datetime, timezone
from pathlib import Path

import h3
import pandas as pd

MAP_DIR = Path(__file__).resolve().parent
ASSETS_DIR = MAP_DIR / "assets"
DEFAULT_BASE_DIR = MAP_DIR.parent

# Eastern OPL AOI: [south, west], [north, east]
AOI_SW = (1.2, 104.0)
AOI_NE = (2.6, 105.5)
MIN_HULL_LENGTH_M = 120          # same as every pipeline phase
WATCH_CIRCLE_M = 500             # Phase 4 fixed watch circle
PUBLIC_COORD_DP = 2              # ~1.1 km rounding in public mode
PUBLIC_SALT_FILE = MAP_DIR / ".public_salt"
HEALTH_HOURS = 72                # Data Integrity window

# AIS ship type code ranges (ITU-R M.1371).
SHIP_TYPES_EXACT = {
    30: "Fishing", 31: "Towing", 32: "Towing (large)", 33: "Dredging", 34: "Diving ops",
    35: "Military ops", 36: "Sailing", 37: "Pleasure craft", 50: "Pilot", 51: "Search and rescue",
    52: "Tug", 53: "Port tender", 54: "Anti-pollution", 55: "Law enforcement", 58: "Medical transport",
}
SHIP_TYPES_DECADE = {2: "Wing in ground", 4: "High-speed craft", 6: "Passenger", 7: "Cargo", 8: "Tanker", 9: "Other"}

# Fields that identify a vessel; removed or hashed in public mode.
ID_FIELDS = ("mmsi", "matched_mmsi", "mmsi_a", "mmsi_b")
NAME_FIELDS = ("vessel_name", "ais_vessel_name", "imo", "callsign", "call_sign", "destination", "flag_mid")
PATH_FIELDS = ("chip_path", "s1_sar_chip_paths_json", "s2_optical_chip_path", "evidence_bundle_path",
               "input_tif", "source_scene_id",
               "stem",  # SAR scene stem: names the exact crop centre (lat/lon to 4 dp)
               "chip_src", "chip_file", "chip_name", "chip_scene_ts_utc", "chip_cloud_pct")


# --------------------------------------------------------------------------- #
# Paths
# --------------------------------------------------------------------------- #
class Paths:
    def __init__(self, base: Path):
        self.base = Path(base)
        pq = self.base / "data" / "ais" / "parquet"
        self.positions = pq / "ais_positions"
        self.static = pq / "ais_static"
        self.health = pq / "collector_health"
        out = self.base / "outputs"
        self.coverage = out / "h3_coverage_phase1.parquet"
        self.gaps1 = out / "dark_events_phase1.parquet"
        self.events3 = out / "ais_phase3" / "events_phase3.geojson"
        self.sar_dir = out / "sar"
        self.queue = out / "review_queue" / "review_queue.sqlite"
        self.optical = out / "review_queue" / "optical"
        self.sar_crops = self.base / "data" / "sar"          # Phase 2 Sentinel-1 GeoTIFF crops (local only)
        self.quicklook = out / "sar" / "quicklook"           # map-only PNG renders of those crops
        masks = self.base / "masks"
        self.anch3 = masks / "anchorages_phase3.geojson"
        self.anch1 = masks / "anchorages.geojson"
        self.manual = masks / "manual_infra_mask.geojson"
        self.out_local = out / "opl_map_phase1.html"
        self.out_public = out / "opl_map_public.html"


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #
def _clean(v):
    """Make a value JSON-safe: NaN/NaT -> None, timestamps -> ISO Z, numpy -> python."""
    if v is None:
        return None
    if isinstance(v, (pd.Timestamp, datetime)):
        if pd.isna(v):
            return None
        ts = pd.Timestamp(v)
        ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        return ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    if hasattr(v, "item") and not isinstance(v, (str, bytes)):
        try:
            v = v.item()
        except (ValueError, AttributeError):
            pass
    if isinstance(v, float):
        return None if not math.isfinite(v) else round(v, 7)
    if isinstance(v, (list, tuple)):
        return [_clean(x) for x in v]
    if isinstance(v, dict):
        return {k: _clean(x) for k, x in v.items()}
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    return v


def _records(df: pd.DataFrame) -> list[dict]:
    return [{k: _clean(v) for k, v in r.items()} for r in df.to_dict("records")]


def ship_type_label(code) -> str | None:
    if code is None:
        return None
    try:
        code = int(code)
    except (TypeError, ValueError):
        return None
    if code <= 0:
        return None
    name = SHIP_TYPES_EXACT.get(code) or SHIP_TYPES_DECADE.get(code // 10, "Unknown")
    return f"{name} ({code})"


def hull_class(length_m) -> str:
    if length_m is None or not isinstance(length_m, (int, float)) or not math.isfinite(length_m) or length_m <= 0:
        return "unknown_length"
    return "ge_min_length" if length_m >= MIN_HULL_LENGTH_M else "below_min_length"


def _glob(dirpath: Path, pattern: str = "**/*.parquet") -> list[Path]:
    return sorted(dirpath.glob(pattern)) if dirpath.exists() else []


def _duck():
    import duckdb  # imported lazily: only the vessel/health layers need it
    return duckdb.connect()


def _pq(dirpath: Path) -> str:
    return str(dirpath / "**" / "*.parquet").replace("'", "''")


# --------------------------------------------------------------------------- #
# Loaders (each returns [] / None when its input is missing)
# --------------------------------------------------------------------------- #
def load_vessels(p: Paths) -> list[dict]:
    if not _glob(p.positions):
        return []
    con = _duck()
    latest = con.execute(f"""
        SELECT mmsi, max(ts_utc) AS ts_utc,
               arg_max(lat, ts_utc) AS lat, arg_max(lon, ts_utc) AS lon,
               arg_max(sog_kn, ts_utc) AS sog_kn, arg_max(cog_deg, ts_utc) AS cog_deg,
               arg_max(true_heading, ts_utc) AS true_heading,
               arg_max(nav_status, ts_utc) AS nav_status
        FROM read_parquet('{_pq(p.positions)}', hive_partitioning=true, union_by_name=true)
        WHERE lat IS NOT NULL AND lon IS NOT NULL
        GROUP BY mmsi
    """).df()
    if _glob(p.static):
        # Newest row that has a length, else the newest row (same rule as Phase 1).
        static = con.execute(f"""
            SELECT mmsi,
                   arg_max(vessel_name, (coalesce(length_m, 0) > 0, ts_utc)) AS vessel_name,
                   arg_max(ship_type,   (coalesce(length_m, 0) > 0, ts_utc)) AS ship_type,
                   arg_max(length_m,    (coalesce(length_m, 0) > 0, ts_utc)) AS length_m,
                   arg_max(beam_m,      (coalesce(length_m, 0) > 0, ts_utc)) AS beam_m,
                   arg_max(imo,         (coalesce(length_m, 0) > 0, ts_utc)) AS imo
            FROM read_parquet('{_pq(p.static)}', hive_partitioning=true, union_by_name=true)
            GROUP BY mmsi
        """).df()
        latest = latest.merge(static, on="mmsi", how="left")
    out = []
    for r in _records(latest):
        th, cog = r.get("true_heading"), r.get("cog_deg")
        th = th if isinstance(th, (int, float)) and 0 <= th <= 359 else None
        cog = cog if isinstance(cog, (int, float)) and 0 <= cog < 360 else None
        r["true_heading"], r["cog_deg"] = th, cog
        r["bearing"] = th if th is not None else cog
        r["bearing_source"] = "true_heading" if th is not None else ("cog_deg" if cog is not None else None)
        length = r.get("length_m")
        r["length_m"] = length if isinstance(length, (int, float)) and length > 0 else None
        r["hull_class"] = hull_class(r["length_m"])
        r["ship_type_label"] = ship_type_label(r.get("ship_type"))
        out.append(r)
    return out


def load_coverage(p: Paths) -> list[dict]:
    if not p.coverage.exists():
        return []
    df = pd.read_parquet(p.coverage)
    out = []
    for r in _records(df):
        try:
            ring = [[round(a, 6), round(b, 6)] for a, b in h3.cell_to_boundary(r["h3_r7"])]
        except Exception:  # noqa: BLE001 - skip malformed cell ids
            continue
        out.append({"h3_r7": r["h3_r7"], "pings": r.get("pings"), "unique_mmsi": r.get("unique_mmsi"),
                    "active_hours": r.get("active_hours"), "ring": ring})
    return out


def load_gaps1(p: Paths) -> list[dict]:
    if not p.gaps1.exists():
        return []
    return _records(pd.read_parquet(p.gaps1))


def load_events3(p: Paths) -> list[dict]:
    if not p.events3.exists():
        return []
    fc = json.loads(p.events3.read_text())
    out = []
    for f in fc.get("features", []):
        geom = f.get("geometry") or {}
        if geom.get("type") != "Point":
            continue
        lon, lat = geom["coordinates"][:2]
        props = dict(f.get("properties") or {})
        props.update(lat=lat, lon=lon)
        out.append(_clean(props))
    return out


SAR_COLS = ["detection_id", "pass_ts_utc", "orbit_direction", "lat", "lon", "est_length_m", "est_width_m",
            "est_heading_deg", "vh_peak_db", "cfar_ratio_db", "touches_edge", "possible_merged_pair",
            "label", "matched_mmsi", "match_distance_m", "ais_time_offset_sec", "ais_position_method",
            "ais_length_m", "ais_beam_m", "ais_ship_type", "ais_vessel_name", "is_unknown_length",
            "possible_unmatched_sts_partner", "coverage_verified", "caveats_json", "chip_path"]


def load_sar(p: Paths) -> list[dict]:
    files = _glob(p.sar_dir, "matched_*.parquet")
    frames = []
    for f in files:
        df = pd.read_parquet(f)
        df = df[[c for c in SAR_COLS if c in df.columns]].copy()
        df["stem"] = f.stem[len("matched_"):]
        frames.append(df)
    if not frames:
        return []
    links = load_sightings(p)
    out = []
    for r in _records(pd.concat(frames, ignore_index=True)):
        try:
            r["caveats"] = json.loads(r.pop("caveats_json") or "[]")
        except (TypeError, ValueError):
            r["caveats"] = []
        if r.get("detection_id") in links:
            r["target_id"] = links[r["detection_id"]]
        out.append(r)
    return out


def load_targets(p: Paths) -> list[dict]:
    if not p.queue.exists():
        return []
    # Read-only URI: the map never writes the queue.
    con = sqlite3.connect(f"file:{p.queue.as_posix()}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "review_queue" not in tables:
            return []
        join = ("LEFT JOIN target_meta m USING (target_id)" if "target_meta" in tables else "")
        meta_cols = (", m.hits_in_last_window, m.window_passes, m.covering_passes, m.confidence, "
                     "m.coverage_verified, m.mean_aspect_ratio, m.trigger_pass_ts") if join else ""
        rows = [dict(r) for r in con.execute(f"SELECT q.*{meta_cols} FROM review_queue q {join} ORDER BY q.target_id")]
        optical = {}
        if "optical_checks" in tables:
            for r in con.execute("SELECT * FROM optical_checks ORDER BY id"):
                optical[r["target_id"]] = dict(r)  # latest check wins
    finally:
        con.close()
    out = []
    for r in rows:
        r["label"] = "PERSISTENT_UNVERIFIED_TARGET"
        if r.get("coverage_verified") is not None:
            r["coverage_verified"] = bool(r["coverage_verified"])
        r = _clean(r)
        r.update(chip_info(p, r, optical.get(r["target_id"], {})))
        out.append(r)
    return out


def load_sightings(p: Paths) -> dict:
    """detection_id -> target_id from the review queue (read-only), so a SAR detection can show its target's chip."""
    if not p.queue.exists():
        return {}
    con = sqlite3.connect(f"file:{p.queue.as_posix()}?mode=ro", uri=True)
    try:
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "target_sightings" not in tables:
            return {}
        return {d: t for t, d in con.execute(
            "SELECT target_id, detection_id FROM target_sightings WHERE detection_id IS NOT NULL")}
    finally:
        con.close()


def chip_info(p: Paths, target: dict, check: dict) -> dict:
    """Locate a target's Sentinel-2 chip on this machine and read its scene time / cloud cover."""
    raw = target.get("s2_optical_chip_path") or check.get("chip_path")
    if not raw:
        return {}
    cands = [Path(raw), p.optical / Path(raw).name, p.base / raw]
    chip = next((c for c in cands if c.is_file()), None)
    if chip is None:
        return {"chip_missing": True}
    meta = {}
    mp = chip.with_suffix(".meta.json")
    if mp.is_file():
        try:
            meta = json.loads(mp.read_text(encoding="utf-8"))
        except ValueError:
            meta = {}
    return {"chip_file": str(chip), "chip_name": chip.name,
            "chip_scene_ts_utc": _clean(check.get("scene_ts_utc") or meta.get("scene_ts_utc")),
            "chip_cloud_pct": _clean(check.get("cloud_cover_pct", meta.get("cloud_cover_pct")))}


def resolve_chips(payload: dict, out_path: Path, standalone: bool) -> int:
    """Turn chip_file into an <img> src: base64 data URI (--standalone) or a path relative to the HTML."""
    n = 0
    for t in payload["targets"]:
        f = t.pop("chip_file", None)
        if not f:
            continue
        chip = Path(f)
        if standalone:
            t["chip_src"] = "data:image/png;base64," + base64.b64encode(chip.read_bytes()).decode("ascii")
        else:
            t["chip_src"] = Path(os.path.relpath(chip.resolve(), out_path.resolve().parent)).as_posix()
        n += 1
    return n


def _png_gray_alpha(gray, alpha) -> bytes:
    """Minimal PNG writer (8-bit grey + alpha) so the map needs no imaging library beyond rasterio."""
    import numpy as np
    h, w = gray.shape
    px = np.dstack([gray, alpha]).astype("uint8").reshape(h, w * 2)
    raw = b"".join(b"\x00" + row.tobytes() for row in px)

    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 4, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b""))


def render_quicklook(tif: Path, png: Path) -> dict | None:
    """Sentinel-1 crop -> greyscale PNG of VV sigma0 dB (25-99.9 % stretch). Display only; no detection logic."""
    try:
        import numpy as np
        import rasterio
    except ImportError:
        return None
    meta = {}
    mp = tif.with_suffix(".meta.json")
    if mp.is_file():
        try:
            meta = json.loads(mp.read_text(encoding="utf-8"))
        except ValueError:
            meta = {}
    enc = meta.get("encoding") or {}
    lo, hi, nodata = float(enc.get("db_min", -50.0)), float(enc.get("db_max", 20.0)), enc.get("nodata_dn", 0)
    bands = [b.upper() for b in (meta.get("bands") or [])]
    with rasterio.open(tif) as r:
        if str(r.crs).upper() != "EPSG:4326":
            return None
        bi = bands.index("VV") + 1 if "VV" in bands else r.count
        dn = r.read(bi).astype("float64")
        b = r.bounds
    valid = dn != (nodata if nodata is not None else -1)
    if not valid.any():
        return None
    db = lo + dn / 65535.0 * (hi - lo)
    p2, p99 = np.percentile(db[valid], [25, 99.9])  # dark sea, bright hulls
    g = np.clip((db - p2) / max(p99 - p2, 1e-6), 0, 1) * 255
    if not png.exists() or png.stat().st_mtime < tif.stat().st_mtime:
        png.parent.mkdir(parents=True, exist_ok=True)
        # DN 0 inside a crop is sub -50 dB (calm slick), so it renders black, not transparent.
        png.write_bytes(_png_gray_alpha(np.where(valid, g, 0), np.full(g.shape, 255)))
    return {"bounds": [[b.bottom, b.left], [b.top, b.right]], "band": "VV" if "VV" in bands else f"band {bi}",
            "platform": meta.get("platform"), "acquisition_utc": meta.get("acquisition_utc"),
            "crop_size_m": meta.get("crop_size_m"), "db_range": [round(float(p2), 1), round(float(p99), 1)]}


def load_scenes(p: Paths, sar: list[dict]) -> list[dict]:
    """One entry per Phase 2 crop that has detections: bounds + PNG quicklook for the SAR SCENES layer."""
    out = {}
    for d in sar:
        stem = d.get("stem")
        if not stem or stem in out:
            if stem in out:
                out[stem]["n_det"] += 1
            continue
        cands = [p.base / d["chip_path"]] if d.get("chip_path") else []
        cands += sorted(p.sar_crops.glob(f"*/{stem}.tif")) if p.sar_crops.is_dir() else []
        tif = next((c for c in cands if c.is_file()), None)
        info = render_quicklook(tif, p.quicklook / f"{stem}_quicklook.png") if tif else None
        out[stem] = {"stem": stem, "pass_ts_utc": d.get("pass_ts_utc"), "orbit_direction": d.get("orbit_direction"),
                     "n_det": 1, "missing": info is None}
        if info:
            out[stem].update(info, file=str(p.quicklook / f"{stem}_quicklook.png"))
    return list(out.values())


def resolve_scenes(payload: dict, out_path: Path, standalone: bool) -> int:
    n = 0
    for sc in payload.get("scenes") or []:
        f = sc.pop("file", None)
        if not f:
            continue
        png = Path(f)
        if standalone:
            sc["src"] = "data:image/png;base64," + base64.b64encode(png.read_bytes()).decode("ascii")
        else:
            sc["src"] = Path(os.path.relpath(png.resolve(), out_path.resolve().parent)).as_posix()
        n += 1
    return n


def load_zones(p: Paths) -> dict:
    src = p.anch3 if p.anch3.exists() else (p.anch1 if p.anch1.exists() else None)
    feats = []
    if src is not None:
        for f in json.loads(src.read_text()).get("features", []):
            props = dict(f.get("properties") or {})
            props["is_opl_zone"] = bool(props.get("is_opl_zone")) or props.get("zone_type") == "opl_waiting"
            props["zone_role"] = "opl" if props["is_opl_zone"] else "anchorage"
            feats.append({"type": "Feature", "geometry": f.get("geometry"), "properties": _clean(props)})
    if p.manual.exists():
        for f in json.loads(p.manual.read_text()).get("features", []):
            props = dict(f.get("properties") or {})
            props["zone_role"] = "infra"
            props.setdefault("name", "Verified unlisted infrastructure")
            feats.append({"type": "Feature", "geometry": f.get("geometry"), "properties": _clean(props)})
    return {"type": "FeatureCollection", "source": src.name if src else None, "features": feats}


def load_places() -> list[dict]:
    """Static place-name labels (seas, straits, islands, towns). Public geography, kept in public mode too."""
    src = ASSETS_DIR / "places.json"
    if not src.exists():
        return []
    out = []
    for r in json.loads(src.read_text(encoding="utf-8")).get("places", []):
        try:
            out.append({"name": str(r["name"]), "kind": str(r.get("kind", "town")), "tier": int(r.get("tier", 2)),
                        "lat": float(r["lat"]), "lon": float(r["lon"])})
        except (KeyError, TypeError, ValueError):
            continue
    return out


def load_health(p: Paths) -> dict | None:
    if not _glob(p.health):
        return None
    con = _duck()
    df = con.execute(f"""
        SELECT ts_utc, connection_state, pings_received, unique_mmsis, disconnect_reason
        FROM read_parquet('{_pq(p.health)}', hive_partitioning=true, union_by_name=true)
        WHERE ts_utc IS NOT NULL ORDER BY ts_utc
    """).df()
    if df.empty:
        return None
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
    end = df["ts_utc"].max().ceil("h")
    start = max(df["ts_utc"].min().floor("h"), end - pd.Timedelta(hours=HEALTH_HOURS))
    win = df[df["ts_utc"] >= start]
    connected = win[win["connection_state"] == "connected"]
    minutes = connected["ts_utc"].dt.floor("min").drop_duplicates()
    hours = pd.date_range(start, end, freq="h", inclusive="left")
    per_hour = minutes.dt.floor("h").value_counts()
    hourly = [{"hour_utc": _clean(h), "uptime": round(min(int(per_hour.get(h, 0)) / 60.0, 1.0), 3)} for h in hours]
    total_min = max(int((end - start).total_seconds() // 60), 1)
    ppm = connected["pings_received"].dropna()
    # Disconnect log: each switch away from 'connected', newest first.
    st = win["connection_state"].fillna("unknown")
    changes = win[(st != "connected") & (st.shift() == "connected")]
    log = [{"ts_utc": _clean(r.ts_utc), "state": r.connection_state, "reason": _clean(r.disconnect_reason)}
           for r in changes.itertuples(index=False)][::-1][:15]
    return {
        "window_start_utc": _clean(start), "window_end_utc": _clean(end),
        "uptime_frac": round(min(len(minutes) / total_min, 1.0), 4),
        "pings_per_min_median": _clean(float(ppm.median())) if len(ppm) else None,
        "pings_per_min_last": _clean(float(ppm.iloc[-1])) if len(ppm) else None,
        "latest_state": _clean(df["connection_state"].iloc[-1]),
        "latest_heartbeat_utc": _clean(df["ts_utc"].iloc[-1]),
        "hourly": hourly, "disconnects": log,
    }


# --------------------------------------------------------------------------- #
# Public-demo anonymizer
# --------------------------------------------------------------------------- #
def public_salt() -> str:
    """Local secret so hashed IDs stay stable across runs but cannot be reversed by anyone else."""
    env = os.environ.get("DRK_PUBLIC_SALT", "").strip()
    if env:
        return env
    if PUBLIC_SALT_FILE.exists():
        return PUBLIC_SALT_FILE.read_text().strip()
    salt = secrets.token_hex(16)
    PUBLIC_SALT_FILE.write_text(salt + "\n")
    return salt


def anon_id(mmsi, salt: str) -> str | None:
    if mmsi is None:
        return None
    digest = hashlib.sha256(f"{salt}:{int(mmsi)}".encode()).hexdigest()
    return "Vessel #" + digest[:6].upper()


def anonymize(payload: dict, salt: str) -> dict:
    """Public demo: hash IDs, drop names and file paths, round coordinates, drop live positions and tracks."""
    def scrub(r: dict) -> dict:
        r = dict(r)
        for k in ID_FIELDS:
            if k in r:
                r[k] = anon_id(r[k], salt)
        for k in NAME_FIELDS + PATH_FIELDS:
            r.pop(k, None)
        for k, v in list(r.items()):
            if (k in ("lat", "lon") or k.endswith("_lat") or k.endswith("_lon")) and isinstance(v, float):
                r[k] = round(v, PUBLIC_COORD_DP)
        return r

    pub = dict(payload)
    pub["vessels"] = []  # no live vessel-tracking layer in public demos
    gaps = []
    for g in payload["gaps1"]:
        g = scrub(g)
        for k in ("end_lat", "end_lon", "start_h3_r7", "end_h3_r7"):
            g.pop(k, None)  # no tracks: keep only where the vessel went quiet
        gaps.append(g)
    pub["gaps1"] = gaps
    pub["events3"] = [scrub(e) for e in payload["events3"]]
    pub["sar"] = [scrub(s) for s in payload["sar"]]
    pub["targets"] = [scrub(t) for t in payload["targets"]]  # scrub drops every chip_* field
    pub["scenes"] = []  # crop bounds give the exact crop centre, and the stem names it
    if pub.get("health"):
        pub["health"] = {k: v for k, v in pub["health"].items() if k != "disconnects"}
    pub["public"] = True
    return pub


# --------------------------------------------------------------------------- #
# Build
# --------------------------------------------------------------------------- #
def build_payload(p: Paths) -> dict:
    vessels = load_vessels(p)
    sar = load_sar(p)
    return {
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "aoi": {"sw": list(AOI_SW), "ne": list(AOI_NE)},
        "constants": {"MIN_HULL_LENGTH_M": MIN_HULL_LENGTH_M, "WATCH_CIRCLE_M": WATCH_CIRCLE_M},
        "public": False,
        "vessels": vessels,
        "coverage": load_coverage(p),
        "gaps1": load_gaps1(p),
        "events3": load_events3(p),
        "sar": sar,
        "scenes": load_scenes(p, sar),
        "targets": load_targets(p),
        "zones": load_zones(p),
        "health": load_health(p),
        "places": load_places(),
    }


def _script_json(obj) -> str:
    # Safe inside <script>: no '</script>' or HTML comment openers can break out.
    return (json.dumps(obj, separators=(",", ":"), allow_nan=False)
            .replace("</", "<\\/").replace("<!--", "<\\!--"))


LEAFLET_CSS = "https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"
LEAFLET_JS = "https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"

PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<link rel="stylesheet" href="{leaflet_css}">
<style>html, body, #drk-map {{ height: 100%; margin: 0; }}
{css}</style>
</head>
<body>
<div id="drk-map"></div>
{shell}
<script src="{leaflet_js}"></script>
<script>
window.DRK_MAP_NAME = "DRK_MAP";
window.DRK_MAP = L.map("drk-map", {{ zoomControl: false, zoomSnap: 0.25, zoomDelta: 0.5,
  attributionControl: true }}).setView([{lat}, {lon}], 9);
window.DRK_DATA = {data};</script>
<script>{js}</script>
</body>
</html>
"""


def render_html(payload: dict, out_path: Path) -> Path:
    """Write one standalone page: Leaflet from unpkg, everything else inline. No folium needed."""
    center = ((AOI_SW[0] + AOI_NE[0]) / 2, (AOI_SW[1] + AOI_NE[1]) / 2)
    page = PAGE.format(
        title="DRK VSSL // Eastern OPL" + (" (public demo)" if payload["public"] else ""),
        leaflet_css=LEAFLET_CSS, leaflet_js=LEAFLET_JS,
        css=(ASSETS_DIR / "map.css").read_text(encoding="utf-8"),
        shell=(ASSETS_DIR / "shell.html").read_text(encoding="utf-8"),
        js=(ASSETS_DIR / "map.js").read_text(encoding="utf-8"),
        lat=center[0], lon=center[1], data=_script_json(payload),
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.name + ".part")
    tmp.write_text(page, encoding="utf-8")
    os.replace(tmp, out_path)
    return out_path


def default_out(p: Paths, public: bool, embed: bool) -> Path:
    out = p.out_public if public else p.out_local
    return out.with_name(out.stem + "_embed.html") if embed else out


def build(base_dir: Path = DEFAULT_BASE_DIR, out_path: Path | None = None, public: bool = False,
          embed: bool = False, standalone: bool = False) -> dict:
    p = Paths(base_dir)
    payload = build_payload(p)
    if public:
        payload = anonymize(payload, public_salt())
    out = Path(out_path) if out_path else default_out(p, public, embed)
    payload["chips"] = resolve_chips(payload, out, standalone)
    payload["scene_imgs"] = resolve_scenes(payload, out, standalone)
    payload["ui"] = {"embed": bool(embed), "standalone": bool(standalone)}
    render_html(payload, out)
    return {"path": out, "payload": payload}


def summary(payload: dict) -> list[str]:
    v = payload["vessels"]
    known = sum(1 for x in v if x["hull_class"] != "unknown_length")
    big = sum(1 for x in v if x["hull_class"] == "ge_min_length")
    lines = [
        f"Vessels:        {len(v)} ({known} with known length, {big} >= {MIN_HULL_LENGTH_M} m)",
        f"Coverage cells: {len(payload['coverage'])}",
        f"Zones:          {len(payload['zones']['features'])} (from {payload['zones'].get('source')})",
        f"Phase 1 gaps:   {len(payload['gaps1'])}",
        f"Phase 3 events: {len(payload['events3'])}",
        f"SAR detections: {len(payload['sar'])} ({payload.get('scene_imgs', 0)} of "
        f"{len(payload.get('scenes') or [])} Sentinel-1 scenes rendered)",
        f"Watch circles:  {len(payload['targets'])} ({payload.get('chips', 0)} with a Sentinel-2 chip)",
        f"Integrity:      {'yes' if payload['health'] else 'no collector_health data'}",
        f"Place labels:   {len(payload.get('places') or [])}",
    ]
    if v and known == 0:
        lines.append("WARNING: no vessel has a length from ais_static; the >= 120 m styling cannot apply.")
    return lines


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--base-dir", type=Path, default=DEFAULT_BASE_DIR, help="project root (default: repo root)")
    ap.add_argument("--out", type=Path, default=None, help="output HTML path")
    ap.add_argument("--public", action="store_true",
                    help="anonymized public demo: hashed vessel IDs, no names, no live positions or tracks")
    ap.add_argument("--embed", action="store_true",
                    help="minimal chrome for an iframe (amrit.co): HUD and dock start collapsed; writes *_embed.html")
    ap.add_argument("--standalone", action="store_true",
                    help="embed Sentinel-2 chips and Sentinel-1 quicklooks as base64 so the HTML is one self-contained file")
    args = ap.parse_args(argv)
    res = build(args.base_dir, args.out, args.public, args.embed, args.standalone)
    for line in summary(res["payload"]):
        print(line)
    print(f"Wrote {res['path']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
