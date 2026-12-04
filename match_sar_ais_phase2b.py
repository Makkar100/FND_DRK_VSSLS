#!/usr/bin/env python3
"""
match_sar_ais_phase2b.py - Phase 2B-1: match Phase 2A SAR detections to AIS.

Input : outputs/sar/detections_<stem>.parquet         (detect_sar_phase2a.py)
        data/ais/parquet/ais_positions/**/*.parquet   (Phase 0 compactor)
        data/ais/parquet/ais_static/**/*.parquet
        data/ais/parquet/collector_health/**/*.parquet (optional, coverage_verified)
Output: outputs/sar/matched_<stem>.parquet / .geojson  one row per SAR detection
        outputs/sar/ais_truth_<stem>.parquet           one row per AIS vessel seen
                                                       near the crop (Recall input)

Pipeline:
  1. pass_ts_utc from the detections file (column, else parquet metadata).
     Crop bbox from the crop .meta.json sidecar (chip_path / input_tif), or --bbox.
  2. AIS positions in [pass - 15 min, pass + 15 min] inside bbox + buffer
     (default 10 km: a 20 kn ship moves ~9.3 km in 15 min).
  3. Per MMSI, position at pass_ts_utc:
       ping at pass time           -> exact
       pings before AND after      -> linear interpolation (in UTM 48N)
       only one side               -> dead-reckon from nearest ping with sog/cog
                                      (skipped when sog/cog missing or invalid)
     ais_time_offset_sec = pass_ts - nearest ping ts (signed; + = ping before pass).
  4. Latest ais_static per MMSI (last non-null value per field) -> length, beam,
     ship_type, vessel_name. is_unknown_length = length null or <= 0.
  5. 1-to-1 optimal assignment (scipy linear_sum_assignment) on UTM 48N
     distances, only pairs <= 400 m allowed. Max matches first, then min distance.
  6. Labels (observable only): MATCHED_AIS | UNMATCHED_SAR_TARGET.
     possible_unmatched_sts_partner = MATCHED_AIS and (possible_merged_pair or
     est_width_m >= 1.8 * ais_beam_m when beam > 0).
  7. AIS truth table: every positioned vessel gets a recall_class:
       MATCHED_SAR | MISSED_GE_MIN_LENGTH | UNMATCHED_UNKNOWN_LENGTH |
       BELOW_MIN_LENGTH | IN_MASKED_AREA | OUTSIDE_CROP | NO_POSITION
     MISSED_GE_MIN_LENGTH = false negatives for Recall (>= 120 m, inside the
     unmasked crop, not matched). Unknown-length vessels are kept, tagged apart.

Fixed, pre-registered constants: do not tune.
Python 3.10+ compatible. No network calls.
"""

from __future__ import annotations

import argparse
import glob
import json
import math
import os
import sys
import warnings
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from pyproj import Transformer

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_OUT_DIR = SCRIPT_DIR / "outputs" / "sar"
DEFAULT_AIS_DIR = SCRIPT_DIR / "data" / "ais" / "parquet"
METRIC_CRS = "EPSG:32648"  # UTM 48N

# ---- Pre-registered Phase 2B constants (do NOT tune) ----
MIN_HULL_LENGTH_M = 120.0
AIS_MATCH_WINDOW_MIN = 15.0
AIS_MATCH_RADIUS_M = 400.0
PERSISTENT_MIN_PASSES = 3        # of last 4 passes (used by later 2B tasks)
PERSISTENT_LAST_N_PASSES = 4
PERSISTENT_WATCH_CIRCLE_M = 500.0
STS_WIDTH_TO_BEAM = 1.8

BBOX_BUFFER_M = 10_000.0
KN_TO_MS = 1852.0 / 3600.0
SOG_MAX_VALID_KN = 102.2          # AIS 102.3 = not available
HEARTBEAT_MISSING_SEC = 180       # same as detect_gaps_phase1.py
OUTAGE_STATES = ("backoff", "connecting")

LABEL_MATCHED = "MATCHED_AIS"
LABEL_UNMATCHED = "UNMATCHED_SAR_TARGET"

_TO_M = Transformer.from_crs("EPSG:4326", METRIC_CRS, always_xy=True)
_TO_LL = Transformer.from_crs(METRIC_CRS, "EPSG:4326", always_xy=True)


class MatchInputError(ValueError):
    pass


# --------------------------------------------------------------------------
# Time / geo helpers
# --------------------------------------------------------------------------
def parse_utc(ts) -> pd.Timestamp:
    t = pd.Timestamp(ts)
    if t.tzinfo is None:
        t = t.tz_localize("UTC")
    return t.tz_convert("UTC")


def iso_z(t: pd.Timestamp) -> str:
    t = parse_utc(t)
    s = t.strftime("%Y-%m-%dT%H:%M:%S")
    if t.microsecond:
        s += f".{t.microsecond // 1000:03d}"
    return s + "Z"


def to_metric(lon, lat):
    x, y = _TO_M.transform(np.asarray(lon, float), np.asarray(lat, float))
    return np.asarray(x), np.asarray(y)


def to_lonlat(x, y):
    lon, lat = _TO_LL.transform(np.asarray(x, float), np.asarray(y, float))
    return np.asarray(lon), np.asarray(lat)


def buffered_bbox(bbox, buffer_m: float = BBOX_BUFFER_M):
    """(minLon, minLat, maxLon, maxLat) grown by buffer_m (approx, in degrees)."""
    min_lon, min_lat, max_lon, max_lat = map(float, bbox)
    dlat = buffer_m / 111_320.0
    mid = math.radians((min_lat + max_lat) / 2)
    dlon = buffer_m / (111_320.0 * max(math.cos(mid), 1e-6))
    return (min_lon - dlon, min_lat - dlat, max_lon + dlon, max_lat + dlat)


def in_bbox(lat, lon, bbox) -> np.ndarray:
    min_lon, min_lat, max_lon, max_lat = bbox
    lat, lon = np.asarray(lat, float), np.asarray(lon, float)
    return (lat >= min_lat) & (lat <= max_lat) & (lon >= min_lon) & (lon <= max_lon)


def _valid_sog(v) -> bool:
    return v is not None and np.isfinite(v) and 0.0 <= v <= SOG_MAX_VALID_KN


def _valid_cog(v) -> bool:
    return v is not None and np.isfinite(v) and 0.0 <= v < 360.0


# --------------------------------------------------------------------------
# Detections input
# --------------------------------------------------------------------------
def read_detections(path: Path):
    """-> (pyarrow table, params dict from parquet metadata)."""
    import pyarrow.parquet as pq
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"detections file not found: {path}")
    table = pq.read_table(path)
    md = table.schema.metadata or {}
    params = {}
    if b"drk_vssl" in md:
        try:
            params = json.loads(md[b"drk_vssl"].decode())
        except (ValueError, UnicodeDecodeError):
            params = {}
    return table, params


def pass_ts_from(table, params: dict, override=None) -> pd.Timestamp:
    if override:
        return parse_utc(override)
    if "pass_ts_utc" in table.column_names and table.num_rows:
        vals = {v for v in table.column("pass_ts_utc").to_pylist() if v}
        if len(vals) > 1:
            raise MatchInputError(f"detections file holds more than one pass_ts_utc: {sorted(vals)}")
        if vals:
            return parse_utc(vals.pop())
    if params.get("pass_ts_utc"):
        return parse_utc(params["pass_ts_utc"])
    raise MatchInputError("no pass_ts_utc in detections file (use --pass-ts)")


def _resolve(p: str | None) -> Path | None:
    if not p:
        return None
    q = Path(p)
    return q if q.is_absolute() else SCRIPT_DIR / q


def locate_crop(table, params: dict) -> tuple[Path | None, dict | None]:
    """Find the crop GeoTIFF + .meta.json sidecar named by the detections file."""
    cands = []
    if params.get("input_tif"):
        cands.append(params["input_tif"])
    if "chip_path" in table.column_names:
        cands.extend(v for v in table.column("chip_path").to_pylist() if v)
    for c in cands:
        tif = _resolve(c)
        meta = tif.with_name(tif.stem + ".meta.json")
        if meta.exists():
            return tif, json.loads(meta.read_text(encoding="utf-8"))
    return (_resolve(cands[0]) if cands else None), None


# --------------------------------------------------------------------------
# AIS input
# --------------------------------------------------------------------------
def find_parquets(spec, sub: str | None = None) -> list[Path]:
    """spec = dir (searched recursively, optionally under sub/), file, or glob."""
    if spec is None:
        return []
    s = str(spec)
    if any(ch in s for ch in "*?["):
        return sorted(Path(p) for p in glob.glob(s, recursive=True) if p.endswith(".parquet"))
    p = Path(s)
    if p.is_file():
        return [p]
    if p.is_dir():
        base = p / sub if sub and (p / sub).is_dir() else p
        return sorted(base.rglob("*.parquet"))
    return []


def _date_ok(path: Path, days: set[str]) -> bool:
    """Skip Hive date=YYYY-MM-DD partitions that cannot hold the window."""
    for part in path.parts:
        if part.startswith("date="):
            return part[5:] in days
    return True


def _window_days(t0: pd.Timestamp, t1: pd.Timestamp) -> set[str]:
    d, out = (t0 - pd.Timedelta(days=1)).date(), set()
    while d <= (t1 + pd.Timedelta(days=1)).date():
        out.add(d.isoformat())
        d += timedelta(days=1)
    return out


def _read_many(files: list[Path], columns=None, filters=None) -> pd.DataFrame:
    import pyarrow.parquet as pq
    frames = []
    for f in files:
        try:
            t = pq.read_table(f, filters=filters)
        except Exception as e:  # corrupt file: warn, keep going
            warnings.warn(f"skipped unreadable parquet {f}: {e}", stacklevel=2)
            continue
        df = t.to_pandas()
        if columns:
            for c in columns:
                if c not in df.columns:
                    df[c] = np.nan
            df = df[columns]
        frames.append(df)
    if not frames:
        return pd.DataFrame(columns=columns or [])
    frames = [f for f in frames if len(f)] or frames[:1]
    return pd.concat(frames, ignore_index=True)


POS_COLS = ["ts_utc", "mmsi", "lat", "lon", "sog_kn", "cog_deg", "true_heading"]
STATIC_COLS = ["ts_utc", "mmsi", "vessel_name", "ship_type", "length_m", "beam_m"]


def _ts_col(df: pd.DataFrame) -> pd.DataFrame:
    if len(df):
        df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
    else:
        df["ts_utc"] = pd.to_datetime(pd.Series([], dtype="object"), utc=True)
    return df


def load_positions(files: list[Path], pass_ts: pd.Timestamp, window_min: float, bbox) -> pd.DataFrame:
    t0 = pass_ts - pd.Timedelta(minutes=window_min)
    t1 = pass_ts + pd.Timedelta(minutes=window_min)
    days = _window_days(t0, t1)
    files = [f for f in files if _date_ok(f, days)]
    filt = [("ts_utc", ">=", t0.to_pydatetime()), ("ts_utc", "<=", t1.to_pydatetime())]
    df = _ts_col(_read_many(files, POS_COLS, filters=filt))
    if df.empty:
        return df
    df = df[(df["ts_utc"] >= t0) & (df["ts_utc"] <= t1)]
    df = df.dropna(subset=["mmsi", "lat", "lon"])
    df = df[in_bbox(df["lat"], df["lon"], bbox)]
    df = df.astype({"mmsi": "int64"})
    return df.sort_values(["mmsi", "ts_utc"]).drop_duplicates(["mmsi", "ts_utc"]).reset_index(drop=True)


def load_static(files: list[Path], mmsis=None) -> pd.DataFrame:
    """Latest record per MMSI; each field = its last non-null value (pandas .last())."""
    df = _ts_col(_read_many(files, STATIC_COLS))
    df = df.dropna(subset=["mmsi"])
    if df.empty:
        return pd.DataFrame(columns=STATIC_COLS).set_index("mmsi")
    df = df.astype({"mmsi": "int64"})
    if mmsis is not None:
        df = df[df["mmsi"].isin(list(mmsis))]
    return df.sort_values(["mmsi", "ts_utc"]).groupby("mmsi").last()


def load_health(files: list[Path], pass_ts: pd.Timestamp, window_min: float) -> pd.DataFrame | None:
    if not files:
        return None
    t0 = pass_ts - pd.Timedelta(minutes=window_min, seconds=2 * HEARTBEAT_MISSING_SEC)
    t1 = pass_ts + pd.Timedelta(minutes=window_min, seconds=2 * HEARTBEAT_MISSING_SEC)
    files = [f for f in files if _date_ok(f, _window_days(t0, t1))]
    df = _ts_col(_read_many(files, ["ts_utc", "connection_state"]))
    return df[(df["ts_utc"] >= t0) & (df["ts_utc"] <= t1)].sort_values("ts_utc")


def coverage_check(health: pd.DataFrame | None, pass_ts: pd.Timestamp,
                   window_min: float = AIS_MATCH_WINDOW_MIN) -> tuple[bool | None, str]:
    """True when the collector was up for the whole +/- window: heartbeats every
    <= 180 s and no backoff/connecting state. None = no health data given."""
    if health is None:
        return None, "no collector_health data given"
    start = pass_ts - pd.Timedelta(minutes=window_min)
    end = pass_ts + pd.Timedelta(minutes=window_min)
    hb = pd.Timedelta(seconds=HEARTBEAT_MISSING_SEC)
    h = health[(health["ts_utc"] >= start - hb) & (health["ts_utc"] <= end + hb)]
    if h.empty:
        return False, "no collector heartbeat in window"
    inside = h[(h["ts_utc"] >= start) & (h["ts_utc"] <= end)]
    st = inside["connection_state"].astype(str).str.lower()
    bad = st[st.isin(OUTAGE_STATES)]
    if len(bad):
        return False, f"collector state {bad.iloc[0]} in window"
    ts = h["ts_utc"].sort_values()
    if ts.iloc[0] > start + hb or ts.iloc[-1] < end - hb:
        return False, "heartbeat missing at window edge"
    gaps = ts.diff().dropna()
    if len(gaps) and gaps.max() > hb:
        return False, f"heartbeat gap {gaps.max().total_seconds():.0f} s in window"
    return True, "collector up for full window"


# --------------------------------------------------------------------------
# Position at pass time
# --------------------------------------------------------------------------
def estimate_positions(pos: pd.DataFrame, pass_ts: pd.Timestamp,
                       window_min: float = AIS_MATCH_WINDOW_MIN) -> pd.DataFrame:
    """One row per MMSI with lat/lon at pass_ts (NaN when not estimable)."""
    cols = ["mmsi", "lat", "lon", "x_m", "y_m", "position_method", "ais_time_offset_sec",
            "n_pings", "sog_kn", "cog_deg", "nearest_ping_utc"]
    rows = []
    win = pd.Timedelta(minutes=window_min)
    for mmsi, g in pos.groupby("mmsi", sort=True):
        g = g[(g["ts_utc"] - pass_ts).abs() <= win]
        if g.empty:
            continue
        dt = (g["ts_utc"] - pass_ts).dt.total_seconds().to_numpy()
        k = int(np.argmin(np.abs(dt)))
        near = g.iloc[k]
        offset = float(-dt[k])  # pass - ping
        before = g[dt <= 0]
        after = g[dt > 0]
        r = {"mmsi": int(mmsi), "n_pings": int(len(g)), "ais_time_offset_sec": round(offset, 3),
             "sog_kn": near["sog_kn"], "cog_deg": near["cog_deg"],
             "nearest_ping_utc": iso_z(near["ts_utc"]), "lat": np.nan, "lon": np.nan,
             "x_m": np.nan, "y_m": np.nan}
        if dt[k] == 0:
            x, y = to_metric(near["lon"], near["lat"])
            r.update(position_method="exact", x_m=float(x), y_m=float(y))
        elif len(before) and len(after):
            b, a = before.iloc[-1], after.iloc[0]
            tb = (b["ts_utc"] - pass_ts).total_seconds()
            ta = (a["ts_utc"] - pass_ts).total_seconds()
            f = (0.0 - tb) / (ta - tb)
            xb, yb = to_metric(b["lon"], b["lat"])
            xa, ya = to_metric(a["lon"], a["lat"])
            r.update(position_method="interpolated",
                     x_m=float(xb + f * (xa - xb)), y_m=float(yb + f * (ya - yb)))
        else:
            sog, cog = near["sog_kn"], near["cog_deg"]
            sog = None if pd.isna(sog) else float(sog)
            cog = None if pd.isna(cog) else float(cog)
            if not _valid_sog(sog):
                r.update(position_method="skipped_invalid_sog")
            elif sog > 0 and not _valid_cog(cog):
                r.update(position_method="skipped_invalid_cog")
            else:
                x0, y0 = to_metric(near["lon"], near["lat"])
                d = sog * KN_TO_MS * offset  # + = forward in time
                th = math.radians(cog) if sog > 0 else 0.0
                r.update(position_method="dead_reckoned_forward" if offset > 0 else "dead_reckoned_backward",
                         x_m=float(x0 + d * math.sin(th)), y_m=float(y0 + d * math.cos(th)))
        if np.isfinite(r["x_m"]):
            lon, lat = to_lonlat(r["x_m"], r["y_m"])
            r.update(lat=round(float(lat), 6), lon=round(float(lon), 6))
        rows.append(r)
    return pd.DataFrame(rows, columns=cols)


def attach_static(est: pd.DataFrame, static: pd.DataFrame) -> pd.DataFrame:
    est = est.copy()
    for c in ("vessel_name", "ship_type", "length_m", "beam_m"):
        est["ais_" + c] = est["mmsi"].map(static[c]) if (len(static) and c in static.columns) else np.nan
    length = pd.to_numeric(est["ais_length_m"], errors="coerce")
    beam = pd.to_numeric(est["ais_beam_m"], errors="coerce")
    est["ais_length_m"] = length.where(length > 0)
    est["ais_beam_m"] = beam.where(beam > 0)
    est["is_unknown_length"] = est["ais_length_m"].isna()
    return est


# --------------------------------------------------------------------------
# Matching
# --------------------------------------------------------------------------
def match_one_to_one(det_xy: np.ndarray, ais_xy: np.ndarray,
                     radius_m: float = AIS_MATCH_RADIUS_M) -> tuple[list[tuple[int, int, float]], np.ndarray]:
    """Optimal 1-to-1 assignment, only pairs <= radius_m. Infeasible pairs cost
    a huge constant, so the solver maximises match count first, then minimises
    total distance. Returns ([(det_i, ais_j, dist_m)], full distance matrix)."""
    from scipy.optimize import linear_sum_assignment
    nd, na = len(det_xy), len(ais_xy)
    if nd == 0 or na == 0:
        return [], np.zeros((nd, na))
    dist = np.hypot(det_xy[:, None, 0] - ais_xy[None, :, 0], det_xy[:, None, 1] - ais_xy[None, :, 1])
    big = 1e9
    cost = np.where(dist <= radius_m, dist, big)
    ri, ci = linear_sum_assignment(cost)
    pairs = [(int(i), int(j), float(dist[i, j])) for i, j in zip(ri, ci) if dist[i, j] <= radius_m]
    return pairs, dist


def sts_flag(label: str, merged, width, beam) -> bool:
    if label != LABEL_MATCHED:
        return False
    if bool(merged):
        return True
    return bool(beam is not None and np.isfinite(beam) and beam > 0 and width is not None
                and np.isfinite(width) and width >= STS_WIDTH_TO_BEAM * beam)


def crop_mask_lookup(bbox, meta: dict | None, tif: Path | None, mask_dir):
    """-> fn(lat, lon) -> True when point is masked / nodata / outside crop.
    Uses masks_phase2a.build_exclusion_mask on the crop grid; nodata from the
    GeoTIFF when it exists on disk."""
    from rasterio.transform import from_bounds, rowcol
    import masks_phase2a
    w = int((meta or {}).get("width_px", 500))
    h = int((meta or {}).get("height_px", 500))
    tr = from_bounds(*bbox, w, h)
    mask = masks_phase2a.build_exclusion_mask(tr, w, h, crs="EPSG:4326", mask_dir=mask_dir)
    if tif is not None and Path(tif).exists() and meta:
        try:
            import rasterio
            with rasterio.open(tif) as src:
                if (src.width, src.height) == (w, h):
                    nod = int(meta.get("encoding", {}).get("nodata_dn", 0))
                    mask = mask | (src.read(1) == nod)
        except Exception as e:  # unreadable tif: masks only
            warnings.warn(f"crop tif unreadable, nodata not applied: {e}", stacklevel=2)

    def lookup(lat: float, lon: float) -> bool:
        r, c = rowcol(tr, lon, lat)
        if r < 0 or c < 0 or r >= h or c >= w:
            return True
        return bool(mask[r, c])
    lookup.unmasked_frac = float(1.0 - mask.mean()) if mask.size else 0.0
    return lookup


def bbox_area_km2(bbox) -> float:
    """Geodesic area of a lon/lat bbox in km^2."""
    from pyproj import Geod
    a, b, c, d = map(float, bbox)
    area, _ = Geod(ellps="WGS84").polygon_area_perimeter([a, c, c, a], [b, b, d, d])
    return abs(area) / 1e6


# --------------------------------------------------------------------------
# Outputs
# --------------------------------------------------------------------------
NEW_FIELDS = [
    ("matched_mmsi", "int64"), ("match_distance_m", "float64"),
    ("ais_time_offset_sec", "float64"), ("ais_position_method", "string"),
    ("ais_length_m", "float64"), ("ais_beam_m", "float64"),
    ("ais_ship_type", "int32"), ("ais_vessel_name", "string"),
    ("is_unknown_length", "bool"), ("label", "string"),
    ("possible_unmatched_sts_partner", "bool"), ("coverage_verified", "bool"),
    ("nearest_ais_m", "float64"), ("caveats_json", "string"),
]

TRUTH_FIELDS = [
    ("mmsi", "int64"), ("pass_ts_utc", "string"), ("lat", "float64"), ("lon", "float64"),
    ("position_method", "string"), ("ais_time_offset_sec", "float64"), ("n_pings", "int32"),
    ("nearest_ping_utc", "string"), ("sog_kn", "float64"), ("cog_deg", "float64"),
    ("ais_vessel_name", "string"), ("ais_ship_type", "int32"),
    ("ais_length_m", "float64"), ("ais_beam_m", "float64"), ("is_unknown_length", "bool"),
    ("in_crop", "bool"), ("in_masked_area", "bool"),
    ("matched_detection_id", "string"), ("match_distance_m", "float64"),
    ("recall_class", "string"), ("coverage_verified", "bool"),
]


def _pa_type(name: str):
    import pyarrow as pa
    return {"int64": pa.int64(), "int32": pa.int32(), "float64": pa.float64(),
            "string": pa.string(), "bool": pa.bool_()}[name]


def output_paths(det_path: Path, out_dir: Path = DEFAULT_OUT_DIR) -> tuple[Path, Path, Path]:
    stem = Path(det_path).stem
    if stem.startswith("detections_"):
        stem = stem[len("detections_"):]
    o = Path(out_dir)
    return (o / f"matched_{stem}.parquet", o / f"matched_{stem}.geojson",
            o / f"ais_truth_{stem}.parquet")


def _clean(v):
    if isinstance(v, (np.floating, float)):
        return None if not np.isfinite(v) else float(v)
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, np.bool_):
        return bool(v)
    if v is pd.NA or v is pd.NaT:
        return None
    return v


def _write_parquet(rows: list[dict], schema, path: Path, meta: dict) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    clean = [{k: _clean(r.get(k)) for k in schema.names} for r in rows]
    t = pa.Table.from_pylist(clean, schema=schema) if clean else schema.empty_table()
    t = t.replace_schema_metadata({b"drk_vssl": json.dumps(meta, default=str).encode()})
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    pq.write_table(t, tmp, compression="zstd")
    os.replace(tmp, path)


def write_outputs(det_rows: list[dict], det_schema, truth_rows: list[dict], det_path: Path,
                  out_dir: Path, meta: dict) -> tuple[Path, Path, Path]:
    import pyarrow as pa
    pq_path, gj_path, truth_path = output_paths(det_path, out_dir)
    fields = [f for f in det_schema if f.name not in dict(NEW_FIELDS)]
    schema = pa.schema(fields + [pa.field(n, _pa_type(t)) for n, t in NEW_FIELDS])
    _write_parquet(det_rows, schema, pq_path, meta)
    truth_schema = pa.schema([pa.field(n, _pa_type(t)) for n, t in TRUTH_FIELDS])
    _write_parquet(truth_rows, truth_schema, truth_path, meta)

    feats = []
    for r in det_rows:
        props = {k: _clean(r.get(k)) for k in schema.names}
        feats.append({"type": "Feature", "id": r.get("detection_id"),
                      "geometry": {"type": "Point", "coordinates": [props.get("lon"), props.get("lat")]},
                      "properties": props})
    fc = {"type": "FeatureCollection", "name": pq_path.stem, "drk_vssl": meta, "features": feats}
    tmp = gj_path.with_name(gj_path.name + ".part")
    tmp.write_text(json.dumps(fc, indent=1, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, gj_path)
    return pq_path, gj_path, truth_path


# --------------------------------------------------------------------------
# Driver
# --------------------------------------------------------------------------
def run(det_path: Path, ais_dir=DEFAULT_AIS_DIR, positions=None, static=None, health=None,
        out_dir: Path = DEFAULT_OUT_DIR, bbox=None, mask_dir="masks", pass_ts=None,
        buffer_m: float = BBOX_BUFFER_M) -> dict:
    table, params = read_detections(det_path)
    pts = pass_ts_from(table, params, pass_ts)
    tif, meta = locate_crop(table, params)
    if bbox is None:
        if not meta or "bbox" not in meta:
            raise MatchInputError("crop bbox unknown: crop .meta.json not found (use --bbox)")
        bbox = meta["bbox"]
    bbox = tuple(float(v) for v in bbox)
    if not (bbox[0] < bbox[2] and bbox[1] < bbox[3]):
        raise MatchInputError(f"bad bbox {bbox}")

    pos_files = find_parquets(positions if positions else ais_dir, None if positions else "ais_positions")
    sta_files = find_parquets(static if static else ais_dir, None if static else "ais_static")
    hea_files = find_parquets(health if health else ais_dir, None if health else "collector_health") \
        if (health or (ais_dir and Path(ais_dir, "collector_health").is_dir())) else []
    if not pos_files:
        raise MatchInputError(f"no ais_positions parquet found ({positions or ais_dir})")

    pos = load_positions(pos_files, pts, AIS_MATCH_WINDOW_MIN, buffered_bbox(bbox, buffer_m))
    est = estimate_positions(pos, pts, AIS_MATCH_WINDOW_MIN)
    sta = load_static(sta_files, est["mmsi"].tolist() if len(est) else [])
    est = attach_static(est, sta)
    cov, cov_reason = coverage_check(load_health(hea_files, pts, AIS_MATCH_WINDOW_MIN), pts)

    dets = table.to_pylist()
    det_xy = np.column_stack(to_metric([d["lon"] for d in dets], [d["lat"] for d in dets])) \
        if dets else np.zeros((0, 2))
    has_pos = est[np.isfinite(est["x_m"].astype(float))].reset_index(drop=True) if len(est) else est
    ais_xy = has_pos[["x_m", "y_m"]].to_numpy(float) if len(has_pos) else np.zeros((0, 2))
    pairs, dist = match_one_to_one(det_xy, ais_xy, AIS_MATCH_RADIUS_M)
    by_det = {i: (j, dd) for i, j, dd in pairs}
    by_ais = {j: (i, dd) for i, j, dd in pairs}

    # ---- per-detection rows
    out_rows = []
    for i, d in enumerate(dets):
        r = dict(d)
        cav = []
        r["nearest_ais_m"] = round(float(dist[i].min()), 1) if dist.size else None
        if i in by_det:
            j, dd = by_det[i]
            a = has_pos.iloc[j]
            r.update(label=LABEL_MATCHED, matched_mmsi=int(a["mmsi"]), match_distance_m=round(dd, 1),
                     ais_time_offset_sec=a["ais_time_offset_sec"], ais_position_method=a["position_method"],
                     ais_length_m=a["ais_length_m"], ais_beam_m=a["ais_beam_m"],
                     ais_ship_type=None if pd.isna(a["ais_ship_type"]) else int(a["ais_ship_type"]),
                     ais_vessel_name=None if pd.isna(a["ais_vessel_name"]) else str(a["ais_vessel_name"]),
                     is_unknown_length=bool(a["is_unknown_length"]))
            if a["position_method"].startswith("dead_reckoned"):
                cav.append(f"AIS position dead-reckoned {abs(a['ais_time_offset_sec']):.0f} s from one ping")
            if a["is_unknown_length"]:
                cav.append("matched AIS vessel has no length in ais_static")
            elif d.get("est_length_m") is not None and np.isfinite(a["ais_length_m"]):
                ratio = d["est_length_m"] / a["ais_length_m"]
                if ratio > 1.5 or ratio < 0.67:
                    cav.append(f"SAR length {d['est_length_m']:.0f} m vs AIS length {a['ais_length_m']:.0f} m")
        else:
            r.update(label=LABEL_UNMATCHED, matched_mmsi=None, match_distance_m=None,
                     ais_time_offset_sec=None, ais_position_method=None, ais_length_m=None,
                     ais_beam_m=None, ais_ship_type=None, ais_vessel_name=None, is_unknown_length=None)
            cav.append(f"no AIS position within {AIS_MATCH_RADIUS_M:.0f} m at pass time "
                       f"(+/-{AIS_MATCH_WINDOW_MIN:.0f} min window)")
        sts = sts_flag(r["label"], d.get("possible_merged_pair"), d.get("est_width_m"), r.get("ais_beam_m"))
        r["possible_unmatched_sts_partner"] = sts
        if sts:
            beam = r.get("ais_beam_m")
            btxt = f"{beam:.0f} m" if beam is not None and np.isfinite(beam) else "unknown"
            cav.append(f"SAR blob width {d.get('est_width_m', float('nan')):.0f} m vs matched AIS beam {btxt}: "
                       "blob may hold a second hull alongside with no AIS match; needs visual check")
        if d.get("touches_edge"):
            cav.append("detection touches crop edge or mask; size may be cut")
        if cov is not True:
            cav.append(f"AIS coverage not verified: {cov_reason}")
        r["coverage_verified"] = cov
        r["caveats_json"] = json.dumps(cav)
        out_rows.append(r)

    # ---- AIS truth rows (Recall input)
    lookup = crop_mask_lookup(bbox, meta, tif, mask_dir)
    pos_idx = {int(m): k for k, m in enumerate(has_pos["mmsi"])} if len(has_pos) else {}
    truth = []
    for _, a in est.iterrows():
        t = {"mmsi": int(a["mmsi"]), "pass_ts_utc": iso_z(pts), "lat": a["lat"], "lon": a["lon"],
             "position_method": a["position_method"], "ais_time_offset_sec": a["ais_time_offset_sec"],
             "n_pings": a["n_pings"], "nearest_ping_utc": a["nearest_ping_utc"],
             "sog_kn": a["sog_kn"], "cog_deg": a["cog_deg"],
             "ais_vessel_name": None if pd.isna(a["ais_vessel_name"]) else str(a["ais_vessel_name"]),
             "ais_ship_type": None if pd.isna(a["ais_ship_type"]) else int(a["ais_ship_type"]),
             "ais_length_m": a["ais_length_m"], "ais_beam_m": a["ais_beam_m"],
             "is_unknown_length": bool(a["is_unknown_length"]), "coverage_verified": cov,
             "matched_detection_id": None, "match_distance_m": None}
        if not np.isfinite(a["lat"]):
            t.update(in_crop=None, in_masked_area=None, recall_class="NO_POSITION")
        else:
            inside = bool(in_bbox(a["lat"], a["lon"], bbox))
            masked = bool(lookup(a["lat"], a["lon"])) if inside else None
            t.update(in_crop=inside, in_masked_area=masked)
            j = pos_idx.get(int(a["mmsi"]))
            if j is not None and j in by_ais:
                i, dd = by_ais[j]
                t.update(matched_detection_id=dets[i].get("detection_id"), match_distance_m=round(dd, 1),
                         recall_class="MATCHED_SAR")
            elif not inside:
                t["recall_class"] = "OUTSIDE_CROP"
            elif masked:
                t["recall_class"] = "IN_MASKED_AREA"
            elif t["is_unknown_length"]:
                t["recall_class"] = "UNMATCHED_UNKNOWN_LENGTH"
            elif a["ais_length_m"] >= MIN_HULL_LENGTH_M:
                t["recall_class"] = "MISSED_GE_MIN_LENGTH"
            else:
                t["recall_class"] = "BELOW_MIN_LENGTH"
        truth.append(t)

    n_match = sum(r["label"] == LABEL_MATCHED for r in out_rows)
    summary = {
        "n_detections": len(out_rows), "n_matched": n_match, "n_unmatched": len(out_rows) - n_match,
        "n_possible_sts_partner": sum(bool(r["possible_unmatched_sts_partner"]) for r in out_rows),
        "n_ais_positioned": int(len(has_pos)), "n_ais_vessels": int(len(est)),
        "n_ais_ge_min_in_crop_matched": sum(t["recall_class"] == "MATCHED_SAR" and not t["is_unknown_length"]
                                            and (t["ais_length_m"] or 0) >= MIN_HULL_LENGTH_M
                                            and t["in_crop"] and not t["in_masked_area"] for t in truth),
        "n_missed_ais_ge_min": sum(t["recall_class"] == "MISSED_GE_MIN_LENGTH" for t in truth),
        "n_unmatched_unknown_length": sum(t["recall_class"] == "UNMATCHED_UNKNOWN_LENGTH" for t in truth),
        "coverage_verified": cov, "coverage_reason": cov_reason,
    }
    meta_out = {
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "input_detections": str(det_path), "pass_ts_utc": iso_z(pts), "crop_bbox": list(bbox),
        "crop_area_km2": round(bbox_area_km2(bbox), 4),
        "unmasked_area_km2": round(bbox_area_km2(bbox) * lookup.unmasked_frac, 4),
        "constants": {"MIN_HULL_LENGTH_M": MIN_HULL_LENGTH_M, "AIS_MATCH_WINDOW_MIN": AIS_MATCH_WINDOW_MIN,
                      "AIS_MATCH_RADIUS_M": AIS_MATCH_RADIUS_M, "STS_WIDTH_TO_BEAM": STS_WIDTH_TO_BEAM,
                      "BBOX_BUFFER_M": buffer_m, "metric_crs": METRIC_CRS},
        "summary": summary,
    }
    pq_path, gj_path, truth_path = write_outputs(out_rows, table.schema, truth, det_path, out_dir, meta_out)
    return {"rows": out_rows, "truth": truth, "summary": summary, "pass_ts_utc": pts,
            "paths": (pq_path, gj_path, truth_path)}


def summary_text(name: str, s: dict) -> str:
    cov = {True: "yes", False: "NO", None: "unknown"}[s["coverage_verified"]]
    return "\n".join([
        f"{name}",
        f"  SAR detections (>= {MIN_HULL_LENGTH_M:.0f} m) : {s['n_detections']}",
        f"  MATCHED_AIS                    : {s['n_matched']}",
        f"  UNMATCHED_SAR_TARGET           : {s['n_unmatched']}",
        f"  possible STS partner (merged)  : {s['n_possible_sts_partner']}",
        f"  missed AIS >= {MIN_HULL_LENGTH_M:.0f} m (unmasked)  : {s['n_missed_ais_ge_min']}",
        f"  unmatched AIS, unknown length  : {s['n_unmatched_unknown_length']}",
        f"  AIS vessels positioned         : {s['n_ais_positioned']} / {s['n_ais_vessels']}",
        f"  AIS coverage verified          : {cov} ({s['coverage_reason']})",
    ])


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Phase 2B: match SAR detections to AIS (offline, local files).")
    ap.add_argument("detections", type=Path, nargs="+", help="detections_<stem>.parquet from detect_sar_phase2a.py")
    ap.add_argument("--ais-dir", type=Path, default=DEFAULT_AIS_DIR,
                    help="root with ais_positions/, ais_static/, collector_health/")
    ap.add_argument("--positions", help="override: ais_positions dir/file/glob")
    ap.add_argument("--static", help="override: ais_static dir/file/glob")
    ap.add_argument("--health", help="override: collector_health dir/file/glob")
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    ap.add_argument("--mask-dir", default="masks")
    ap.add_argument("--bbox", type=float, nargs=4, metavar=("MIN_LON", "MIN_LAT", "MAX_LON", "MAX_LAT"),
                    help="crop bbox if the .meta.json sidecar is not on disk")
    ap.add_argument("--pass-ts", help="override pass_ts_utc (ISO UTC)")
    ap.add_argument("--buffer-m", type=float, default=BBOX_BUFFER_M, help="AIS prefilter buffer around crop")
    return ap


def main(argv: list[str] | None = None) -> int:
    a = build_parser().parse_args(argv)
    rc = 0
    for det in a.detections:
        try:
            res = run(det, a.ais_dir, a.positions, a.static, a.health, a.out_dir,
                      a.bbox, a.mask_dir, a.pass_ts, a.buffer_m)
        except (FileNotFoundError, MatchInputError, ValueError, KeyError) as e:
            print(f"[error] {det}: {e}", file=sys.stderr)
            rc = 1
            continue
        print("\n" + summary_text(f"{Path(det).name} @ {iso_z(res['pass_ts_utc'])}", res["summary"]))
        for p in res["paths"]:
            print(f"[ok] {p}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
