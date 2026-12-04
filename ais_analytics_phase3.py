#!/usr/bin/env python3
"""
ais_analytics_phase3.py - Phase 3-2: AIS behaviour analytics on observable telemetry.

Input : data/ais/parquet/ais_positions/**/*.parquet     (Phase 0 compactor)
        data/ais/parquet/ais_static/**/*.parquet
        data/ais/parquet/collector_health/**/*.parquet  (1-minute heartbeat)
        masks/anchorages_phase3.geojson                  (build_anchorages_phase3.py)
Output: outputs/ais_phase3/h3_baselines_phase3.parquet   hourly H3 r7 traffic + baselines
        outputs/ais_phase3/gaps_phase3.parquet           AIS silence gaps, gated
        outputs/ais_phase3/loitering_phase3.parquet      OPEN_WATER_LOITERING events
        outputs/ais_phase3/proximity_phase3.parquet      OPEN_WATER_PROXIMITY events
        outputs/ais_phase3/events_phase3.geojson         all events as points
        outputs/ais_phase3/summary_phase3.json           counts + parameters

Labels are strictly observable telemetry descriptions (no intent implied):
  COVERED_AIS_GAP | INSUFFICIENT_DATA | RECEIVER_OUTAGE |
  OPEN_WATER_LOITERING | OPEN_WATER_PROXIMITY

Anchorage rule: a point is "suppressed" only when it lies inside a polygon with
suppress_open_water_alerts == true AND it is not inside any polygon with
is_opl_zone == true. Eastern OPL zones are therefore NEVER suppressed, even
where they overlap a suppressing polygon.

Pipeline:
  1. Hourly collector uptime (DuckDB): minutes with a 'connected' heartbeat / 60.
  2. H3 r7 baselines (DuckDB): per cell-hour ping count + unique MMSI, dense
     (zero-filled) over every cell ever seen and every hour spanned by positions
     or heartbeats. Each day's baseline = median of the
     hourly values of the PRIOR 7 UTC days (the current day is never part of its
     own baseline), skipping hours whose collector uptime < 95 %.
  3. Gaps: consecutive pings of one MMSI >= 12 h apart, last ping before the gap
     inside the AOI shrunk 5 km inward (UTM 48N), not in a suppressed anchorage.
       Gate 1: collector uptime over the gap < 95 %        -> INSUFFICIENT_DATA
       Gate 2: unique MMSIs in the vessel's cell + ring-1 neighbours during the
               gap's whole hours < 50 % of their summed baseline -> RECEIVER_OUTAGE
               (no baseline at all -> INSUFFICIENT_DATA)
       both pass                                            -> COVERED_AIS_GAP
  4. Loitering: sog_kn < 1.0 for >= 6 h continuously (pings <= 60 min apart),
     outside suppressed anchorages.
  5. Proximity: positions binned to 10 min (last ping per bin, UTM 48N). Pairs
     of distinct vessels <= 200 m apart in a bin, outside suppressed anchorages;
     runs with bin gaps <= 60 min lasting >= 6 h.
  6. Length: MIN_HULL_LENGTH_M = 120 from the latest ais_static length.
     length_class ge_min_length | unknown_length (kept, tagged apart) |
     below_min_length (dropped, counted).
  7. Draught: last static draught before the event start vs first after the
     event end (within 7 days). draught_delta_flag when |delta| >= 1.0 m.
     caveats_json is mandatory on every event row.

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
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import h3
import numpy as np
import pandas as pd
import shapely
from pyproj import Transformer
from shapely.geometry import box, shape
from shapely.ops import unary_union

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_AIS_DIR = SCRIPT_DIR / "data" / "ais" / "parquet"
DEFAULT_ANCHORAGES = SCRIPT_DIR / "masks" / "anchorages_phase3.geojson"
DEFAULT_OUT_DIR = SCRIPT_DIR / "outputs" / "ais_phase3"
PHASE1_OUT_DIR = SCRIPT_DIR / "outputs"
MASK_DIR = SCRIPT_DIR / "masks"

WGS84 = "EPSG:4326"
METRIC_CRS = "EPSG:32648"  # UTM 48N, same as Phase 2

# ---- Fixed project constants ----
AOI_BBOX = (104.0, 1.2, 105.5, 2.6)  # minLon, minLat, maxLon, maxLat
AOI_INWARD_BUFFER_M = 5_000.0
MIN_HULL_LENGTH_M = 120.0
H3_RES = 7

GAP_MIN_HOURS = 12.0
MIN_UPTIME_FRAC = 0.95
NEIGHBOR_MIN_FRAC = 0.50
BASELINE_DAYS = 7
BASELINE_MIN_HOURS = 24          # fewer valid prior hours -> no baseline

LOITER_MAX_SOG_KN = 1.0          # strict: sog_kn < 1.0
LOITER_MIN_HOURS = 6.0
MAX_PING_GAP_MIN = 60.0          # "continuous": consecutive pings <= 60 min apart

PROX_MAX_DIST_M = 200.0
PROX_MIN_HOURS = 6.0
PROX_BIN_MIN = 10.0
PROX_MAX_BIN_GAP_MIN = 60.0

DRAUGHT_DELTA_M = 1.0
DRAUGHT_WINDOW_H = 168.0

LABEL_GAP = "COVERED_AIS_GAP"
LABEL_LOITER = "OPEN_WATER_LOITERING"
LABEL_PROX = "OPEN_WATER_PROXIMITY"
LABEL_INSUFFICIENT = "INSUFFICIENT_DATA"
LABEL_OUTAGE = "RECEIVER_OUTAGE"
ALLOWED_LABELS = (LABEL_GAP, LABEL_LOITER, LABEL_PROX, LABEL_INSUFFICIENT, LABEL_OUTAGE)

LEN_OK, LEN_UNKNOWN, LEN_BELOW = "ge_min_length", "unknown_length", "below_min_length"

CAVEAT_OBSERVABLE = ("Label describes observable AIS telemetry only. It is not, by itself, "
                     "evidence of any vessel activity or intent.")
CAVEAT_DRAUGHT = ("AIS draught (ais_static.draught_m) is entered manually by the crew and is "
                  "often stale or wrong; a draught change cannot alone prove cargo transfer.")
CAVEAT_GAP = ("AIS silence can come from terrestrial receiver range, equipment faults or "
              "reception conditions, even when collector uptime and neighbour traffic look normal.")
CAVEAT_UNKNOWN_LEN = "Vessel length unknown in ais_static; not counted with >= 120 m vessels."

PROTECTED_NAMES = ("anchorages.geojson", "anchorages_phase3.geojson", "manual_infra_mask.geojson",
                   "osm_coast_ports.geojson", "gfw_offshore_infra.geojson",
                   "dark_events_phase1.csv", "dark_events_phase1.parquet",
                   "h3_coverage_phase1.parquet", "opl_map_phase1.html")
OUT_FILES = {
    "baselines": "h3_baselines_phase3.parquet",
    "gaps": "gaps_phase3.parquet",
    "loitering": "loitering_phase3.parquet",
    "proximity": "proximity_phase3.parquet",
    "geojson": "events_phase3.geojson",
    "summary": "summary_phase3.json",
}

POS_COLS = ["ts_utc", "mmsi", "lat", "lon", "sog_kn", "h3_r7"]
STATIC_COLS = ["ts_utc", "mmsi", "length_m", "draught_m"]
HEALTH_COLS = ["ts_utc", "connection_state"]

_TO_M = Transformer.from_crs(WGS84, METRIC_CRS, always_xy=True)
_TO_LL = Transformer.from_crs(METRIC_CRS, WGS84, always_xy=True)


class AnalyticsError(RuntimeError):
    pass


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def to_metric(lon, lat):
    x, y = _TO_M.transform(np.asarray(lon, float), np.asarray(lat, float))
    return np.asarray(x, float), np.asarray(y, float)


def to_lonlat(x, y):
    lon, lat = _TO_LL.transform(np.asarray(x, float), np.asarray(y, float))
    return np.asarray(lon, float), np.asarray(lat, float)


def naive_utc(s) -> pd.Series:
    """Any timestamp-ish Series -> tz-naive UTC datetime64[ns]."""
    t = pd.to_datetime(s, errors="coerce", utc=True)
    return t.dt.tz_convert("UTC").dt.tz_localize(None)


def iso_z(t) -> str | None:
    if t is None or pd.isna(t):
        return None
    return pd.Timestamp(t).strftime("%Y-%m-%dT%H:%M:%SZ")


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def inner_aoi_metric(bbox=AOI_BBOX, inward_m: float = AOI_INWARD_BUFFER_M):
    """AOI polygon in UTM 48N shrunk inward by inward_m."""
    w, s, e, n = bbox
    lon = np.array([w, e, e, w, w], float)
    lat = np.array([s, s, n, n, s], float)
    # densify edges so the projected box keeps its shape
    t = np.linspace(0, 1, 50)
    plon = np.concatenate([lon[i] + (lon[i + 1] - lon[i]) * t for i in range(4)])
    plat = np.concatenate([lat[i] + (lat[i + 1] - lat[i]) * t for i in range(4)])
    x, y = to_metric(plon, plat)
    return shapely.Polygon(np.column_stack([x, y])).buffer(-inward_m)


def caveats(*extra: str) -> str:
    items = [CAVEAT_OBSERVABLE, CAVEAT_DRAUGHT, *[e for e in extra if e]]
    return json.dumps(list(dict.fromkeys(items)))


# --------------------------------------------------------------------------
# Input
# --------------------------------------------------------------------------
def find_parquets(spec, sub: str) -> list[Path]:
    """spec = ais parquet root (searched under sub/), a dir, file, or glob."""
    if spec is None:
        return []
    s = str(spec)
    if any(ch in s for ch in "*?["):
        return sorted(Path(p) for p in glob.glob(s, recursive=True) if p.endswith(".parquet"))
    p = Path(s)
    if p.is_file():
        return [p]
    if p.is_dir():
        base = p / sub if (p / sub).is_dir() else None
        return sorted(base.rglob("*.parquet")) if base else []
    return []


def read_parquets(files: list[Path], columns: list[str]) -> pd.DataFrame:
    import pyarrow.parquet as pq
    frames = []
    for f in files:
        try:
            names = pq.read_schema(f).names
            df = pq.read_table(f, columns=[c for c in columns if c in names]).to_pandas()
        except Exception as e:  # corrupt file: warn, keep going
            warnings.warn(f"skipped unreadable parquet {f}: {e}", stacklevel=2)
            continue
        for c in columns:
            if c not in df.columns:
                df[c] = np.nan
        frames.append(df[columns])
    if not frames:
        return pd.DataFrame(columns=columns)
    frames = [f for f in frames if len(f)] or frames[:1]
    return pd.concat(frames, ignore_index=True)


def load_tables(ais_dir) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    pos = read_parquets(find_parquets(ais_dir, "ais_positions"), POS_COLS)
    static = read_parquets(find_parquets(ais_dir, "ais_static"), STATIC_COLS)
    health = read_parquets(find_parquets(ais_dir, "collector_health"), HEALTH_COLS)
    if not len(pos):
        warnings.warn(f"no ais_positions rows under {ais_dir}", stacklevel=2)
    if not len(health):
        warnings.warn("no collector_health rows: gaps will be INSUFFICIENT_DATA", stacklevel=2)
    return pos, static, health


def clean_positions(pos: pd.DataFrame, bbox=AOI_BBOX) -> pd.DataFrame:
    df = pos.copy()
    df["ts_utc"] = naive_utc(df["ts_utc"])
    for c in ("mmsi", "lat", "lon", "sog_kn"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    w, s, e, n = bbox
    df = df[df["ts_utc"].notna() & df["mmsi"].notna()
            & df["lat"].between(s, n) & df["lon"].between(w, e)].copy()
    df["mmsi"] = df["mmsi"].astype("int64")
    df = df.drop_duplicates(["mmsi", "ts_utc"]).sort_values(["mmsi", "ts_utc"]).reset_index(drop=True)
    df["sog_kn"] = df["sog_kn"].where((df["sog_kn"] >= 0) & (df["sog_kn"] < 102.3))
    cells = df["h3_r7"].astype(object).where(df["h3_r7"].notna(), None)
    miss = cells.isna()
    if miss.any():
        cells[miss] = [h3.latlng_to_cell(la, lo, H3_RES)
                       for la, lo in zip(df.loc[miss, "lat"], df.loc[miss, "lon"])]
    df["h3_r7"] = cells.astype(str)
    df["x"], df["y"] = to_metric(df["lon"].to_numpy(), df["lat"].to_numpy())
    return df


# --------------------------------------------------------------------------
# Anchorages
# --------------------------------------------------------------------------
def load_anchorages(path: Path | None):
    """-> (suppress_union | None, opl_union | None, stats). OPL always wins."""
    stats = {"anchorage_features": 0, "suppress_features": 0, "opl_features": 0}
    if path is None:
        return None, None, stats
    path = Path(path)
    if not path.is_file():
        raise AnalyticsError(f"anchorages file not found: {path} "
                             "(run build_anchorages_phase3.py or pass --no-anchorages)")
    fc = json.loads(path.read_text(encoding="utf-8"))
    sup, opl = [], []
    for f in fc.get("features") or []:
        p = f.get("properties") or {}
        if not f.get("geometry"):
            continue
        g = shape(f["geometry"])
        if g.is_empty:
            continue
        stats["anchorage_features"] += 1
        is_opl = p.get("is_opl_zone") is True
        sup_flag = p.get("suppress_open_water_alerts") is True
        if is_opl:
            opl.append(g)
            stats["opl_features"] += 1
            if sup_flag:
                warnings.warn(f"{p.get('zone_id')}: is_opl_zone=true with suppress=true; "
                              "treated as NOT suppressed", stacklevel=2)
        elif sup_flag:
            sup.append(g)
            stats["suppress_features"] += 1
    sup_u = unary_union(sup) if sup else None
    opl_u = unary_union(opl) if opl else None
    for g in (sup_u, opl_u):
        if g is not None:
            shapely.prepare(g)
    return sup_u, opl_u, stats


def tag_zones(df: pd.DataFrame, sup_u, opl_u) -> pd.DataFrame:
    lon, lat = df["lon"].to_numpy(float), df["lat"].to_numpy(float)
    in_opl = shapely.contains_xy(opl_u, lon, lat) if opl_u is not None and len(df) else np.zeros(len(df), bool)
    in_sup = shapely.contains_xy(sup_u, lon, lat) if sup_u is not None and len(df) else np.zeros(len(df), bool)
    df["in_opl_zone"] = np.asarray(in_opl, bool)
    df["suppressed"] = np.asarray(in_sup, bool) & ~df["in_opl_zone"].to_numpy()
    return df


# --------------------------------------------------------------------------
# Static: length + draught
# --------------------------------------------------------------------------
def static_lengths(static: pd.DataFrame) -> pd.DataFrame:
    """mmsi -> length_m (latest valid) + length_class."""
    s = static.copy()
    s["ts_utc"] = naive_utc(s["ts_utc"])
    s["mmsi"] = pd.to_numeric(s["mmsi"], errors="coerce")
    s["length_m"] = pd.to_numeric(s["length_m"], errors="coerce")
    s = s[s["mmsi"].notna() & (s["length_m"] > 0)].sort_values(["mmsi", "ts_utc"])
    out = s.groupby(s["mmsi"].astype("int64"))["length_m"].last().to_frame()
    out.index.name = "mmsi"
    return out


def length_class(length_m) -> str:
    if length_m is None or not np.isfinite(length_m) or length_m <= 0:
        return LEN_UNKNOWN
    return LEN_OK if length_m >= MIN_HULL_LENGTH_M else LEN_BELOW


def add_length(df: pd.DataFrame, lengths: pd.DataFrame, col="mmsi", prefix="") -> pd.DataFrame:
    lm = df[col].map(lengths["length_m"]) if len(lengths) else pd.Series(np.nan, index=df.index)
    df[prefix + "length_m"] = lm.astype(float)
    df[prefix + "length_class"] = [length_class(v) for v in df[prefix + "length_m"]]
    return df


def draught_table(static: pd.DataFrame) -> dict[int, tuple[np.ndarray, np.ndarray]]:
    s = static.copy()
    s["ts_utc"] = naive_utc(s["ts_utc"])
    s["mmsi"] = pd.to_numeric(s["mmsi"], errors="coerce")
    s["draught_m"] = pd.to_numeric(s["draught_m"], errors="coerce")
    s = s[s["mmsi"].notna() & s["ts_utc"].notna() & (s["draught_m"] > 0)].sort_values("ts_utc")
    return {int(m): (g["ts_utc"].to_numpy("datetime64[ns]"), g["draught_m"].to_numpy(float))
            for m, g in s.groupby("mmsi")}


def draught_delta(table, mmsi: int, start, end, window_h: float = DRAUGHT_WINDOW_H) -> dict:
    out = {"draught_before_m": np.nan, "draught_before_ts_utc": None,
           "draught_after_m": np.nan, "draught_after_ts_utc": None,
           "draught_delta_m": np.nan, "draught_delta_flag": False}
    if mmsi not in table:
        return out
    ts, val = table[mmsi]
    start, end = np.datetime64(pd.Timestamp(start), "ns"), np.datetime64(pd.Timestamp(end), "ns")
    win = np.timedelta64(int(window_h * 3600), "s")
    i = np.searchsorted(ts, start, side="right") - 1
    j = np.searchsorted(ts, end, side="left")
    if i >= 0 and ts[i] >= start - win:
        out["draught_before_m"], out["draught_before_ts_utc"] = float(val[i]), iso_z(ts[i])
    if j < len(ts) and ts[j] <= end + win:
        out["draught_after_m"], out["draught_after_ts_utc"] = float(val[j]), iso_z(ts[j])
    if np.isfinite(out["draught_before_m"]) and np.isfinite(out["draught_after_m"]):
        d = round(out["draught_after_m"] - out["draught_before_m"], 3)
        out["draught_delta_m"] = d
        out["draught_delta_flag"] = bool(abs(d) >= DRAUGHT_DELTA_M - 1e-9)
    return out


# --------------------------------------------------------------------------
# 1-2. DuckDB: collector uptime + H3 baselines
# --------------------------------------------------------------------------
def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    return con


def register_inputs(con, pos: pd.DataFrame, health: pd.DataFrame) -> None:
    p = pos[["ts_utc", "mmsi", "h3_r7"]].copy()
    con.register("pos_df", p)
    con.execute("CREATE OR REPLACE TABLE pos AS SELECT CAST(ts_utc AS TIMESTAMP) ts_utc, "
                "CAST(mmsi AS BIGINT) mmsi, CAST(h3_r7 AS VARCHAR) h3_r7 FROM pos_df")
    h = health.copy()
    h["ts_utc"] = naive_utc(h["ts_utc"]) if len(h) else pd.Series(dtype="datetime64[ns]")
    h["connection_state"] = h["connection_state"].astype(object)
    con.register("health_df", h[["ts_utc", "connection_state"]])
    con.execute("CREATE OR REPLACE TABLE health AS SELECT CAST(ts_utc AS TIMESTAMP) ts_utc, "
                "lower(CAST(connection_state AS VARCHAR)) state FROM health_df WHERE ts_utc IS NOT NULL")


def build_baselines(con, baseline_days: int = BASELINE_DAYS, min_uptime: float = MIN_UPTIME_FRAC,
                    min_hours: int = BASELINE_MIN_HOURS) -> pd.DataFrame:
    """Dense hourly H3 r7 table with prior-7-day median baselines (DuckDB)."""
    has_health = con.execute("SELECT count(*) FROM health").fetchone()[0] > 0
    con.execute("""
        CREATE OR REPLACE TABLE hourly_obs AS
        SELECT h3_r7 AS cell, date_trunc('hour', ts_utc) AS hour_utc,
               count(*) AS pings, count(DISTINCT mmsi) AS unique_mmsi
        FROM pos WHERE h3_r7 IS NOT NULL GROUP BY 1, 2
    """)
    con.execute("""
        CREATE OR REPLACE TABLE hours AS
        SELECT unnest(generate_series(lo, hi, INTERVAL 1 HOUR)) AS hour_utc
        FROM (SELECT date_trunc('hour', min(t)) lo, date_trunc('hour', max(t)) hi
              FROM (SELECT ts_utc t FROM pos UNION ALL SELECT ts_utc FROM health))
        WHERE lo IS NOT NULL
    """)
    up_expr = "least(coalesce(u.up_min, 0) / 60.0, 1.0)" if has_health else "CAST(NULL AS DOUBLE)"
    con.execute(f"""
        CREATE OR REPLACE TABLE hourly AS
        WITH up AS (
            SELECT date_trunc('hour', m) AS hour_utc, count(*) AS up_min
            FROM (SELECT DISTINCT date_trunc('minute', ts_utc) m FROM health WHERE state = 'connected')
            GROUP BY 1
        )
        SELECT c.cell, h.hour_utc, CAST(h.hour_utc AS DATE) AS day_utc,
               coalesce(o.pings, 0) AS pings, coalesce(o.unique_mmsi, 0) AS unique_mmsi,
               {up_expr} AS collector_up_frac
        FROM (SELECT DISTINCT cell FROM hourly_obs) c
        CROSS JOIN hours h
        LEFT JOIN hourly_obs o ON o.cell = c.cell AND o.hour_utc = h.hour_utc
        LEFT JOIN up u ON u.hour_utc = h.hour_utc
    """)
    con.execute(f"""
        CREATE OR REPLACE TABLE daily_baseline AS
        SELECT d.cell, d.day_utc,
               median(s.unique_mmsi) AS baseline_unique_mmsi,
               median(s.pings)       AS baseline_pings,
               count(s.unique_mmsi)  AS baseline_hours
        FROM (SELECT DISTINCT cell, day_utc FROM hourly) d
        LEFT JOIN hourly s
          ON s.cell = d.cell
         AND s.day_utc >= d.day_utc - INTERVAL {int(baseline_days)} DAY
         AND s.day_utc <  d.day_utc
         AND (s.collector_up_frac IS NULL OR s.collector_up_frac >= {float(min_uptime)})
        GROUP BY 1, 2
    """)
    df = con.execute(f"""
        SELECT h.cell AS h3_r7, h.hour_utc, h.day_utc, h.pings, h.unique_mmsi, h.collector_up_frac,
               CASE WHEN b.baseline_hours >= {int(min_hours)} THEN b.baseline_unique_mmsi END
                    AS baseline_unique_mmsi_7d,
               CASE WHEN b.baseline_hours >= {int(min_hours)} THEN b.baseline_pings END
                    AS baseline_pings_7d,
               coalesce(b.baseline_hours, 0) AS baseline_hours
        FROM hourly h LEFT JOIN daily_baseline b USING (cell, day_utc)
        ORDER BY h.cell, h.hour_utc
    """).df()
    return df


def connected_minutes(health: pd.DataFrame) -> np.ndarray:
    if not len(health):
        return np.array([], dtype="datetime64[ns]")
    h = health.copy()
    h["ts_utc"] = naive_utc(h["ts_utc"])
    ok = h["connection_state"].astype(str).str.lower() == "connected"
    m = h.loc[ok & h["ts_utc"].notna(), "ts_utc"].dt.floor("min").drop_duplicates().sort_values()
    return m.to_numpy("datetime64[ns]")


def uptime_frac(minutes: np.ndarray, t0, t1) -> float:
    t0, t1 = pd.Timestamp(t0), pd.Timestamp(t1)
    total = max(int(math.ceil((t1 - t0).total_seconds() / 60.0)), 1)
    lo = np.datetime64(t0.floor("min"), "ns")
    hi = np.datetime64(t1, "ns")
    n = int(np.searchsorted(minutes, hi, side="left") - np.searchsorted(minutes, lo, side="left"))
    return min(n / total, 1.0)


# --------------------------------------------------------------------------
# 3. Gaps
# --------------------------------------------------------------------------
def find_gaps(pos: pd.DataFrame, gap_hours: float = GAP_MIN_HOURS,
              inward_m: float = AOI_INWARD_BUFFER_M) -> tuple[pd.DataFrame, dict]:
    df = pos.sort_values(["mmsi", "ts_utc"])
    nxt = df.groupby("mmsi")["ts_utc"].shift(-1)
    dt_h = (nxt - df["ts_utc"]).dt.total_seconds() / 3600.0
    g = df[dt_h >= gap_hours].copy()
    g["gap_end_utc"] = nxt[g.index]
    g["gap_hours"] = dt_h[g.index].round(3)
    stats = {"gaps_raw": int(len(g))}
    inner = inner_aoi_metric(inward_m=inward_m)
    inside = shapely.contains_xy(inner, g["x"].to_numpy(), g["y"].to_numpy()) if len(g) else np.zeros(0, bool)
    stats["gaps_outside_inner_aoi"] = int((~inside).sum())
    g = g[inside]
    stats["gaps_in_suppressed_anchorage"] = int(g["suppressed"].sum())
    g = g[~g["suppressed"]]
    g = g.rename(columns={"ts_utc": "gap_start_utc", "lat": "last_lat", "lon": "last_lon",
                          "sog_kn": "last_sog_kn"})
    return g.reset_index(drop=True), stats


def neighbour_traffic(hourly_idx: pd.DataFrame, cell: str, t0, t1) -> dict:
    """Observed vs baseline unique MMSIs over cell + ring 1 for the gap's whole hours."""
    cells = sorted(h3.grid_disk(cell, 1))
    h0 = pd.Timestamp(t0).ceil("h")
    h1 = pd.Timestamp(t1).floor("h")
    if h1 <= h0:  # fall back to overlapping hours
        h0, h1 = pd.Timestamp(t0).floor("h"), pd.Timestamp(t1).ceil("h")
    sel = hourly_idx[hourly_idx["h3_r7"].isin(cells) & (hourly_idx["hour_utc"] >= h0)
                     & (hourly_idx["hour_utc"] < h1)]
    n_hours = int((h1 - h0).total_seconds() // 3600)
    obs = float(sel["unique_mmsi"].sum())
    base = sel["baseline_unique_mmsi_7d"]
    base_sum = float(base.sum()) if base.notna().any() else float("nan")
    ratio = obs / base_sum if np.isfinite(base_sum) and base_sum > 0 else float("nan")
    return {"neighbour_cells": len(cells), "gap_whole_hours": n_hours,
            "neighbour_unique_mmsi_obs": obs, "neighbour_unique_mmsi_baseline": base_sum,
            "neighbour_traffic_ratio": round(ratio, 4) if np.isfinite(ratio) else np.nan}


def gate_gaps(gaps: pd.DataFrame, minutes: np.ndarray, hourly: pd.DataFrame,
              min_uptime: float = MIN_UPTIME_FRAC, min_ratio: float = NEIGHBOR_MIN_FRAC) -> pd.DataFrame:
    rows = []
    for r in gaps.itertuples(index=False):
        up = uptime_frac(minutes, r.gap_start_utc, r.gap_end_utc)
        nb = neighbour_traffic(hourly, r.h3_r7, r.gap_start_utc, r.gap_end_utc)
        if up < min_uptime:
            label, reason = LABEL_INSUFFICIENT, "collector_uptime_below_95pct"
        elif not np.isfinite(nb["neighbour_traffic_ratio"]):
            label, reason = LABEL_INSUFFICIENT, "no_neighbour_baseline"
        elif nb["neighbour_traffic_ratio"] < min_ratio:
            label, reason = LABEL_OUTAGE, "neighbour_traffic_below_50pct_baseline"
        else:
            label, reason = LABEL_GAP, "uptime_and_neighbour_traffic_ok"
        rows.append({"collector_uptime_frac": round(up, 4), **nb,
                     "gate1_uptime_ok": up >= min_uptime,
                     "gate2_traffic_ok": bool(np.isfinite(nb["neighbour_traffic_ratio"])
                                              and nb["neighbour_traffic_ratio"] >= min_ratio),
                     "label": label, "label_reason": reason})
    extra = pd.DataFrame(rows, index=gaps.index)
    return pd.concat([gaps, extra], axis=1) if len(gaps) else gaps.assign(
        **{c: pd.Series(dtype=object) for c in ["collector_uptime_frac", "label", "label_reason"]})


# --------------------------------------------------------------------------
# 4. Loitering
# --------------------------------------------------------------------------
def _runs(key_change: pd.Series, ok: pd.Series, dt_break: pd.Series) -> pd.Series:
    """Run id per row (NaN where not ok)."""
    start = ok & (key_change | dt_break | ~ok.shift(1, fill_value=False))
    rid = start.cumsum().where(ok)
    return rid


def find_loitering(pos: pd.DataFrame, max_sog: float = LOITER_MAX_SOG_KN,
                   min_hours: float = LOITER_MIN_HOURS,
                   max_gap_min: float = MAX_PING_GAP_MIN) -> pd.DataFrame:
    df = pos.sort_values(["mmsi", "ts_utc"]).reset_index(drop=True)
    ok = (df["sog_kn"] < max_sog) & ~df["suppressed"]
    key_change = df["mmsi"].ne(df["mmsi"].shift())
    dt = df["ts_utc"].diff().dt.total_seconds() / 60.0
    df["run"] = _runs(key_change, ok, dt > max_gap_min)
    d = df[df["run"].notna()]
    if not len(d):
        return pd.DataFrame()
    agg = d.groupby("run").agg(
        mmsi=("mmsi", "first"), start_utc=("ts_utc", "min"), end_utc=("ts_utc", "max"),
        n_pings=("ts_utc", "size"), mean_sog_kn=("sog_kn", "mean"),
        x=("x", "mean"), y=("y", "mean"), xmin=("x", "min"), xmax=("x", "max"),
        ymin=("y", "min"), ymax=("y", "max"), in_opl_zone=("in_opl_zone", "any"),
        h3_r7=("h3_r7", "first"))
    agg["duration_h"] = ((agg["end_utc"] - agg["start_utc"]).dt.total_seconds() / 3600.0).round(3)
    agg = agg[agg["duration_h"] >= min_hours].copy()
    agg["extent_m"] = np.hypot(agg["xmax"] - agg["xmin"], agg["ymax"] - agg["ymin"]).round(1)
    agg["lon"], agg["lat"] = to_lonlat(agg["x"], agg["y"])
    agg["mean_sog_kn"] = agg["mean_sog_kn"].round(3)
    agg["label"] = LABEL_LOITER
    return agg.drop(columns=["xmin", "xmax", "ymin", "ymax", "x", "y"]).reset_index(drop=True)


# --------------------------------------------------------------------------
# 5. Proximity
# --------------------------------------------------------------------------
def bin_positions(pos: pd.DataFrame, bin_min: float = PROX_BIN_MIN) -> pd.DataFrame:
    df = pos.sort_values(["mmsi", "ts_utc"]).copy()
    sec = df["ts_utc"].to_numpy().astype("datetime64[s]").astype("int64")  # unit-safe
    df["bin"] = (sec // int(bin_min * 60)).astype("int64")
    b = df.groupby(["mmsi", "bin"], sort=False).last().reset_index()
    return b[~b["suppressed"]][["mmsi", "bin", "x", "y", "in_opl_zone"]]


def close_pairs(con, bins: pd.DataFrame, max_dist: float = PROX_MAX_DIST_M) -> pd.DataFrame:
    b = bins.copy()
    b["gx"] = np.floor(b["x"] / max_dist).astype("int64")
    b["gy"] = np.floor(b["y"] / max_dist).astype("int64")
    con.register("bins_df", b)
    r2 = float(max_dist) ** 2
    return con.execute(f"""
        SELECT a.bin, a.mmsi AS mmsi_a, b.mmsi AS mmsi_b,
               sqrt((a.x - b.x) * (a.x - b.x) + (a.y - b.y) * (a.y - b.y)) AS dist_m,
               (a.x + b.x) / 2 AS mx, (a.y + b.y) / 2 AS my,
               (a.in_opl_zone OR b.in_opl_zone) AS in_opl_zone
        FROM bins_df a JOIN bins_df b
          ON a.bin = b.bin AND a.mmsi < b.mmsi
         AND b.gx BETWEEN a.gx - 1 AND a.gx + 1
         AND b.gy BETWEEN a.gy - 1 AND a.gy + 1
        WHERE (a.x - b.x) * (a.x - b.x) + (a.y - b.y) * (a.y - b.y) <= {r2}
        ORDER BY mmsi_a, mmsi_b, a.bin
    """).df()


def find_proximity(con, pos: pd.DataFrame, max_dist: float = PROX_MAX_DIST_M,
                   min_hours: float = PROX_MIN_HOURS, bin_min: float = PROX_BIN_MIN,
                   max_bin_gap_min: float = PROX_MAX_BIN_GAP_MIN) -> pd.DataFrame:
    if not len(pos):
        return pd.DataFrame()
    pairs = close_pairs(con, bin_positions(pos, bin_min), max_dist)
    if not len(pairs):
        return pd.DataFrame()
    key_change = pairs["mmsi_a"].ne(pairs["mmsi_a"].shift()) | pairs["mmsi_b"].ne(pairs["mmsi_b"].shift())
    gap = (pairs["bin"].diff() * bin_min) > max_bin_gap_min
    pairs["run"] = _runs(key_change, pd.Series(True, index=pairs.index), gap)
    agg = pairs.groupby("run").agg(
        mmsi_a=("mmsi_a", "first"), mmsi_b=("mmsi_b", "first"),
        bin0=("bin", "min"), bin1=("bin", "max"), n_bins=("bin", "size"),
        min_dist_m=("dist_m", "min"), median_dist_m=("dist_m", "median"),
        x=("mx", "mean"), y=("my", "mean"), in_opl_zone=("in_opl_zone", "any"))
    agg["duration_h"] = ((agg["bin1"] - agg["bin0"]) * bin_min / 60.0).round(3)
    agg = agg[agg["duration_h"] >= min_hours].copy()
    step = pd.Timedelta(minutes=bin_min)
    agg["start_utc"] = pd.to_datetime(agg["bin0"] * int(bin_min * 60), unit="s")
    agg["end_utc"] = pd.to_datetime(agg["bin1"] * int(bin_min * 60), unit="s") + step
    agg["lon"], agg["lat"] = to_lonlat(agg["x"], agg["y"])
    agg["min_dist_m"] = agg["min_dist_m"].round(1)
    agg["median_dist_m"] = agg["median_dist_m"].round(1)
    agg["label"] = LABEL_PROX
    return agg.drop(columns=["bin0", "bin1", "x", "y"]).reset_index(drop=True)


# --------------------------------------------------------------------------
# Length + draught enrichment
# --------------------------------------------------------------------------
def enrich_single(ev: pd.DataFrame, lengths, dtable, start_col, end_col, extra_caveat=""):
    """Add length class + draught evidence; drop below-min. -> (df, n_dropped)."""
    if not len(ev):
        return ev, 0
    ev = add_length(ev, lengths)
    dropped = int((ev["length_class"] == LEN_BELOW).sum())
    ev = ev[ev["length_class"] != LEN_BELOW].copy()
    dd = [draught_delta(dtable, int(r.mmsi), getattr(r, start_col), getattr(r, end_col))
          for r in ev.itertuples(index=False)]
    ev = pd.concat([ev.reset_index(drop=True), pd.DataFrame(dd)], axis=1) if len(ev) else ev
    ev["caveats_json"] = [caveats(extra_caveat, CAVEAT_UNKNOWN_LEN if lc == LEN_UNKNOWN else "")
                          for lc in ev["length_class"]]
    return ev, dropped


def enrich_pairs(ev: pd.DataFrame, lengths, dtable):
    if not len(ev):
        return ev, 0
    ev = add_length(ev, lengths, "mmsi_a", "a_")
    ev = add_length(ev, lengths, "mmsi_b", "b_")
    below = (ev["a_length_class"] == LEN_BELOW) | (ev["b_length_class"] == LEN_BELOW)
    dropped = int(below.sum())
    ev = ev[~below].copy().reset_index(drop=True)
    unk = (ev["a_length_class"] == LEN_UNKNOWN) | (ev["b_length_class"] == LEN_UNKNOWN)
    ev["pair_length_class"] = np.where(unk, LEN_UNKNOWN, LEN_OK)
    for side in ("a", "b"):
        dd = pd.DataFrame([draught_delta(dtable, int(m), s, e) for m, s, e in
                           zip(ev[f"mmsi_{side}"], ev["start_utc"], ev["end_utc"])])
        if len(dd):
            ev = pd.concat([ev, dd.add_prefix(f"{side}_")], axis=1)
    if len(ev):
        ev["draught_delta_flag"] = ev["a_draught_delta_flag"] | ev["b_draught_delta_flag"]
    ev["caveats_json"] = [caveats(CAVEAT_UNKNOWN_LEN if c == LEN_UNKNOWN else "")
                          for c in ev["pair_length_class"]]
    return ev, dropped


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------
def safe_out_dir(out_dir: Path) -> Path:
    out = Path(out_dir).resolve()
    if out == PHASE1_OUT_DIR.resolve():
        raise AnalyticsError("refusing to write into Phase 1 outputs/ root; use outputs/ais_phase3")
    m = MASK_DIR.resolve()
    if out == m or m in out.parents:
        raise AnalyticsError("refusing to write into masks/")
    return out


def _to_iso_cols(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            df[c] = pd.to_datetime(df[c]).dt.tz_localize("UTC") if df[c].dt.tz is None else df[c]
    return df


def write_parquet(df: pd.DataFrame, path: Path) -> Path:
    if path.name in PROTECTED_NAMES:
        raise AnalyticsError(f"refusing to write protected file {path.name}")
    import pyarrow as pa
    import pyarrow.parquet as pq
    tmp = path.with_name(path.name + ".part")
    pq.write_table(pa.Table.from_pandas(_to_iso_cols(df), preserve_index=False), tmp, compression="zstd")
    os.replace(tmp, path)
    return path


def write_json(obj, path: Path) -> Path:
    if path.name in PROTECTED_NAMES:
        raise AnalyticsError(f"refusing to write protected file {path.name}")
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(json.dumps(obj, indent=1, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


def _jsonable(v):
    if v is None:
        return None
    if isinstance(v, (np.bool_, bool)):
        return bool(v)
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (float, np.floating)):
        return None if not np.isfinite(v) else float(v)
    if isinstance(v, (pd.Timestamp, np.datetime64, datetime)):
        return iso_z(v)
    return v


def events_geojson(gaps, loit, prox) -> dict:
    feats = []
    for kind, df, lon, lat in (("gap", gaps, "last_lon", "last_lat"), ("loitering", loit, "lon", "lat"),
                               ("proximity", prox, "lon", "lat")):
        if df is None or not len(df):
            continue
        for r in df.to_dict("records"):
            props = {k: _jsonable(v) for k, v in r.items() if k not in (lon, lat)}
            props["event_kind"] = kind
            feats.append({"type": "Feature", "properties": props,
                          "geometry": {"type": "Point",
                                       "coordinates": [round(float(r[lon]), 7), round(float(r[lat]), 7)]}})
    return {"type": "FeatureCollection", "name": "drk_vssl_ais_events_phase3", "features": feats}


def check_labels(*dfs) -> None:
    for df in dfs:
        if df is not None and len(df) and "label" in df.columns:
            bad = set(df["label"]) - set(ALLOWED_LABELS)
            if bad:
                raise AnalyticsError(f"non-observable labels: {bad}")


# --------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------
def analyse(pos_raw: pd.DataFrame, static: pd.DataFrame, health: pd.DataFrame,
            anchorages_file: Path | None) -> dict:
    sup_u, opl_u, a_stats = load_anchorages(anchorages_file)
    pos = tag_zones(clean_positions(pos_raw), sup_u, opl_u)
    lengths = static_lengths(static)
    dtable = draught_table(static)
    con = connect()
    register_inputs(con, pos, health)
    hourly = build_baselines(con) if len(pos) else pd.DataFrame(
        columns=["h3_r7", "hour_utc", "day_utc", "pings", "unique_mmsi", "collector_up_frac",
                 "baseline_unique_mmsi_7d", "baseline_pings_7d", "baseline_hours"])
    minutes = connected_minutes(health)

    gaps, g_stats = find_gaps(pos) if len(pos) else (pd.DataFrame(), {"gaps_raw": 0})
    if len(gaps):
        gaps = gate_gaps(gaps, minutes, hourly)
        gaps = add_length(gaps, lengths)
        g_stats["gaps_below_min_length"] = int((gaps["length_class"] == LEN_BELOW).sum())
        gaps = gaps[gaps["length_class"] != LEN_BELOW].reset_index(drop=True)
        gaps["caveats_json"] = [json.dumps([CAVEAT_OBSERVABLE, CAVEAT_GAP]
                                           + ([CAVEAT_UNKNOWN_LEN] if lc == LEN_UNKNOWN else []))
                                for lc in gaps["length_class"]]
        gaps = gaps.drop(columns=[c for c in ("x", "y", "suppressed") if c in gaps.columns])

    loit = find_loitering(pos) if len(pos) else pd.DataFrame()
    loit, loit_drop = enrich_single(loit, lengths, dtable, "start_utc", "end_utc")
    prox = find_proximity(con, pos)
    prox, prox_drop = enrich_pairs(prox, lengths, dtable)
    con.close()
    check_labels(gaps, loit, prox)

    def counts(df, cls_col):
        if df is None or not len(df):
            return {}
        return {f"{lab}|{cls}": int(n) for (lab, cls), n in df.groupby(["label", cls_col]).size().items()}

    summary = {
        "script": "ais_analytics_phase3.py", "phase": "3-2", "generated_utc": _now(),
        "labels_allowed": list(ALLOWED_LABELS),
        "caveat": CAVEAT_OBSERVABLE,
        "params": {"aoi_bbox": list(AOI_BBOX), "aoi_inward_buffer_m": AOI_INWARD_BUFFER_M,
                   "min_hull_length_m": MIN_HULL_LENGTH_M, "h3_res": H3_RES,
                   "gap_min_hours": GAP_MIN_HOURS, "min_uptime_frac": MIN_UPTIME_FRAC,
                   "neighbour_min_frac": NEIGHBOR_MIN_FRAC, "baseline_days": BASELINE_DAYS,
                   "baseline_min_hours": BASELINE_MIN_HOURS,
                   "loiter_max_sog_kn_exclusive": LOITER_MAX_SOG_KN, "loiter_min_hours": LOITER_MIN_HOURS,
                   "max_ping_gap_min": MAX_PING_GAP_MIN, "prox_max_dist_m": PROX_MAX_DIST_M,
                   "prox_min_hours": PROX_MIN_HOURS, "prox_bin_min": PROX_BIN_MIN,
                   "prox_max_bin_gap_min": PROX_MAX_BIN_GAP_MIN, "draught_delta_m": DRAUGHT_DELTA_M,
                   "metric_crs": METRIC_CRS,
                   "anchorages_file": Path(anchorages_file).name if anchorages_file else None},
        "inputs": {"positions_rows_in_aoi": int(len(pos)), "mmsi": int(pos["mmsi"].nunique()) if len(pos) else 0,
                   "static_rows": int(len(static)), "health_rows": int(len(health)),
                   "points_suppressed": int(pos["suppressed"].sum()) if len(pos) else 0,
                   "points_in_opl_zone": int(pos["in_opl_zone"].sum()) if len(pos) else 0, **a_stats},
        "gaps": {**g_stats, "by_label_length": counts(gaps, "length_class")},
        "loitering": {"events": int(len(loit)), "dropped_below_min_length": loit_drop,
                      "by_label_length": counts(loit, "length_class")},
        "proximity": {"events": int(len(prox)), "dropped_below_min_length": prox_drop,
                      "by_label_length": counts(prox, "pair_length_class")},
        "baseline_rows": int(len(hourly)),
    }
    return {"baselines": hourly, "gaps": gaps, "loitering": loit, "proximity": prox, "summary": summary}


def write_outputs(res: dict, out_dir: Path) -> dict[str, Path]:
    out = safe_out_dir(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    paths = {}
    for key in ("baselines", "gaps", "loitering", "proximity"):
        paths[key] = write_parquet(res[key] if res[key] is not None else pd.DataFrame(), out / OUT_FILES[key])
    paths["geojson"] = write_json(events_geojson(res["gaps"], res["loitering"], res["proximity"]),
                                  out / OUT_FILES["geojson"])
    paths["summary"] = write_json(res["summary"], out / OUT_FILES["summary"])
    return paths


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ais-dir", type=Path, default=DEFAULT_AIS_DIR,
                    help="root holding ais_positions/, ais_static/, collector_health/")
    ap.add_argument("--anchorages-file", type=Path, default=DEFAULT_ANCHORAGES)
    ap.add_argument("--no-anchorages", action="store_true", help="run with no anchorage suppression")
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        safe_out_dir(args.out_dir)
        pos, static, health = load_tables(args.ais_dir)
        res = analyse(pos, static, health, None if args.no_anchorages else args.anchorages_file)
        paths = write_outputs(res, args.out_dir)
    except AnalyticsError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 2
    s = res["summary"]
    print(f"wrote {paths['summary'].parent}: gaps {s['gaps'].get('by_label_length', {})}, "
          f"loitering {s['loitering']['events']}, proximity {s['proximity']['events']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
