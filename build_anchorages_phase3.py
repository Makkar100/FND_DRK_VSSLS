#!/usr/bin/env python3
"""
build_anchorages_phase3.py - Phase 3-1: hybrid anchorage layer (OSM + empirical AIS).

  !! SAFETY BOUNDARY !!
  This layer is ONLY for AIS loitering / proximity exclusions (e.g. "this ship is
  parked in a known anchorage, do not alert"). It is NEVER a SAR mask.
  masks_phase2a.build_exclusion_mask() loads only EXCLUSION_LAYERS and never this
  file. Every feature carries use="ais_loitering_proximity_only" and
  sar_masking_allowed=false so downstream code can assert on it.

Input : Source A - OSM seamark anchorages / harbours:
          --osm-file  saved Overpass JSON (`out geom`) or GeoJSON  (offline, default)
          --fetch-osm live Overpass call (opt-in only; never used by tests)
        Source B - empirical anchorages from AIS:
          --ais-dir   data/ais/parquet  (ais_positions/**/*.parquet, Phase 0 compactor)
        OPL zones - masks/anchorages.geojson (read-only; opl_east_main,
          opl_east_tg_penyusop)
Output: masks/anchorages_phase3.geojson   (default; atomic write)

Pipeline:
  A. OSM: way/relation with seamark:type in {anchorage, anchor_berth, harbour,
     berth}. Closed ways / multipolygon relations -> polygons. Open ways and
     nodes (berth lines, anchor_berth points) -> buffered by --osm-point-buffer-m
     (0 = drop them). Kept only when they intersect the AOI.
  B. AIS: last --window-days (30) of pings inside the AOI. Keep strictly
     nav_status == 1 ("At anchor") AND sog_kn < 0.5. Project to UTM 48N
     (EPSG:32648). Thin to one point per (MMSI, 25 m grid cell) so a ship that
     pings for days does not swamp the clustering. DBSCAN in metres with
     scipy.spatial.cKDTree (eps 500 m, min_samples 5). Clusters with fewer than
     --min-mmsi (3) unique MMSIs are dropped (one parked ship is not an
     anchorage). Each cluster -> convex hull buffered by --hull-buffer-m (300 m)
     -> back to WGS84. Warn (no crash) when < 30 distinct days of AIS are
     present; ais_days_covered goes into the metadata.
  C. Merge: OSM polygons kept as-is (deduped by osm_id). An empirical polygon
     whose area is >= 80 % covered by OSM polygons is a duplicate and dropped;
     partial overlaps are kept and list overlaps_zone_ids. The two Eastern OPL
     zones are copied in from anchorages.geojson.
  D. Eastern OPL rule: any feature overlapping (positive area) opl_east_main or
     opl_east_tg_penyusop gets is_opl_zone = true AND
     suppress_open_water_alerts = false, so OPL dark loitering is never hidden
     as harmless harbour parking. Everything else gets
     suppress_open_water_alerts = true.

Python 3.10+ compatible. Network only with --fetch-osm.
"""

from __future__ import annotations

import argparse
import glob
import hashlib
import json
import math
import os
import sys
import warnings
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import shapely
from pyproj import Transformer
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import connected_components
from scipy.spatial import cKDTree
from shapely.geometry import LineString, MultiPoint, Point, Polygon, box, mapping, shape
from shapely.geometry.base import BaseGeometry
from shapely.ops import linemerge, polygonize, unary_union
from shapely.validation import make_valid

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_MASK_DIR = SCRIPT_DIR / "masks"
DEFAULT_OUT = DEFAULT_MASK_DIR / "anchorages_phase3.geojson"
DEFAULT_AIS_DIR = SCRIPT_DIR / "data" / "ais" / "parquet"
DEFAULT_OPL_FILE = DEFAULT_MASK_DIR / "anchorages.geojson"

WGS84 = "EPSG:4326"
METRIC_CRS = "EPSG:32648"  # UTM 48N, same as Phase 2

# ---- Fixed project constants ----
AOI_BBOX = (104.0, 1.2, 105.5, 2.6)  # minLon, minLat, maxLon, maxLat
OSM_SEAMARK_TYPES = ("anchorage", "anchor_berth", "harbour", "berth")
OPL_ZONE_IDS = ("opl_east_main", "opl_east_tg_penyusop")

# Files this script must NEVER write (hand-drawn v0 masks + SAR exclusion layers).
PROTECTED_FILES = ("anchorages.geojson", "manual_infra_mask.geojson",
                   "osm_coast_ports.geojson", "gfw_offshore_infra.geojson")

# ---- Empirical defaults (CLI-overridable) ----
AT_ANCHOR_NAV_STATUS = 1
MAX_ANCHOR_SOG_KN = 0.5          # strict: sog_kn < 0.5
WINDOW_DAYS = 30
MIN_DAYS_WARN = 30
THIN_GRID_M = 25.0
DBSCAN_EPS_M = 500.0
DBSCAN_MIN_SAMPLES = 5
MIN_UNIQUE_MMSI = 3
HULL_BUFFER_M = 300.0
OSM_POINT_BUFFER_M = 150.0
DUP_COVER_FRAC = 0.80
BUFFER_QUAD_SEGS = 16
COORD_DECIMALS = 7

OVERPASS_URL = "https://overpass-api.de/api/interpreter"
HTTP_TIMEOUT_SEC = 300

USE_TAG = "ais_loitering_proximity_only"
SAFETY_NOTE = ("AIS loitering/proximity exclusion layer ONLY. NEVER use for SAR "
               "masking: SAR exclusion masks come from masks_phase2a.py "
               "(osm_coast_ports, gfw_offshore_infra, manual_infra_mask).")

POS_COLS = ["ts_utc", "mmsi", "lat", "lon", "sog_kn", "nav_status"]


class AnchorageError(RuntimeError):
    pass


# --------------------------------------------------------------------------
# Projection / GeoJSON helpers
# --------------------------------------------------------------------------
_TO_M = Transformer.from_crs(WGS84, METRIC_CRS, always_xy=True)
_TO_LL = Transformer.from_crs(METRIC_CRS, WGS84, always_xy=True)


def _shp_transform(fn, g: BaseGeometry) -> BaseGeometry:
    def _xy(a):
        x, y = fn(a[:, 0], a[:, 1])
        return np.column_stack([x, y])
    return shapely.transform(g, _xy)


def to_metric(g: BaseGeometry) -> BaseGeometry:
    return _shp_transform(_TO_M.transform, g)


def to_wgs84(g: BaseGeometry) -> BaseGeometry:
    return _shp_transform(_TO_LL.transform, g)


def lonlat_to_metric(lon, lat):
    x, y = _TO_M.transform(np.asarray(lon, float), np.asarray(lat, float))
    return np.asarray(x), np.asarray(y)


def buffer_metric(g_ll: BaseGeometry, buffer_m: float) -> BaseGeometry:
    return to_wgs84(to_metric(g_ll).buffer(buffer_m, quad_segs=BUFFER_QUAD_SEGS))


def area_km2(g_ll: BaseGeometry) -> float:
    return float(to_metric(g_ll).area) / 1e6


def _polygonal(g: BaseGeometry | None) -> BaseGeometry | None:
    """Keep only the (Multi)Polygon part of a geometry; None if nothing left."""
    if g is None or g.is_empty:
        return None
    if not g.is_valid:
        g = make_valid(g)
    if g.geom_type in ("Polygon", "MultiPolygon"):
        return g
    if g.geom_type == "GeometryCollection":
        parts = [p for p in g.geoms if p.geom_type in ("Polygon", "MultiPolygon")]
        return unary_union(parts) if parts else None
    return None


def _round_coords(obj: Any) -> Any:
    if isinstance(obj, float):
        return round(obj, COORD_DECIMALS)
    if isinstance(obj, (list, tuple)):
        return [_round_coords(x) for x in obj]
    return obj


def _overlaps(a: BaseGeometry, b: BaseGeometry) -> bool:
    """True only for a positive-area overlap (shared edges do not count)."""
    return a.intersects(b) and a.intersection(b).area > 0


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# --------------------------------------------------------------------------
# A. OSM / Overpass
# --------------------------------------------------------------------------
def overpass_bbox(bbox=AOI_BBOX) -> str:
    """(minLon, minLat, maxLon, maxLat) -> Overpass 'south,west,north,east'."""
    w, s, e, n = map(float, bbox)
    return f"{s:.4f},{w:.4f},{n:.4f},{e:.4f}"


def build_overpass_query(bbox=AOI_BBOX, seamark_types=OSM_SEAMARK_TYPES, timeout=180) -> str:
    bb = overpass_bbox(bbox)
    lines = [f"[out:json][timeout:{timeout}];", "("]
    for t in seamark_types:
        lines.append(f'  way["seamark:type"="{t}"]({bb});')
        lines.append(f'  relation["seamark:type"="{t}"]({bb});')
    lines += [");", "out geom;", ""]
    return "\n".join(lines)


def fetch_overpass(query: str, session=None) -> dict:
    """Live Overpass call. Only with --fetch-osm; tests never call it for real."""
    import requests
    session = session or requests.Session()
    r = session.post(OVERPASS_URL, data={"data": query},
                     headers={"User-Agent": "drk-vssl-anchorages/0.1"}, timeout=HTTP_TIMEOUT_SEC)
    if r.status_code != 200:
        raise AnchorageError(f"Overpass HTTP {r.status_code}: {r.text[:300]}")
    return r.json()


def _coords(geom_list) -> list[tuple[float, float]]:
    return [(float(p["lon"]), float(p["lat"])) for p in geom_list or [] if p]


def _relation_geometry(el: dict) -> BaseGeometry | None:
    outers, inners = [], []
    for m in el.get("members", []):
        if m.get("type") != "way":
            continue
        c = _coords(m.get("geometry"))
        if len(c) >= 2:
            (inners if m.get("role") == "inner" else outers).append(LineString(c))
    if not outers:
        return None
    outer = unary_union(list(polygonize(linemerge(outers))))
    if inners:
        outer = outer.difference(unary_union(list(polygonize(linemerge(inners)))))
    return _polygonal(outer)


def _to_area(geom: BaseGeometry | None, point_buffer_m: float) -> tuple[BaseGeometry | None, str]:
    """Raw OSM geometry -> (polygonal geometry, geometry_origin)."""
    if geom is None or geom.is_empty:
        return None, "empty"
    poly = _polygonal(geom)
    if poly is not None:
        return poly, "polygon"
    if point_buffer_m <= 0:
        return None, "skipped_non_area"
    origin = "buffered_node" if geom.geom_type in ("Point", "MultiPoint") else "buffered_line"
    return _polygonal(buffer_metric(geom, point_buffer_m)), origin


def _seamark_type(tags: dict) -> str | None:
    t = str(tags.get("seamark:type") or "").strip()
    return t if t in OSM_SEAMARK_TYPES else None


def _raw_osm_items(data: dict) -> list[tuple[str, dict, BaseGeometry | None]]:
    """Overpass JSON or GeoJSON -> [(osm_id, tags, raw geometry lon/lat)]."""
    if isinstance(data, dict) and isinstance(data.get("elements"), list):
        out = []
        for el in data["elements"]:
            t, tags = el.get("type"), el.get("tags") or {}
            geom = None
            if t == "node" and "lat" in el and "lon" in el:
                geom = Point(float(el["lon"]), float(el["lat"]))
            elif t == "way":
                c = _coords(el.get("geometry"))
                if len(c) >= 4 and c[0] == c[-1]:
                    geom = Polygon(c)
                elif len(c) >= 2:
                    geom = LineString(c)
            elif t == "relation":
                geom = _relation_geometry(el)
            out.append((f"{t}/{el.get('id')}", tags, geom))
        return out
    if isinstance(data, dict) and data.get("type") == "FeatureCollection":
        out = []
        for i, f in enumerate(data.get("features") or []):
            props = dict(f.get("properties") or {})
            tags = dict(props.get("tags") or {}) if isinstance(props.get("tags"), dict) else {}
            tags = {**props, **tags}
            osm_id = str(props.get("@id") or props.get("osm_id") or f.get("id") or f"feature/{i}")
            try:
                geom = shape(f["geometry"]) if f.get("geometry") else None
            except Exception:
                geom = None
            out.append((osm_id, tags, geom))
        return out
    raise AnchorageError("OSM input is neither Overpass JSON ('elements') nor a GeoJSON FeatureCollection")


def parse_osm_anchorages(data: dict, point_buffer_m: float = OSM_POINT_BUFFER_M,
                         bbox=AOI_BBOX) -> tuple[list[dict], dict]:
    """-> (items [{zone_id, osm_id, seamark_type, name, geometry_origin, geometry}], stats)."""
    aoi = box(*bbox)
    items, seen = [], set()
    stats = {"osm_elements": 0, "osm_kept": 0, "osm_skipped_type": 0, "osm_skipped_geometry": 0,
             "osm_outside_aoi": 0, "osm_duplicates": 0}
    for osm_id, tags, raw in _raw_osm_items(data):
        stats["osm_elements"] += 1
        st = _seamark_type(tags)
        if st is None:
            stats["osm_skipped_type"] += 1
            continue
        if osm_id in seen:
            stats["osm_duplicates"] += 1
            continue
        geom, origin = _to_area(raw, point_buffer_m)
        if geom is None:
            stats["osm_skipped_geometry"] += 1
            continue
        if not _overlaps(geom, aoi):
            stats["osm_outside_aoi"] += 1
            continue
        seen.add(osm_id)
        name = tags.get("seamark:name") or tags.get("name") or tags.get("seamark:anchorage:category")
        items.append({"zone_id": "osm_" + osm_id.replace("/", "_"), "osm_id": osm_id,
                      "seamark_type": st, "name": name, "geometry_origin": origin,
                      "geometry": geom})
    items.sort(key=lambda d: d["zone_id"])
    stats["osm_kept"] = len(items)
    return items, stats


def load_osm_file(path: Path) -> dict:
    path = Path(path)
    if not path.is_file():
        raise AnchorageError(f"--osm-file not found: {path}")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as e:
        raise AnchorageError(f"--osm-file is not valid JSON: {path}: {e}") from e


# --------------------------------------------------------------------------
# B. Empirical AIS anchorages
# --------------------------------------------------------------------------
def find_parquets(spec, sub: str | None = "ais_positions") -> list[Path]:
    """spec = dir (searched recursively, under sub/ when present), file, or glob."""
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


def read_positions(files: list[Path]) -> pd.DataFrame:
    import pyarrow.parquet as pq
    frames = []
    for f in files:
        try:
            schema_names = pq.read_schema(f).names
            cols = [c for c in POS_COLS if c in schema_names]
            df = pq.read_table(f, columns=cols).to_pandas()
        except Exception as e:  # corrupt file: warn, keep going
            warnings.warn(f"skipped unreadable parquet {f}: {e}", stacklevel=2)
            continue
        for c in POS_COLS:
            if c not in df.columns:
                df[c] = np.nan
        frames.append(df[POS_COLS])
    if not frames:
        return pd.DataFrame(columns=POS_COLS)
    frames = [f for f in frames if len(f)] or frames[:1]
    return pd.concat(frames, ignore_index=True)


def _utc(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, errors="coerce", utc=True)


def window_positions(df: pd.DataFrame, window_days: float = WINDOW_DAYS,
                     bbox=AOI_BBOX) -> tuple[pd.DataFrame, dict]:
    """AOI + last-N-days window. Returns (df, coverage stats)."""
    df = df.copy()
    df["ts_utc"] = _utc(df["ts_utc"])
    lat = pd.to_numeric(df["lat"], errors="coerce")
    lon = pd.to_numeric(df["lon"], errors="coerce")
    w, s, e, n = bbox
    df = df[df["ts_utc"].notna() & lat.between(s, n) & lon.between(w, e)]
    cov = {"ais_rows_in_aoi": int(len(df)), "ais_days_covered": 0,
           "ais_first_ts_utc": None, "ais_last_ts_utc": None, "ais_span_days": 0.0}
    if not len(df):
        return df, cov
    t1 = df["ts_utc"].max()
    if window_days and window_days > 0:
        df = df[df["ts_utc"] > t1 - pd.Timedelta(days=float(window_days))]
    t0 = df["ts_utc"].min()
    cov.update({
        "ais_rows_in_aoi": int(len(df)),
        "ais_days_covered": int(df["ts_utc"].dt.strftime("%Y-%m-%d").nunique()),
        "ais_first_ts_utc": t0.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ais_last_ts_utc": t1.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ais_span_days": round((t1 - t0).total_seconds() / 86400.0, 3),
    })
    return df, cov


def filter_at_anchor(df: pd.DataFrame, max_sog_kn: float = MAX_ANCHOR_SOG_KN) -> pd.DataFrame:
    """Strictly nav_status == 1 AND sog_kn < max_sog_kn (NaN in either -> dropped)."""
    nav = pd.to_numeric(df["nav_status"], errors="coerce")
    sog = pd.to_numeric(df["sog_kn"], errors="coerce")
    mmsi = pd.to_numeric(df["mmsi"], errors="coerce")
    keep = (nav == AT_ANCHOR_NAV_STATUS) & (sog < max_sog_kn) & (sog >= 0) & mmsi.notna()
    out = df[keep].copy()
    out["mmsi"] = mmsi[keep].astype("int64")
    return out


def thin_points(df: pd.DataFrame, grid_m: float = THIN_GRID_M) -> pd.DataFrame:
    """Add x/y (UTM 48N); keep one point per (MMSI, grid cell) with a ping count."""
    x, y = lonlat_to_metric(df["lon"].to_numpy(float), df["lat"].to_numpy(float))
    d = pd.DataFrame({"mmsi": df["mmsi"].to_numpy(), "x": x, "y": y,
                      "ts_utc": df["ts_utc"].reset_index(drop=True)})
    if not len(d):
        return d.assign(n_pings=pd.Series(dtype="int64"))
    if grid_m and grid_m > 0:
        d["gx"] = np.floor(d["x"] / grid_m).astype("int64")
        d["gy"] = np.floor(d["y"] / grid_m).astype("int64")
        d = (d.groupby(["mmsi", "gx", "gy"], sort=True)
               .agg(x=("x", "mean"), y=("y", "mean"), n_pings=("x", "size"),
                    first_ts=("ts_utc", "min"), last_ts=("ts_utc", "max"))
               .reset_index().drop(columns=["gx", "gy"]))
    else:
        d = d.assign(n_pings=1, first_ts=d["ts_utc"], last_ts=d["ts_utc"]).drop(columns="ts_utc")
    return d


def dbscan(xy: np.ndarray, eps: float, min_samples: int) -> np.ndarray:
    """DBSCAN via cKDTree. Labels 0..k-1, noise = -1. Deterministic.

    Core point: >= min_samples points (itself included) within eps.
    Clusters = connected components of the core-core eps graph.
    Border points join the cluster of their nearest core point within eps.
    """
    xy = np.asarray(xy, float).reshape(-1, 2)
    n = len(xy)
    labels = np.full(n, -1, dtype=np.int64)
    if n == 0:
        return labels
    tree = cKDTree(xy)
    counts = np.asarray(tree.query_ball_point(xy, r=eps, return_length=True))
    core = np.flatnonzero(counts >= min_samples)
    if not len(core):
        return labels
    ctree = cKDTree(xy[core])
    pairs = ctree.query_pairs(r=eps, output_type="ndarray")
    m = len(core)
    g = coo_matrix((np.ones(len(pairs)), (pairs[:, 0], pairs[:, 1])), shape=(m, m)) if len(pairs) \
        else coo_matrix((m, m))
    _, comp = connected_components(g, directed=False)
    # renumber components by smallest member index -> stable labels
    order = {c: i for i, c in enumerate(dict.fromkeys(comp.tolist()))}
    labels[core] = [order[c] for c in comp]
    border = np.setdiff1d(np.arange(n), core)
    if len(border):
        dist, idx = ctree.query(xy[border], k=1, distance_upper_bound=eps)
        ok = np.isfinite(dist)
        labels[border[ok]] = labels[core[idx[ok]]]
    return labels


def cluster_anchorages(points: pd.DataFrame, eps_m: float = DBSCAN_EPS_M,
                       min_samples: int = DBSCAN_MIN_SAMPLES, min_mmsi: int = MIN_UNIQUE_MMSI,
                       hull_buffer_m: float = HULL_BUFFER_M) -> tuple[list[dict], dict]:
    """Thinned points (x, y, mmsi, n_pings) -> empirical anchorage items (WGS84)."""
    stats = {"dbscan_points": int(len(points)), "dbscan_clusters": 0,
             "clusters_rejected_min_mmsi": 0, "empirical_kept": 0}
    if not len(points):
        return [], stats
    labels = dbscan(points[["x", "y"]].to_numpy(float), eps_m, min_samples)
    pts = points.assign(label=labels)
    pts = pts[pts["label"] >= 0]
    stats["dbscan_clusters"] = int(pts["label"].nunique())
    raw = []
    for _, grp in pts.groupby("label", sort=True):
        n_mmsi = int(grp["mmsi"].nunique())
        if n_mmsi < min_mmsi:
            stats["clusters_rejected_min_mmsi"] += 1
            continue
        hull = MultiPoint(grp[["x", "y"]].to_numpy(float)).convex_hull
        poly_m = hull.buffer(max(hull_buffer_m, 1.0), quad_segs=BUFFER_QUAD_SEGS)
        geom = _polygonal(to_wgs84(poly_m))
        if geom is None:
            continue
        c = geom.centroid
        raw.append({"geometry": geom, "unique_mmsi": n_mmsi, "n_points": int(len(grp)),
                    "n_pings": int(grp["n_pings"].sum()),
                    "first_ts_utc": pd.Timestamp(grp["first_ts"].min()).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "last_ts_utc": pd.Timestamp(grp["last_ts"].max()).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "_key": (round(c.y, 5), round(c.x, 5))})
    raw.sort(key=lambda d: d["_key"])  # stable ids: south -> north, then west -> east
    for i, d in enumerate(raw, 1):
        d.pop("_key")
        d["zone_id"] = f"emp_dbscan_{i:03d}"
    stats["empirical_kept"] = len(raw)
    return raw, stats


def build_empirical(ais_dir, window_days: float = WINDOW_DAYS, max_sog_kn: float = MAX_ANCHOR_SOG_KN,
                    eps_m: float = DBSCAN_EPS_M, min_samples: int = DBSCAN_MIN_SAMPLES,
                    min_mmsi: int = MIN_UNIQUE_MMSI, hull_buffer_m: float = HULL_BUFFER_M,
                    thin_grid_m: float = THIN_GRID_M, bbox=AOI_BBOX) -> tuple[list[dict], dict]:
    files = find_parquets(ais_dir)
    stats: dict = {"ais_files": len(files)}
    if not files:
        warnings.warn(f"no ais_positions parquet under {ais_dir}; empirical source empty", stacklevel=2)
        stats.update({"ais_days_covered": 0, "ais_rows_in_aoi": 0, "ais_rows_at_anchor": 0})
        return [], stats
    df, cov = window_positions(read_positions(files), window_days, bbox)
    stats.update(cov)
    if cov["ais_days_covered"] < MIN_DAYS_WARN:
        warnings.warn(f"AIS covers only {cov['ais_days_covered']} day(s) (< {MIN_DAYS_WARN}); "
                      "empirical anchorages are provisional", stacklevel=2)
    anchored = filter_at_anchor(df, max_sog_kn)
    stats["ais_rows_at_anchor"] = int(len(anchored))
    stats["ais_mmsi_at_anchor"] = int(anchored["mmsi"].nunique()) if len(anchored) else 0
    items, cstats = cluster_anchorages(thin_points(anchored, thin_grid_m), eps_m, min_samples,
                                       min_mmsi, hull_buffer_m)
    stats.update(cstats)
    return items, stats


# --------------------------------------------------------------------------
# OPL zones + merge
# --------------------------------------------------------------------------
def load_opl_zones(path: Path = DEFAULT_OPL_FILE, zone_ids=OPL_ZONE_IDS) -> dict[str, BaseGeometry]:
    """Read-only: OPL polygons from anchorages.geojson. Missing zones = hard error,
    because without them OPL loitering could be silently suppressed."""
    path = Path(path)
    if not path.is_file():
        raise AnchorageError(f"OPL zone file not found: {path}")
    fc = json.loads(path.read_text(encoding="utf-8"))
    zones = {}
    for f in fc.get("features") or []:
        zid = (f.get("properties") or {}).get("zone_id")
        if zid in zone_ids and f.get("geometry"):
            g = _polygonal(shape(f["geometry"]))
            if g is not None:
                zones[zid] = g
    missing = [z for z in zone_ids if z not in zones]
    if missing:
        raise AnchorageError(f"OPL zones missing from {path}: {missing}")
    return zones


def apply_opl_rule(props: dict, geom: BaseGeometry, opl_zones: dict[str, BaseGeometry]) -> dict:
    hits = sorted(z for z, g in opl_zones.items() if _overlaps(geom, g))
    props["is_opl_zone"] = bool(hits)
    props["opl_zone_ids"] = hits
    props["suppress_open_water_alerts"] = not hits
    return props


def _base_props(zone_id: str, source: str, zone_type: str) -> dict:
    return {"zone_id": zone_id, "source": source, "zone_type": zone_type,
            "use": USE_TAG, "sar_masking_allowed": False}


def merge_layers(osm_items: list[dict], emp_items: list[dict], opl_zones: dict[str, BaseGeometry],
                 dup_cover_frac: float = DUP_COVER_FRAC) -> tuple[list[dict], dict]:
    """-> (GeoJSON features, stats). Deterministic order: OPL, OSM, empirical."""
    feats: list[tuple[dict, BaseGeometry]] = []
    for zid in sorted(opl_zones):
        p = _base_props(zid, "anchorages.geojson (v0, read-only)", "opl_waiting")
        feats.append((p, opl_zones[zid]))
    osm_geoms = []
    for it in osm_items:
        p = _base_props(it["zone_id"], "osm_seamark", it["seamark_type"])
        p.update({"osm_id": it["osm_id"], "name": it["name"], "geometry_origin": it["geometry_origin"]})
        feats.append((p, it["geometry"]))
        osm_geoms.append((it["zone_id"], it["geometry"]))
    osm_union = unary_union([g for _, g in osm_geoms]) if osm_geoms else None
    dropped = 0
    for it in emp_items:
        g = it["geometry"]
        if osm_union is not None and g.area > 0 and g.intersection(osm_union).area / g.area >= dup_cover_frac:
            dropped += 1
            continue
        p = _base_props(it["zone_id"], "ais_dbscan", "anchorage")
        p.update({k: it[k] for k in ("unique_mmsi", "n_points", "n_pings", "first_ts_utc", "last_ts_utc")})
        p["overlaps_zone_ids"] = sorted(z for z, og in osm_geoms if _overlaps(g, og))
        feats.append((p, g))
    out = []
    for p, g in feats:
        apply_opl_rule(p, g, opl_zones)
        p["area_km2"] = round(area_km2(g), 4)
        gj = mapping(g)
        out.append({"type": "Feature", "properties": p,
                    "geometry": {"type": gj["type"], "coordinates": _round_coords(gj["coordinates"])}})
    stats = {"features_total": len(out), "empirical_dropped_dup_osm": dropped,
             "features_opl": sum(f["properties"]["is_opl_zone"] for f in out),
             "features_suppressing": sum(f["properties"]["suppress_open_water_alerts"] for f in out)}
    return out, stats


def feature_collection(features: list[dict], meta: dict) -> dict:
    return {"type": "FeatureCollection", "name": "drk_vssl_anchorages_phase3",
            "description": SAFETY_NOTE, "drk_vssl": meta, "features": features}


def _is_protected(path: Path) -> bool:
    return Path(path).name in PROTECTED_FILES


def write_geojson(path: Path, fc: dict) -> Path:
    path = Path(path)
    if _is_protected(path):
        raise AnchorageError(f"refusing to write protected mask file: {path.name}")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(json.dumps(fc, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


# --------------------------------------------------------------------------
# Orchestration / CLI
# --------------------------------------------------------------------------
def build(osm_data: dict | None, ais_dir, opl_file: Path = DEFAULT_OPL_FILE, *,
          osm_point_buffer_m: float = OSM_POINT_BUFFER_M, window_days: float = WINDOW_DAYS,
          max_sog_kn: float = MAX_ANCHOR_SOG_KN, eps_m: float = DBSCAN_EPS_M,
          min_samples: int = DBSCAN_MIN_SAMPLES, min_mmsi: int = MIN_UNIQUE_MMSI,
          hull_buffer_m: float = HULL_BUFFER_M, thin_grid_m: float = THIN_GRID_M,
          osm_source: str | None = None) -> dict:
    opl_zones = load_opl_zones(opl_file)
    osm_items, osm_stats = ([], {"osm_kept": 0}) if osm_data is None else \
        parse_osm_anchorages(osm_data, osm_point_buffer_m)
    if ais_dir is None:
        emp_items, emp_stats = [], {"ais_days_covered": 0, "ais_files": 0}
    else:
        emp_items, emp_stats = build_empirical(ais_dir, window_days, max_sog_kn, eps_m, min_samples,
                                               min_mmsi, hull_buffer_m, thin_grid_m)
    feats, mstats = merge_layers(osm_items, emp_items, opl_zones)
    meta = {
        "script": "build_anchorages_phase3.py", "phase": "3-1", "generated_utc": _now(),
        "purpose": SAFETY_NOTE, "use": USE_TAG, "sar_masking_allowed": False,
        "crs": WGS84, "metric_crs": METRIC_CRS, "aoi_bbox": list(AOI_BBOX),
        "opl_rule": "features overlapping opl_east_main / opl_east_tg_penyusop: "
                    "is_opl_zone=true, suppress_open_water_alerts=false",
        "opl_source_file": Path(opl_file).name,
        "osm_source": osm_source, "osm_seamark_types": list(OSM_SEAMARK_TYPES),
        "params": {"window_days": window_days, "nav_status": AT_ANCHOR_NAV_STATUS,
                   "max_sog_kn_exclusive": max_sog_kn, "thin_grid_m": thin_grid_m,
                   "dbscan_eps_m": eps_m, "dbscan_min_samples": min_samples,
                   "min_unique_mmsi": min_mmsi, "hull_buffer_m": hull_buffer_m,
                   "osm_point_buffer_m": osm_point_buffer_m, "dup_cover_frac": DUP_COVER_FRAC},
        "ais_days_covered": int(emp_stats.get("ais_days_covered", 0)),
        "ais_days_ok": int(emp_stats.get("ais_days_covered", 0)) >= MIN_DAYS_WARN,
        "stats": {**osm_stats, **emp_stats, **mstats},
    }
    return feature_collection(feats, meta)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group()
    src.add_argument("--osm-file", type=Path, help="saved Overpass JSON or GeoJSON (offline)")
    src.add_argument("--fetch-osm", action="store_true", help="LIVE Overpass call (opt-in)")
    ap.add_argument("--save-osm-raw", type=Path, help="with --fetch-osm: save raw JSON here")
    ap.add_argument("--print-query", action="store_true", help="print the Overpass query and exit")
    ap.add_argument("--ais-dir", type=Path, default=DEFAULT_AIS_DIR,
                    help="ais parquet root, ais_positions dir, file or glob")
    ap.add_argument("--no-ais", action="store_true", help="skip the empirical AIS source")
    ap.add_argument("--opl-file", type=Path, default=DEFAULT_OPL_FILE,
                    help="read-only source of the Eastern OPL zones")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    ap.add_argument("--window-days", type=float, default=WINDOW_DAYS)
    ap.add_argument("--max-sog-kn", type=float, default=MAX_ANCHOR_SOG_KN)
    ap.add_argument("--eps-m", type=float, default=DBSCAN_EPS_M)
    ap.add_argument("--min-samples", type=int, default=DBSCAN_MIN_SAMPLES)
    ap.add_argument("--min-mmsi", type=int, default=MIN_UNIQUE_MMSI)
    ap.add_argument("--hull-buffer-m", type=float, default=HULL_BUFFER_M)
    ap.add_argument("--thin-grid-m", type=float, default=THIN_GRID_M)
    ap.add_argument("--osm-point-buffer-m", type=float, default=OSM_POINT_BUFFER_M)
    return ap


def main(argv: list[str] | None = None, session=None) -> int:
    args = build_parser().parse_args(argv)
    query = build_overpass_query()
    if args.print_query:
        print(query, end="")
        return 0
    try:
        if _is_protected(args.out):
            raise AnchorageError(f"refusing to write protected mask file: {args.out.name}")
        osm_data, osm_source = None, None
        if args.osm_file:
            osm_data = load_osm_file(args.osm_file)
            osm_source = f"file:{args.osm_file.name} sha256={_sha256(args.osm_file)}"
        elif args.fetch_osm:
            osm_data = fetch_overpass(query, session)
            osm_source = f"overpass:{OVERPASS_URL} at {_now()}"
            if args.save_osm_raw:
                write_geojson(args.save_osm_raw, osm_data)
        else:
            warnings.warn("no OSM source (use --osm-file or --fetch-osm); OSM layer empty", stacklevel=2)
        fc = build(osm_data, None if args.no_ais else args.ais_dir, args.opl_file,
                   osm_point_buffer_m=args.osm_point_buffer_m, window_days=args.window_days,
                   max_sog_kn=args.max_sog_kn, eps_m=args.eps_m, min_samples=args.min_samples,
                   min_mmsi=args.min_mmsi, hull_buffer_m=args.hull_buffer_m,
                   thin_grid_m=args.thin_grid_m, osm_source=osm_source)
        out = write_geojson(args.out, fc)
    except AnchorageError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 2
    s = fc["drk_vssl"]["stats"]
    print(f"wrote {out}: {s['features_total']} features "
          f"(osm {s.get('osm_kept', 0)}, empirical {s.get('empirical_kept', 0)}, "
          f"opl {s['features_opl']}); ais_days_covered={fc['drk_vssl']['ais_days_covered']}")
    print("NOTE: AIS loitering/proximity exclusions only. Never a SAR mask.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
