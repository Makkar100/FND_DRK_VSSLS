#!/usr/bin/env python3
"""
masks_phase2a.py - Phase 2A-2: verified exclusion masks for the SAR detector.

Outputs (in ./masks/):
  osm_coast_ports.geojson     OSM land/coastline, ports, breakwaters, piers, buoys (+50 m)
  gfw_offshore_infra.geojson  GFW fixed infrastructure (oil/wind), points buffered (default 150 m)
  manual_infra_mask.geojson   human-verified only; empty scaffold created if missing

Usage:
  python3 masks_phase2a.py --fetch-osm --dry-run            # print Overpass query only
  python3 masks_phase2a.py --fetch-osm                      # live Overpass (NOT yet)
  python3 masks_phase2a.py --fetch-osm --osm-json saved.json  # build from saved Overpass JSON
  python3 masks_phase2a.py --import-gfw gfw_export.csv [--gfw-buffer-m 150]
  python3 masks_phase2a.py --init-manual-mask

Detector use (Task 2A-3):
  from masks_phase2a import build_exclusion_mask
  mask = build_exclusion_mask(transform, 500, 500)   # True = exclude, False = scan

Verified-Polygons-Only rule: build_exclusion_mask loads ONLY the three files
above. masks/anchorages.geojson is NEVER loaded here: ships at anchor are
exactly what we want to see. This script never writes anchorages.geojson.

All buffering is done in UTM 48N (EPSG:32648), then reprojected to EPSG:4326.
Python 3.10+ compatible.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
import warnings
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import numpy as np
from pyproj import CRS, Transformer
import shapely
from shapely import make_valid
from shapely.geometry import (
    LineString, MultiPolygon, Point, Polygon, box, mapping, shape,
)
from shapely.geometry.base import BaseGeometry
from shapely.ops import linemerge, polygonize, unary_union
from shapely.strtree import STRtree

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_MASK_DIR = SCRIPT_DIR / "masks"

AOI_BBOX = (104.0, 1.2, 105.5, 2.6)  # minLon, minLat, maxLon, maxLat
OSM_PAD_DEG = 0.05                   # ~5.5 km outer pad so border coastlines don't clip
METRIC_CRS = "EPSG:32648"            # UTM 48N
WGS84 = "EPSG:4326"

OSM_BUFFER_M = 50.0
GFW_BUFFER_M = 150.0
BUFFER_QUAD_SEGS = 16
COORD_DECIMALS = 7                   # ~1 cm

OSM_FILE = "osm_coast_ports.geojson"
GFW_FILE = "gfw_offshore_infra.geojson"
MANUAL_FILE = "manual_infra_mask.geojson"
ANCHORAGES_FILE = "anchorages.geojson"
# The ONLY layers the exclusion mask may load. Order does not matter.
EXCLUSION_LAYERS = (OSM_FILE, GFW_FILE, MANUAL_FILE)

OVERPASS_URL = "https://overpass-api.de/api/interpreter"
HTTP_TIMEOUT_SEC = 300

GFW_DEFAULT_LABELS = ("oil", "wind")


class MaskError(RuntimeError):
    pass


class MaskFileError(ValueError):
    """A mask GeoJSON exists but is malformed."""


# --------------------------------------------------------------------------
# Projection helpers
# --------------------------------------------------------------------------
_TO_M = Transformer.from_crs(WGS84, METRIC_CRS, always_xy=True)
_TO_LL = Transformer.from_crs(METRIC_CRS, WGS84, always_xy=True)


def shp_transform(fn, g: BaseGeometry) -> BaseGeometry:
    """Vectorized reprojection (shapely>=2.0). fn is a pyproj Transformer.transform."""
    def _xy(a):
        x, y = fn(a[:, 0], a[:, 1])
        return np.column_stack([x, y])
    return shapely.transform(g, _xy)


def to_metric(g: BaseGeometry) -> BaseGeometry:
    return shp_transform(_TO_M.transform, g)


def to_wgs84(g: BaseGeometry) -> BaseGeometry:
    return shp_transform(_TO_LL.transform, g)


def buffer_metric(g_ll: BaseGeometry, buffer_m: float) -> BaseGeometry:
    """Buffer a lon/lat geometry by an exact distance in UTM 48N; return lon/lat."""
    if buffer_m <= 0:
        return g_ll
    return to_wgs84(to_metric(g_ll).buffer(buffer_m, quad_segs=BUFFER_QUAD_SEGS))


def padded_bbox(bbox=AOI_BBOX, pad=OSM_PAD_DEG) -> tuple[float, float, float, float]:
    return (bbox[0] - pad, bbox[1] - pad, bbox[2] + pad, bbox[3] + pad)


# --------------------------------------------------------------------------
# GeoJSON IO
# --------------------------------------------------------------------------
def _round_coords(obj: Any) -> Any:
    if isinstance(obj, float):
        return round(obj, COORD_DECIMALS)
    if isinstance(obj, (list, tuple)):
        return [_round_coords(x) for x in obj]
    return obj


def feature(geom: BaseGeometry, props: dict) -> dict:
    gj = mapping(geom)
    return {"type": "Feature", "properties": props,
            "geometry": {"type": gj["type"], "coordinates": _round_coords(gj["coordinates"])}}


def feature_collection(features: list[dict], name: str, meta: dict | None = None) -> dict:
    fc = {"type": "FeatureCollection", "name": name, "features": features}
    if meta:
        fc["drk_vssl"] = meta
    return fc


def write_geojson(path: Path, fc: dict) -> Path:
    path = Path(path)
    if path.name == ANCHORAGES_FILE:
        raise MaskError("refusing to write anchorages.geojson")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(json.dumps(fc, indent=1) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------------
# 1. OSM / Overpass
# --------------------------------------------------------------------------
def build_overpass_query(bbox=AOI_BBOX, pad=OSM_PAD_DEG, timeout=180) -> str:
    w, s, e, n = padded_bbox(bbox, pad)
    bb = f"{s:.4f},{w:.4f},{n:.4f},{e:.4f}"  # Overpass order: south,west,north,east
    return (
        f"[out:json][timeout:{timeout}];\n"
        "(\n"
        f'  way["natural"="coastline"]({bb});\n'
        f'  nwr["landuse"="port"]({bb});\n'
        f'  nwr["industrial"="port"]({bb});\n'
        f'  nwr["harbour"="yes"]({bb});\n'
        f'  nwr["seamark:type"="harbour"]({bb});\n'
        f'  nwr["man_made"="breakwater"]({bb});\n'
        f'  nwr["man_made"="pier"]({bb});\n'
        f'  node["seamark:type"~"^buoy_"]({bb});\n'
        ");\n"
        "out geom;\n"
    )


def fetch_overpass(query: str, session=None) -> dict:
    """Live Overpass call. Not used in tests (they pass saved JSON)."""
    import requests
    session = session or requests.Session()
    r = session.post(OVERPASS_URL, data={"data": query},
                     headers={"User-Agent": "drk-vssl-masks/0.1"}, timeout=HTTP_TIMEOUT_SEC)
    if r.status_code != 200:
        raise MaskError(f"Overpass HTTP {r.status_code}: {r.text[:300]}")
    return r.json()


def classify_osm(tags: dict) -> str | None:
    if tags.get("natural") == "coastline":
        return "coastline"
    if tags.get("man_made") == "breakwater":
        return "breakwater"
    if tags.get("man_made") == "pier":
        return "pier"
    if str(tags.get("seamark:type", "")).startswith("buoy_"):
        return "buoy"
    if (tags.get("landuse") == "port" or tags.get("industrial") == "port"
            or tags.get("harbour") == "yes" or tags.get("seamark:type") == "harbour"):
        return "port"
    return None


def _coords(geom_list) -> list[tuple[float, float]]:
    return [(float(p["lon"]), float(p["lat"])) for p in geom_list or [] if p]


def _way_geometry(coords, as_area: bool) -> BaseGeometry | None:
    if len(coords) < 2:
        return None
    closed = len(coords) >= 4 and coords[0] == coords[-1]
    if as_area and closed:
        return make_valid(Polygon(coords))
    return LineString(coords)


def _relation_geometry(el: dict) -> BaseGeometry | None:
    outers, inners = [], []
    for m in el.get("members", []):
        if m.get("type") != "way":
            continue
        c = _coords(m.get("geometry"))
        if len(c) < 2:
            continue
        (inners if m.get("role") == "inner" else outers).append(LineString(c))
    if not outers:
        return None
    outer = unary_union(list(polygonize(linemerge(outers))))
    if inners:
        outer = outer.difference(unary_union(list(polygonize(linemerge(inners)))))
    return None if outer.is_empty else make_valid(outer)


def parse_overpass(data: dict) -> list[dict]:
    """Overpass `out geom` JSON -> [{osm_id, feature_type, geometry(lon/lat)}]."""
    if not isinstance(data, dict) or not isinstance(data.get("elements"), list):
        raise MaskError("Overpass JSON has no 'elements' list")
    out = []
    for el in data["elements"]:
        ftype = classify_osm(el.get("tags") or {})
        if ftype is None:
            continue
        t = el.get("type")
        geom = None
        if t == "node" and "lat" in el and "lon" in el:
            geom = Point(float(el["lon"]), float(el["lat"]))
        elif t == "way":
            geom = _way_geometry(_coords(el.get("geometry")), as_area=ftype != "coastline")
        elif t == "relation":
            geom = _relation_geometry(el)
        if geom is None or geom.is_empty:
            continue
        out.append({"osm_id": f"{t}/{el.get('id')}", "feature_type": ftype, "geometry": geom})
    return out


def build_land_polygons(coast_lines_ll: list[BaseGeometry], bbox_ll) -> BaseGeometry:
    """Close OSM coastlines (land on the LEFT of the way) against the bbox frame.

    Polygonize coastlines + bbox frame into faces, then label each face by
    sampling 1 m left (land) / right (water) of every coastline segment.
    Returns land as a lon/lat (Multi)Polygon, possibly empty.
    """
    if not coast_lines_ll:
        return Polygon()
    frame_m = to_metric(box(*bbox_ll))
    full_m = [to_metric(l) for l in coast_lines_ll]
    full_m = [l for l in full_m if l.intersects(frame_m)]
    if not full_m:
        return Polygon()
    # Node UNclipped lines with the frame so crossings are exact; dangles
    # outside the frame never close a face.
    noded = unary_union(full_m + [frame_m.exterior])
    faces = [f for f in polygonize(noded) if frame_m.buffer(1.0).contains(f)]
    if not faces:
        return Polygon()
    tree = STRtree(faces)
    votes = [0] * len(faces)

    def _segments(g):
        if g.geom_type == "LineString":
            yield g
        elif hasattr(g, "geoms"):
            for sub in g.geoms:
                yield from _segments(sub)

    for line in full_m:  # unclipped ways keep OSM direction; outside points hit no face
        for part in _segments(line):
            c = list(part.coords)
            for (x0, y0), (x1, y1) in zip(c[:-1], c[1:]):
                dx, dy = x1 - x0, y1 - y0
                L = math.hypot(dx, dy)
                if L < 2.0:
                    continue
                mx, my = (x0 + x1) / 2, (y0 + y1) / 2
                nx, ny = -dy / L, dx / L  # left normal
                for sign, px, py in ((1, mx + nx, my + ny), (-1, mx - nx, my - ny)):
                    pt = Point(px, py)
                    for i in tree.query(pt):
                        if faces[i].contains(pt):
                            votes[i] += sign
                            break
    land = [f for f, v in zip(faces, votes) if v > 0]
    return to_wgs84(unary_union(land)) if land else Polygon()


def build_osm_mask(data: dict, buffer_m: float = OSM_BUFFER_M, bbox=AOI_BBOX, pad=OSM_PAD_DEG) -> dict:
    items = parse_overpass(data)
    pbox = padded_bbox(bbox, pad)
    frame = box(*pbox)
    feats = []
    coast = [it["geometry"] for it in items if it["feature_type"] == "coastline"]
    land = build_land_polygons(coast, pbox)
    if not land.is_empty:
        feats.append(feature(buffer_metric(land, buffer_m).intersection(frame),
                             {"source": "osm", "feature_type": "land", "buffer_m": buffer_m, "osm_id": None}))
    for it in items:
        g = buffer_metric(it["geometry"], buffer_m).intersection(frame)
        if g.is_empty:
            continue
        feats.append(feature(g, {"source": "osm", "feature_type": it["feature_type"],
                                 "buffer_m": buffer_m, "osm_id": it["osm_id"]}))
    counts: dict[str, int] = {}
    for f_ in feats:
        counts[f_["properties"]["feature_type"]] = counts.get(f_["properties"]["feature_type"], 0) + 1
    meta = {"generated_utc": _now(), "source": "OpenStreetMap via Overpass (ODbL)",
            "buffer_m": buffer_m, "buffer_crs": METRIC_CRS, "aoi_bbox": list(bbox),
            "query_bbox": list(pbox), "counts": counts}
    return feature_collection(feats, "drk_vssl_osm_coast_ports", meta)


# --------------------------------------------------------------------------
# 2. GFW fixed infrastructure
# --------------------------------------------------------------------------
_LAT_KEYS = ("lat", "latitude", "Latitude", "LAT", "y")
_LON_KEYS = ("lon", "lng", "longitude", "Longitude", "LON", "x")
_LABEL_KEYS = ("label", "structure_type", "type", "Label")
_ID_KEYS = ("structure_id", "id", "detection_id", "Structure ID")


def _first(d: dict, keys) -> Any:
    for k in keys:
        if k in d and d[k] not in (None, ""):
            return d[k]
    return None


def _norm_label(v) -> str:
    s = str(v or "").strip().lower()
    if s in ("oil", "oil_gas", "oil and gas", "oil_and_gas", "platform", "oil platform"):
        return "oil"
    if s in ("wind", "wind_turbine", "wind turbine", "windfarm"):
        return "wind"
    return s or "unknown"


def read_gfw(path: Path) -> list[dict]:
    """Local GFW CSV or GeoJSON -> [{id, label, props, geometry(lon/lat)}]."""
    path = Path(path)
    if not path.exists():
        raise MaskError(f"GFW file not found: {path}")
    rows = []
    suffix = path.suffix.lower()
    if suffix in (".geojson", ".json"):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            feats = data["features"]
        except (json.JSONDecodeError, KeyError, TypeError) as e:
            raise MaskFileError(f"{path.name}: not a GeoJSON FeatureCollection ({e})") from e
        for i, ft in enumerate(feats):
            props = ft.get("properties") or {}
            try:
                geom = shape(ft["geometry"])
            except Exception as e:
                raise MaskFileError(f"{path.name}: bad geometry in feature {i} ({e})") from e
            rows.append({"id": _first(props, _ID_KEYS) or ft.get("id") or i,
                         "label": _norm_label(_first(props, _LABEL_KEYS)), "props": props, "geometry": geom})
    elif suffix == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as fh:
            for i, r in enumerate(csv.DictReader(fh)):
                lat, lon = _first(r, _LAT_KEYS), _first(r, _LON_KEYS)
                try:
                    geom = Point(float(lon), float(lat))
                except (TypeError, ValueError):
                    print(f"[warn] {path.name} row {i + 2}: bad lat/lon, skipped", file=sys.stderr)
                    continue
                rows.append({"id": _first(r, _ID_KEYS) or i, "label": _norm_label(_first(r, _LABEL_KEYS)),
                             "props": r, "geometry": geom})
    else:
        raise MaskError(f"GFW import needs .csv or .geojson, got {path.suffix}")
    return rows


def build_gfw_mask(path: Path, buffer_m: float = GFW_BUFFER_M, labels=GFW_DEFAULT_LABELS,
                   bbox=AOI_BBOX) -> dict:
    aoi = box(*bbox)
    keep_labels = {l.lower() for l in labels} if labels else None
    feats, dropped_label, dropped_aoi = [], 0, 0
    rows = read_gfw(path)
    for r in rows:
        if keep_labels is not None and r["label"] not in keep_labels:
            dropped_label += 1
            continue
        if not r["geometry"].intersects(aoi):
            dropped_aoi += 1
            continue
        g = buffer_metric(r["geometry"], buffer_m)
        props = {"source": "gfw_fixed_infrastructure", "feature_type": r["label"], "buffer_m": buffer_m,
                 "gfw_id": str(r["id"])}
        for k in ("label_confidence", "structure_start_date", "structure_end_date"):
            if r["props"].get(k) not in (None, ""):
                props[k] = r["props"][k]
        feats.append(feature(g, props))
    meta = {"generated_utc": _now(), "source": f"Global Fishing Watch fixed infrastructure ({Path(path).name})",
            "buffer_m": buffer_m, "buffer_crs": METRIC_CRS, "aoi_bbox": list(bbox),
            "labels": sorted(keep_labels) if keep_labels else "all",
            "rows_in": len(rows), "kept": len(feats),
            "dropped_label": dropped_label, "dropped_outside_aoi": dropped_aoi}
    return feature_collection(feats, "drk_vssl_gfw_offshore_infra", meta)


# --------------------------------------------------------------------------
# 3. Manual mask scaffold
# --------------------------------------------------------------------------
def init_manual_mask(mask_dir: Path = DEFAULT_MASK_DIR) -> tuple[Path, bool]:
    """Create an empty manual mask only if missing. Returns (path, created)."""
    path = Path(mask_dir) / MANUAL_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    fc = feature_collection([], "drk_vssl_manual_infra_mask", {
        "generated_utc": _now(),
        "rule": "Human-verified infrastructure ONLY. Never add anchorages. Coordinates [lon, lat] WGS84.",
        "feature_properties": ["source", "feature_type", "buffer_m", "verified_by", "verified_utc", "note"],
    })
    try:
        with path.open("x", encoding="utf-8") as fh:  # 'x' = fail if exists, never overwrite
            fh.write(json.dumps(fc, indent=1) + "\n")
    except FileExistsError:
        return path, False
    return path, True


# --------------------------------------------------------------------------
# 4. Rasterizer for the SAR detector
# --------------------------------------------------------------------------
def load_mask_layer(path: Path) -> list[BaseGeometry]:
    """Load one mask GeoJSON as lon/lat geometries. Missing -> [] + warning.
    Malformed -> MaskFileError."""
    path = Path(path)
    if path.name == ANCHORAGES_FILE:
        raise MaskError("anchorages.geojson must never be part of the exclusion mask")
    if not path.exists():
        warnings.warn(f"mask layer missing, skipped: {path.name}", stacklevel=2)
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as e:
        raise MaskFileError(f"{path.name}: invalid JSON ({e})") from e
    if not isinstance(data, dict) or data.get("type") != "FeatureCollection" \
            or not isinstance(data.get("features"), list):
        raise MaskFileError(f"{path.name}: not a GeoJSON FeatureCollection")
    geoms = []
    for i, ft in enumerate(data["features"]):
        g = (ft or {}).get("geometry")
        if g is None:
            continue
        try:
            geom = shape(g)
        except Exception as e:
            raise MaskFileError(f"{path.name}: bad geometry in feature {i} ({e})") from e
        if geom.is_empty:
            continue
        if not geom.is_valid:
            geom = make_valid(geom)
        geoms.append(geom)
    return geoms


def _as_affine(transform):
    from affine import Affine
    if isinstance(transform, Affine):
        return transform
    t = tuple(transform)
    if len(t) in (6, 9):
        return Affine(*t[:6])
    raise ValueError("transform must be an affine.Affine or 6 coefficients (a, b, c, d, e, f)")


def build_exclusion_mask(transform, width: int, height: int, crs: str = WGS84,
                         mask_dir: str | Path = "masks") -> np.ndarray:
    """Boolean (height, width) mask: True = masked/exclude, False = open water to scan.

    Loads ONLY osm_coast_ports, gfw_offshore_infra and manual_infra_mask.
    anchorages.geojson is never read. A relative mask_dir resolves against
    this script's folder. Uses all_touched=True (conservative near edges).
    """
    from rasterio.features import geometry_mask

    width, height = int(width), int(height)
    if width <= 0 or height <= 0:
        raise ValueError("width/height must be positive")
    aff = _as_affine(transform)
    mdir = Path(mask_dir)
    if not mdir.is_absolute():
        mdir = SCRIPT_DIR / mdir

    geoms: list[BaseGeometry] = []
    for name in EXCLUSION_LAYERS:
        assert name != ANCHORAGES_FILE
        geoms.extend(load_mask_layer(mdir / name))

    out = np.zeros((height, width), dtype=bool)
    if not geoms:
        return out

    target = CRS.from_user_input(crs)
    if target != CRS.from_epsg(4326):
        tr = Transformer.from_crs(WGS84, target, always_xy=True)
        geoms = [shp_transform(tr.transform, g) for g in geoms]

    # Only rasterize what touches the grid.
    xs = [aff.c, aff.c + aff.a * width + aff.b * height, aff.c + aff.a * width, aff.c + aff.b * height]
    ys = [aff.f, aff.f + aff.d * width + aff.e * height, aff.f + aff.d * width, aff.f + aff.e * height]
    grid = box(min(xs), min(ys), max(xs), max(ys))
    geoms = [g for g in geoms if g.intersects(grid)]
    if not geoms:
        return out

    out = geometry_mask([mapping(g) for g in geoms], out_shape=(height, width), transform=aff,
                        invert=True, all_touched=True)
    return out.astype(bool)


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Phase 2A exclusion masks (OSM, GFW, manual).")
    ap.add_argument("--fetch-osm", action="store_true", help="build masks/osm_coast_ports.geojson")
    ap.add_argument("--osm-json", type=Path, help="use saved Overpass JSON instead of a live call")
    ap.add_argument("--dry-run", action="store_true", help="with --fetch-osm: print Overpass query and exit")
    ap.add_argument("--import-gfw", type=Path, metavar="PATH", help="GFW fixed-infrastructure CSV or GeoJSON")
    ap.add_argument("--gfw-buffer-m", type=float, default=GFW_BUFFER_M, help="GFW buffer radius (m)")
    ap.add_argument("--gfw-labels", default=",".join(GFW_DEFAULT_LABELS),
                    help="comma list of labels to keep, or 'all' (default oil,wind)")
    ap.add_argument("--init-manual-mask", action="store_true", help="create empty manual mask if missing")
    ap.add_argument("--mask-dir", type=Path, default=DEFAULT_MASK_DIR)
    return ap


def main(argv: list[str] | None = None, session=None) -> int:
    args = build_parser().parse_args(argv)
    if not (args.fetch_osm or args.import_gfw or args.init_manual_mask):
        build_parser().print_usage(sys.stderr)
        print("pick at least one of --fetch-osm / --import-gfw / --init-manual-mask", file=sys.stderr)
        return 1
    try:
        if args.fetch_osm:
            q = build_overpass_query()
            if args.dry_run:
                print(q)
            else:
                if args.osm_json:
                    data = json.loads(Path(args.osm_json).read_text(encoding="utf-8"))
                else:
                    data = fetch_overpass(q, session)
                    raw = SCRIPT_DIR / "data" / "osm" / "overpass_raw.json"
                    raw.parent.mkdir(parents=True, exist_ok=True)
                    raw.write_text(json.dumps(data), encoding="utf-8")
                fc = build_osm_mask(data)
                p = write_geojson(Path(args.mask_dir) / OSM_FILE, fc)
                print(f"[ok] {p}  {fc['drk_vssl']['counts']}")
        if args.import_gfw:
            labels = None if args.gfw_labels.strip().lower() == "all" else \
                [s.strip() for s in args.gfw_labels.split(",") if s.strip()]
            fc = build_gfw_mask(args.import_gfw, buffer_m=args.gfw_buffer_m, labels=labels)
            p = write_geojson(Path(args.mask_dir) / GFW_FILE, fc)
            m = fc["drk_vssl"]
            print(f"[ok] {p}  kept={m['kept']} of {m['rows_in']} "
                  f"(label drop {m['dropped_label']}, outside AOI {m['dropped_outside_aoi']})")
        if args.init_manual_mask:
            p, created = init_manual_mask(args.mask_dir)
            print(f"[ok] created {p}" if created else f"[keep] exists, not touched: {p}")
        return 0
    except (MaskError, MaskFileError, OSError, json.JSONDecodeError) as e:
        print(f"[error] {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
