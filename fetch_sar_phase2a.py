#!/usr/bin/env python3
"""
fetch_sar_phase2a.py - Phase 2A-1: Sentinel-1 GRD search + 5 km SAR crops.

Copernicus Data Space Ecosystem (CDSE) / Sentinel Hub APIs:
  * OAuth2 client_credentials token   (SH_CLIENT_ID / SH_CLIENT_SECRET in .env)
  * STAC Catalog search, "sentinel-1-grd", over the Eastern OPL AOI
  * Process API crop: 5 km x 5 km, 2-band VH+VV, UINT16 GeoTIFF, SIGMA0_ELLIPSOID

Usage:
  python3 fetch_sar_phase2a.py --list-passes [--start YYYY-MM-DD] [--end YYYY-MM-DD]
  python3 fetch_sar_phase2a.py --crop-center 1.85 104.75 --date 2026-11-27 [--orbit ASC|DESC]

Output (one pair per matching pass):
  data/sar/YYYY-MM-DD/s1_grd_<YYYYMMDDTHHMMSSZ>_<ASC|DESC>_lat<lat>_lon<lon>_5km_vh_vv.tif
  data/sar/YYYY-MM-DD/s1_grd_<YYYYMMDDTHHMMSSZ>_<ASC|DESC>_lat<lat>_lon<lon>_5km_vh_vv.meta.json

Pixel encoding (UINT16): sigma0 is stored in dB, linearly mapped:
  DN = round((sigma0_dB - DB_MIN) / (DB_MAX - DB_MIN) * 65535), DB_MIN=-50, DB_MAX=+20
  DN 0 = no data (sigma0 <= 0 or outside swath).
  Decode: sigma0_dB = DB_MIN + DN / 65535 * (DB_MAX - DB_MIN)
The decode formula is also written into every .meta.json.

Python 3.10+ compatible (Mac runs 3.10).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import requests
from dotenv import load_dotenv

# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------
SCRIPT_DIR = Path(__file__).resolve().parent

TOKEN_URL = (
    "https://identity.dataspace.copernicus.eu/auth/realms/CDSE/"
    "protocol/openid-connect/token"
)
SH_BASE_URL = "https://sh.dataspace.copernicus.eu"
CATALOG_SEARCH_PATH = "/api/v1/catalog/1.0.0/search"
PROCESS_PATH = "/api/v1/process"

COLLECTION = "sentinel-1-grd"
# AOI: [[1.2, 104.0], [2.6, 105.5]] -> STAC bbox [minLon, minLat, maxLon, maxLat]
AOI_BBOX = (104.0, 1.2, 105.5, 2.6)

CROP_SIZE_M = 5000.0
PIXEL_RES_M = 10.0  # IW GRD High-res nominal pixel spacing
CROP_PX = int(round(CROP_SIZE_M / PIXEL_RES_M))  # 500

EARTH_RADIUS_M = 6371008.8  # IUGG mean radius
BACK_COEFF = "SIGMA0_ELLIPSOID"
DB_MIN = -50.0
DB_MAX = 20.0

# Same-pass time window around the catalog acquisition time. Adjacent IW
# slices of one pass are ~25 s apart; separate passes are hours apart.
PASS_WINDOW_SEC = 60

HTTP_TIMEOUT_SEC = 60
CRS_4326 = "http://www.opengis.net/def/crs/EPSG/0/4326"

EVALSCRIPT = f"""//VERSION=3
function setup() {{
  return {{
    input: [{{ bands: ["VH", "VV", "dataMask"] }}],
    output: {{ bands: 2, sampleType: "UINT16" }}
  }};
}}
var DB_MIN = {DB_MIN};
var DB_MAX = {DB_MAX};
function enc(x) {{
  if (!(x > 0)) return 0;
  var db = 10 * Math.log(x) / Math.LN10;
  var dn = Math.round((db - DB_MIN) / (DB_MAX - DB_MIN) * 65535);
  return Math.max(1, Math.min(65535, dn));
}}
function evaluatePixel(s) {{
  if (s.dataMask === 0) return [0, 0];
  return [enc(s.VH), enc(s.VV)];
}}
"""


class SarFetchError(RuntimeError):
    pass


# --------------------------------------------------------------------------
# Geometry helpers
# --------------------------------------------------------------------------
def bbox_around(lat: float, lon: float, size_m: float = CROP_SIZE_M) -> tuple[float, float, float, float]:
    """Square bbox (minLon, minLat, maxLon, maxLat) of size_m x size_m centered on lat/lon."""
    if not -90 < lat < 90:
        raise ValueError(f"lat out of range: {lat}")
    if not -180 <= lon <= 180:
        raise ValueError(f"lon out of range: {lon}")
    half = size_m / 2.0
    dlat = math.degrees(half / EARTH_RADIUS_M)
    dlon = math.degrees(half / (EARTH_RADIUS_M * math.cos(math.radians(lat))))
    return (lon - dlon, lat - dlat, lon + dlon, lat + dlat)


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def in_bbox(lat: float, lon: float, bbox: Iterable[float]) -> bool:
    min_lon, min_lat, max_lon, max_lat = bbox
    return min_lon <= lon <= max_lon and min_lat <= lat <= max_lat


def _point_in_ring(lon: float, lat: float, ring: list) -> bool:
    inside = False
    n = len(ring)
    j = n - 1
    for i in range(n):
        xi, yi = ring[i][0], ring[i][1]
        xj, yj = ring[j][0], ring[j][1]
        if (yi > lat) != (yj > lat):
            x_cross = xi + (lat - yi) * (xj - xi) / (yj - yi)
            if lon < x_cross:
                inside = not inside
        j = i
    return inside


def point_in_geometry(lat: float, lon: float, geom: dict | None) -> bool:
    """GeoJSON Polygon / MultiPolygon containment (holes respected)."""
    if not geom:
        return False
    gtype = geom.get("type")
    coords = geom.get("coordinates") or []
    polys = [coords] if gtype == "Polygon" else coords if gtype == "MultiPolygon" else []
    for poly in polys:
        if not poly:
            continue
        if _point_in_ring(lon, lat, poly[0]) and not any(
            _point_in_ring(lon, lat, hole) for hole in poly[1:]
        ):
            return True
    return False


# --------------------------------------------------------------------------
# Time / naming helpers
# --------------------------------------------------------------------------
def parse_utc(ts: str) -> datetime:
    """Parse an ISO-8601 timestamp (Z or offset) into aware UTC (3.10-safe)."""
    s = ts.strip()
    if s.endswith("Z") or s.endswith("z"):
        s = s[:-1] + "+00:00"
    # 3.10 fromisoformat can't take >6 fractional digits
    m = re.match(r"^(.*T\d{2}:\d{2}:\d{2})(\.\d+)?(.*)$", s)
    if m and m.group(2) and len(m.group(2)) > 7:
        s = m.group(1) + m.group(2)[:7] + m.group(3)
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def compact_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def orbit_code(orbit_state: str | None) -> str:
    s = (orbit_state or "").strip().lower()
    if s.startswith("asc"):
        return "ASC"
    if s.startswith("desc"):
        return "DESC"
    raise SarFetchError(f"unknown orbit state: {orbit_state!r}")


_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")


def safe_name(s: str) -> str:
    return _UNSAFE.sub("", s)


def crop_basename(acq: datetime, orbit: str, lat: float, lon: float) -> str:
    stem = f"s1_grd_{compact_ts(acq)}_{orbit_code(orbit)}_lat{lat:.4f}_lon{lon:.4f}_5km_vh_vv"
    return safe_name(stem)


def crop_paths(data_dir: Path, acq: datetime, orbit: str, lat: float, lon: float) -> tuple[Path, Path]:
    day_dir = Path(data_dir) / acq.astimezone(timezone.utc).strftime("%Y-%m-%d")
    base = crop_basename(acq, orbit, lat, lon)
    return day_dir / f"{base}.tif", day_dir / f"{base}.meta.json"


# --------------------------------------------------------------------------
# Config / auth
# --------------------------------------------------------------------------
@dataclass
class Config:
    client_id: str
    client_secret: str
    token_url: str = TOKEN_URL
    sh_base_url: str = SH_BASE_URL
    data_dir: Path = SCRIPT_DIR / "data" / "sar"


def load_config(env_path: Path | None = None) -> Config:
    load_dotenv(env_path or SCRIPT_DIR / ".env", override=False)
    cid = os.getenv("SH_CLIENT_ID", "").strip()
    secret = os.getenv("SH_CLIENT_SECRET", "").strip()
    if not cid or not secret:
        raise SarFetchError(
            "SH_CLIENT_ID / SH_CLIENT_SECRET missing. Copy .env.example to .env and fill them in."
        )
    data_dir = os.getenv("SAR_DATA_DIR", "").strip()
    return Config(
        client_id=cid,
        client_secret=secret,
        token_url=os.getenv("CDSE_TOKEN_URL", "").strip() or TOKEN_URL,
        sh_base_url=(os.getenv("SH_BASE_URL", "").strip() or SH_BASE_URL).rstrip("/"),
        data_dir=Path(data_dir) if data_dir else SCRIPT_DIR / "data" / "sar",
    )


class TokenProvider:
    """OAuth2 client_credentials with in-memory caching (refresh 60 s early)."""

    def __init__(self, cfg: Config, session: requests.Session, clock=time.time):
        self.cfg = cfg
        self.session = session
        self.clock = clock
        self._token: str | None = None
        self._expires_at = 0.0

    def get(self) -> str:
        if self._token and self.clock() < self._expires_at - 60:
            return self._token
        r = self.session.post(
            self.cfg.token_url,
            data={
                "grant_type": "client_credentials",
                "client_id": self.cfg.client_id,
                "client_secret": self.cfg.client_secret,
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=HTTP_TIMEOUT_SEC,
        )
        if r.status_code != 200:
            raise SarFetchError(f"token request failed: HTTP {r.status_code}: {r.text[:300]}")
        body = r.json()
        tok = body.get("access_token")
        if not tok:
            raise SarFetchError("token response has no access_token")
        self._token = tok
        self._expires_at = self.clock() + float(body.get("expires_in", 300))
        return tok

    def headers(self) -> dict:
        return {"Authorization": f"Bearer {self.get()}"}


# --------------------------------------------------------------------------
# Catalog search
# --------------------------------------------------------------------------
@dataclass
class Pass:
    scene_id: str
    acquired: datetime
    orbit: str  # ASC | DESC
    geometry: dict | None
    bbox: list | None
    properties: dict


def build_search_body(start: datetime, end: datetime, bbox=AOI_BBOX, limit: int = 100) -> dict:
    return {
        "bbox": list(bbox),
        "datetime": f"{iso_z(start)}/{iso_z(end)}",
        "collections": [COLLECTION],
        "limit": limit,
    }


def feature_to_pass(f: dict) -> Pass:
    props = f.get("properties") or {}
    return Pass(
        scene_id=str(f.get("id")),
        acquired=parse_utc(props["datetime"]),
        orbit=orbit_code(props.get("sat:orbit_state")),
        geometry=f.get("geometry"),
        bbox=f.get("bbox"),
        properties=props,
    )


def search_passes(
    session: requests.Session,
    tokens: TokenProvider,
    cfg: Config,
    start: datetime,
    end: datetime,
    bbox=AOI_BBOX,
    max_pages: int = 50,
) -> list[Pass]:
    """POST STAC search, following `context.next` pagination. Sorted by time."""
    url = cfg.sh_base_url + CATALOG_SEARCH_PATH
    body = build_search_body(start, end, bbox)
    out: list[Pass] = []
    for _ in range(max_pages):
        r = session.post(url, json=body, headers=tokens.headers(), timeout=HTTP_TIMEOUT_SEC)
        if r.status_code != 200:
            raise SarFetchError(f"catalog search failed: HTTP {r.status_code}: {r.text[:300]}")
        data = r.json()
        for f in data.get("features", []):
            try:
                out.append(feature_to_pass(f))
            except (KeyError, ValueError, SarFetchError) as e:
                print(f"[warn] skipping feature {f.get('id')}: {e}", file=sys.stderr)
        nxt = (data.get("context") or {}).get("next")
        if nxt is None:
            break
        body = dict(body, next=nxt)
    out.sort(key=lambda p: p.acquired)
    return out


def passes_covering(passes: list[Pass], lat: float, lon: float, orbit: str | None = None) -> list[Pass]:
    """Passes whose footprint contains the point, one per (acquisition, orbit)."""
    hits = []
    seen = set()
    for p in passes:
        if orbit and p.orbit != orbit:
            continue
        covered = point_in_geometry(lat, lon, p.geometry) if p.geometry else (
            p.bbox is not None and in_bbox(lat, lon, p.bbox[:4])
        )
        if not covered:
            continue
        key = (compact_ts(p.acquired), p.orbit)
        if key in seen:
            continue
        seen.add(key)
        hits.append(p)
    return hits


# --------------------------------------------------------------------------
# Process API crop
# --------------------------------------------------------------------------
def build_process_payload(bbox, acquired: datetime, orbit: str) -> dict:
    t0 = acquired - timedelta(seconds=PASS_WINDOW_SEC)
    t1 = acquired + timedelta(seconds=PASS_WINDOW_SEC)
    return {
        "input": {
            "bounds": {"bbox": list(bbox), "properties": {"crs": CRS_4326}},
            "data": [
                {
                    "type": COLLECTION,
                    "dataFilter": {
                        "timeRange": {"from": iso_z(t0), "to": iso_z(t1)},
                        "acquisitionMode": "IW",
                        "polarization": "DV",
                        "resolution": "HIGH",
                        "orbitDirection": "ASCENDING" if orbit_code(orbit) == "ASC" else "DESCENDING",
                        "mosaickingOrder": "mostRecent",
                    },
                    "processing": {
                        "backCoeff": BACK_COEFF,
                        "orthorectify": True,
                        "demInstance": "COPERNICUS",
                    },
                }
            ],
        },
        "output": {
            "width": CROP_PX,
            "height": CROP_PX,
            "responses": [{"identifier": "default", "format": {"type": "image/tiff"}}],
        },
        "evalscript": EVALSCRIPT,
    }


def build_metadata(p: Pass, lat: float, lon: float, bbox, tif_name: str) -> dict:
    min_lon, min_lat, max_lon, max_lat = bbox
    return {
        "schema": "drk_vssl.s1_crop.v1",
        "source_scene_id": p.scene_id,
        "collection": COLLECTION,
        "acquisition_utc": iso_z(p.acquired),
        "acquisition_utc_precise": p.acquired.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "orbit_direction": p.orbit,
        "relative_orbit": p.properties.get("sat:relative_orbit"),
        "platform": p.properties.get("platform"),
        "instrument_mode": p.properties.get("sar:instrument_mode"),
        "center_lat": round(lat, 6),
        "center_lon": round(lon, 6),
        "bbox": [min_lon, min_lat, max_lon, max_lat],
        "bbox_crs": "EPSG:4326",
        "crop_size_m": CROP_SIZE_M,
        "width_px": CROP_PX,
        "height_px": CROP_PX,
        "pixel_resolution_m": PIXEL_RES_M,
        "pixel_resolution_deg": [(max_lon - min_lon) / CROP_PX, (max_lat - min_lat) / CROP_PX],
        "bands": ["VH", "VV"],
        "sample_type": "UINT16",
        "back_coefficient": BACK_COEFF,
        "encoding": {
            "unit": "dB",
            "db_min": DB_MIN,
            "db_max": DB_MAX,
            "nodata_dn": 0,
            "decode": "sigma0_dB = db_min + DN / 65535 * (db_max - db_min)",
        },
        "geotiff_file": tif_name,
        "created_utc": iso_z(datetime.now(timezone.utc)),
    }


def _looks_like_tiff(blob: bytes) -> bool:
    return blob[:4] in (b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def fetch_crop(
    session: requests.Session,
    tokens: TokenProvider,
    cfg: Config,
    p: Pass,
    lat: float,
    lon: float,
    overwrite: bool = False,
) -> tuple[Path, Path]:
    bbox = bbox_around(lat, lon)
    tif_path, meta_path = crop_paths(cfg.data_dir, p.acquired, p.orbit, lat, lon)
    if tif_path.exists() and meta_path.exists() and not overwrite:
        print(f"[skip] exists: {tif_path}")
        return tif_path, meta_path

    payload = build_process_payload(bbox, p.acquired, p.orbit)
    headers = dict(tokens.headers(), Accept="image/tiff")
    r = session.post(cfg.sh_base_url + PROCESS_PATH, json=payload, headers=headers, timeout=HTTP_TIMEOUT_SEC * 2)
    if r.status_code != 200:
        raise SarFetchError(f"process request failed: HTTP {r.status_code}: {r.text[:300]}")
    blob = r.content
    if not _looks_like_tiff(blob):
        raise SarFetchError("process response is not a TIFF")

    meta = build_metadata(p, lat, lon, bbox, tif_path.name)
    meta["processing_units"] = r.headers.get("x-processingunits-spent")
    _atomic_write(tif_path, blob)
    _atomic_write(meta_path, (json.dumps(meta, indent=2) + "\n").encode("utf-8"))
    return tif_path, meta_path


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def _parse_day(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def _day_range(d0: date, d1: date) -> tuple[datetime, datetime]:
    start = datetime(d0.year, d0.month, d0.day, tzinfo=timezone.utc)
    end = datetime(d1.year, d1.month, d1.day, 23, 59, 59, tzinfo=timezone.utc)
    return start, end


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Phase 2A Sentinel-1 GRD search and 5 km crops (CDSE).")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--list-passes", action="store_true", help="list sentinel-1-grd passes over the AOI")
    mode.add_argument("--crop-center", nargs=2, type=float, metavar=("LAT", "LON"), help="crop center")
    ap.add_argument("--date", type=_parse_day, help="UTC date YYYY-MM-DD (required with --crop-center)")
    ap.add_argument("--start", type=_parse_day, help="list start date (default: today-14d)")
    ap.add_argument("--end", type=_parse_day, help="list end date (default: today)")
    ap.add_argument("--orbit", choices=["ASC", "DESC"], help="only this orbit direction")
    ap.add_argument("--json", action="store_true", help="--list-passes output as JSON")
    ap.add_argument("--overwrite", action="store_true", help="re-download existing crops")
    ap.add_argument("--allow-outside-aoi", action="store_true", help="allow crop centers outside AOI")
    ap.add_argument("--env", type=Path, help="path to .env (default: next to this script)")
    return ap


def main(argv: list[str] | None = None, session: requests.Session | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.crop_center:
            lat, lon = args.crop_center
            if args.date is None:
                raise SarFetchError("--crop-center needs --date YYYY-MM-DD")
            if not args.allow_outside_aoi and not in_bbox(lat, lon, AOI_BBOX):
                raise SarFetchError(f"center {lat},{lon} is outside AOI {AOI_BBOX}")
            bbox_around(lat, lon)  # validates ranges before any network call

        cfg = load_config(args.env)
        session = session or requests.Session()
        tokens = TokenProvider(cfg, session)

        if args.list_passes:
            today = datetime.now(timezone.utc).date()
            d1 = args.end or today
            d0 = args.start or (d1 - timedelta(days=14))
            if d0 > d1:
                raise SarFetchError("--start is after --end")
            passes = search_passes(session, tokens, cfg, *_day_range(d0, d1))
            if args.orbit:
                passes = [p for p in passes if p.orbit == args.orbit]
            if args.json:
                print(json.dumps([
                    {"scene_id": p.scene_id, "acquisition_utc": iso_z(p.acquired), "orbit": p.orbit,
                     "relative_orbit": p.properties.get("sat:relative_orbit"),
                     "instrument_mode": p.properties.get("sar:instrument_mode")}
                    for p in passes], indent=2))
            else:
                print(f"{len(passes)} pass(es) {d0} .. {d1} over AOI {AOI_BBOX}")
                for p in passes:
                    print(f"{iso_z(p.acquired)}  {p.orbit:<4}  rel_orbit={p.properties.get('sat:relative_orbit')}  {p.scene_id}")
            return 0

        lat, lon = args.crop_center
        passes = search_passes(session, tokens, cfg, *_day_range(args.date, args.date), bbox=bbox_around(lat, lon))
        hits = passes_covering(passes, lat, lon, args.orbit)
        if not hits:
            print(f"no sentinel-1-grd pass covers {lat:.4f},{lon:.4f} on {args.date}", file=sys.stderr)
            return 2
        for p in hits:
            tif, meta = fetch_crop(session, tokens, cfg, p, lat, lon, overwrite=args.overwrite)
            print(f"[ok] {tif}\n     {meta}")
        return 0
    except SarFetchError as e:
        print(f"[error] {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
