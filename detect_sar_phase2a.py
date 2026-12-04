#!/usr/bin/env python3
"""
detect_sar_phase2a.py - Phase 2A-3: VH-band CA-CFAR ship detector on 5 km S1 crops.

Input : data/sar/YYYY-MM-DD/s1_grd_..._5km_vh_vv.tif  (+ matching .meta.json)
Output: outputs/sar/detections_<tif_stem>.parquet
        outputs/sar/detections_<tif_stem>.geojson

Pipeline:
  1. Decode UINT16 DN -> sigma0 dB with the .meta.json encoding (DN 0 -> NaN).
  2. Exclusion mask from masks_phase2a.build_exclusion_mask (OSM coast/ports/buoys,
     GFW oil+wind, manual). anchorages.geojson is NEVER used (ships at anchor = targets).
  3. 2D CA-CFAR on VH in LINEAR POWER (sigma0 = 10^(dB/10)):
       background(p) = mean linear VH over a square ring around p:
                       window (2*R_bg+1)^2 minus guard window (2*R_g+1)^2
                       using ONLY valid pixels (not NaN, not masked).
       detect(p)     = VH(p) > alpha * background(p)
       alpha         = gamma quantile for L-look clutter:  Q(1-Pfa; L, 1/L)
                       (scipy.special.gammainccinv(L, Pfa) / L), or --threshold-db.
     Pixels whose ring has < --min-bg-frac valid cells are not tested.
     Censored CA-CFAR (default on, --no-censor to disable), 2 passes:
       pass 1: plain CA-CFAR at a loose Pfa (--censor-pfa, 1e-3) flags bright
               outliers (ships, structures); dilated by --censor-dilate-px.
       pass 2: background mean again, with those outliers ALSO left out, so a
               bright neighbour 200-400 m away cannot inflate the threshold.
     Both passes are box sums on integral images: no per-pixel Python loops.
  4. 8-connected components -> candidates. Size by PCA on pixel centers in
     UTM 48N: length/width = extent along major/minor axis + 1 pixel.
  5. Keep est_length_m >= MIN_HULL_LENGTH_M (120 m, --min-length-m to tune).
  6. possible_merged_pair = est_width_m >= 90 m (--merged-width-m): side-by-side
     STS pairs merge into one wide blob; flagged for Phase 2B review.

Python 3.10+ compatible.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from pyproj import CRS, Transformer
from scipy import ndimage
from scipy.special import gammainccinv

import masks_phase2a

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_OUT_DIR = SCRIPT_DIR / "outputs" / "sar"
METRIC_CRS = "EPSG:32648"  # UTM 48N

MIN_HULL_LENGTH_M = 120.0

# Defaults for 10 m S1 IW GRDH ocean scenes.
GUARD_RADIUS_M = 200.0   # > half a VLCC (~330 m) so the hull stays out of the ring
BG_RADIUS_M = 400.0      # ring 200-400 m: local clutter, still small vs 5 km crop
PFA = 1e-6
ENL = 4.4                # IW GRDH equivalent number of looks (ESA product spec)
MIN_BG_FRAC = 0.5
MERGE_PX = 1             # binary closing radius before labelling (joins broken hulls)
CENSOR = True            # 2-pass censored CA-CFAR
CENSOR_PFA = 1e-3        # loose pass-1 rate: catches ships, censors ~0.1% of clutter
CENSOR_DILATE_PX = 1     # grow pass-1 outliers to catch dimmer hull edges
MERGED_WIDTH_M = 90.0    # single VLCC ~60 m wide; STS pair ~100-130 m

H3_RES = 7


# --------------------------------------------------------------------------
# IO
# --------------------------------------------------------------------------
def meta_path_for(tif: Path) -> Path:
    tif = Path(tif)
    return tif.with_name(tif.stem + ".meta.json")


def load_meta(tif: Path) -> dict:
    mp = meta_path_for(tif)
    if not mp.exists():
        raise FileNotFoundError(f"missing sidecar: {mp}")
    return json.loads(mp.read_text(encoding="utf-8"))


def decode_db(dn: np.ndarray, enc: dict) -> np.ndarray:
    """UINT16 DN -> sigma0 dB. DN == nodata_dn -> NaN."""
    lo, hi = float(enc["db_min"]), float(enc["db_max"])
    nod = int(enc.get("nodata_dn", 0))
    db = lo + dn.astype(np.float64) / 65535.0 * (hi - lo)
    db[dn == nod] = np.nan
    return db


def encode_db(db: np.ndarray, enc: dict) -> np.ndarray:
    """Inverse of decode_db (used by tests / synthetic scenes). NaN -> nodata."""
    lo, hi = float(enc["db_min"]), float(enc["db_max"])
    dn = np.round((db - lo) / (hi - lo) * 65535.0)
    dn = np.clip(dn, 1, 65535)
    dn[~np.isfinite(db)] = int(enc.get("nodata_dn", 0))
    return dn.astype(np.uint16)


@dataclass
class Scene:
    vh_db: np.ndarray
    vv_db: np.ndarray
    transform: object
    crs: str
    meta: dict
    tif_path: Path


def load_scene(tif: Path) -> Scene:
    import rasterio
    tif = Path(tif)
    meta = load_meta(tif)
    enc = meta["encoding"]
    bands = [b.upper() for b in meta.get("bands", ["VH", "VV"])]
    with rasterio.open(tif) as src:
        arr = src.read()
        transform, crs = src.transform, (src.crs.to_string() if src.crs else "EPSG:4326")
    if arr.shape[0] < 2:
        raise ValueError(f"{tif.name}: need 2 bands (VH, VV), got {arr.shape[0]}")
    vh = decode_db(arr[bands.index("VH")], enc)
    vv = decode_db(arr[bands.index("VV")], enc)
    return Scene(vh, vv, transform, crs, meta, tif)


# --------------------------------------------------------------------------
# CA-CFAR
# --------------------------------------------------------------------------
def _box_sum(a: np.ndarray, r: int) -> np.ndarray:
    """Sum over a (2r+1)^2 window centered on each pixel (zero outside), via integral image."""
    h, w = a.shape
    ii = np.zeros((h + 1, w + 1), dtype=np.float64)
    ii[1:, 1:] = np.cumsum(np.cumsum(a, axis=0), axis=1)
    r0 = np.clip(np.arange(h) - r, 0, h)
    r1 = np.clip(np.arange(h) + r + 1, 0, h)
    c0 = np.clip(np.arange(w) - r, 0, w)
    c1 = np.clip(np.arange(w) + r + 1, 0, w)
    return (ii[np.ix_(r1, c1)] - ii[np.ix_(r0, c1)] - ii[np.ix_(r1, c0)] + ii[np.ix_(r0, c0)])


def cfar_alpha(pfa: float = PFA, enl: float = ENL) -> float:
    """Multiplier on mean clutter power for L-look gamma clutter at false-alarm rate pfa."""
    if not 0 < pfa < 1:
        raise ValueError("pfa must be in (0, 1)")
    return float(gammainccinv(enl, pfa) / enl)


def _ring_mean(lin: np.ndarray, use: np.ndarray, guard_px: int, bg_px: int) -> tuple[np.ndarray, np.ndarray]:
    """Mean of lin over the guard/background ring using only `use` pixels. Returns (mean, count)."""
    x = np.where(use, lin, 0.0)
    v = use.astype(np.float64)
    ring_sum = _box_sum(x, bg_px) - _box_sum(x, guard_px)
    ring_n = np.rint(_box_sum(v, bg_px) - _box_sum(v, guard_px))
    with np.errstate(invalid="ignore", divide="ignore"):
        bg = np.where(ring_n > 0, ring_sum / np.maximum(ring_n, 1), np.nan)
    return bg, ring_n


def ca_cfar(vh_db: np.ndarray, excluded: np.ndarray, guard_px: int, bg_px: int,
            alpha: float, min_bg_frac: float = MIN_BG_FRAC, censor: bool = CENSOR,
            censor_alpha: float | None = None, censor_dilate_px: int = CENSOR_DILATE_PX,
            return_censored: bool = False):
    """CA-CFAR in LINEAR power. Returns (detections bool, background linear power)
    [+ censored-outlier mask if return_censored].

    censor=True: pass 1 flags pixels > censor_alpha * plain ring mean (plus a
    dilation) and pass 2 recomputes the ring mean without them. The cell under
    test is always compared on its own value; censoring only cleans the ring.
    """
    if bg_px <= guard_px:
        raise ValueError("background radius must be larger than guard radius")
    lin = np.power(10.0, vh_db / 10.0)
    valid = np.isfinite(lin) & ~excluded
    full_n = (2 * bg_px + 1) ** 2 - (2 * guard_px + 1) ** 2

    bg, ring_n = _ring_mean(lin, valid, guard_px, bg_px)
    censored = np.zeros_like(valid)
    if censor:
        a1 = cfar_alpha(CENSOR_PFA) if censor_alpha is None else censor_alpha
        with np.errstate(invalid="ignore"):
            censored = valid & np.isfinite(bg) & (lin > a1 * bg)
        if censor_dilate_px > 0 and censored.any():
            censored = ndimage.binary_dilation(censored, structure=np.ones((3, 3), bool),
                                               iterations=censor_dilate_px) & valid
        if censored.any():
            bg2, n2 = _ring_mean(lin, valid & ~censored, guard_px, bg_px)
            # Keep the censored mean only where enough ocean is left; else fall back.
            good = (n2 >= min_bg_frac * full_n) & np.isfinite(bg2)
            bg = np.where(good, bg2, bg)
            ring_n = np.where(good, n2, ring_n)

    ok = valid & (ring_n >= min_bg_frac * full_n) & np.isfinite(bg)
    det = np.zeros_like(valid)
    det[ok] = lin[ok] > alpha * bg[ok]
    if return_censored:
        return det, bg, censored
    return det, bg


# --------------------------------------------------------------------------
# Clusters / measurement
# --------------------------------------------------------------------------
@dataclass
class Detection:
    detection_id: str
    pass_ts_utc: str
    orbit_direction: str | None
    source_scene_id: str | None
    lat: float
    lon: float
    h3_r7: str
    est_length_m: float
    est_width_m: float
    est_heading_deg: float
    vh_peak_db: float
    vv_peak_db: float
    cfar_ratio_db: float
    pixel_count: int
    touches_edge: bool
    possible_merged_pair: bool
    chip_path: str


def h3_cell(lat: float, lon: float, res: int = H3_RES) -> str:
    import h3
    if hasattr(h3, "latlng_to_cell"):
        return h3.latlng_to_cell(lat, lon, res)
    return h3.geo_to_h3(lat, lon, res)  # h3 v3


def detection_id(pass_ts: str, lat: float, lon: float) -> str:
    ts = pass_ts.replace("-", "").replace(":", "")
    h = hashlib.sha1(f"{pass_ts}|{lat:.5f}|{lon:.5f}".encode()).hexdigest()[:10]
    return f"s1d_{ts}_{h}"


def _pixel_centers(transform, rows: np.ndarray, cols: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    xs = transform.c + (cols + 0.5) * transform.a + (rows + 0.5) * transform.b
    ys = transform.f + (cols + 0.5) * transform.d + (rows + 0.5) * transform.e
    return xs, ys


def measure_cluster(xm: np.ndarray, ym: np.ndarray, pixel_m: float) -> tuple[float, float, float]:
    """PCA on metric pixel centers -> (length_m, width_m, heading_deg 0..180 from north)."""
    if len(xm) == 1:
        return pixel_m, pixel_m, 0.0
    pts = np.column_stack([xm - xm.mean(), ym - ym.mean()])
    cov = np.cov(pts.T)
    w, v = np.linalg.eigh(cov)
    major, minor = v[:, 1], v[:, 0]
    pm, pn = pts @ major, pts @ minor
    length = float(pm.max() - pm.min() + pixel_m)
    width = float(pn.max() - pn.min() + pixel_m)
    heading = math.degrees(math.atan2(major[0], major[1])) % 180.0  # east, north
    return length, width, heading


def _rel_chip(tif: Path) -> str:
    try:
        return Path(os.path.relpath(Path(tif).resolve(), SCRIPT_DIR)).as_posix()
    except ValueError:  # different drive
        return Path(tif).as_posix()


def extract_detections(scene: Scene, det: np.ndarray, bg: np.ndarray, excluded: np.ndarray,
                       min_length_m: float = MIN_HULL_LENGTH_M, merge_px: int = MERGE_PX,
                       merged_width_m: float = MERGED_WIDTH_M) -> list[Detection]:
    meta = scene.meta
    pixel_m = float(meta.get("pixel_resolution_m", 10.0))
    pass_ts = meta["acquisition_utc"]
    h, w = det.shape

    blob = det
    if merge_px > 0:
        st = ndimage.generate_binary_structure(2, 2)
        blob = ndimage.binary_closing(det, structure=st, iterations=merge_px) & ~excluded \
            & np.isfinite(scene.vh_db)
        blob |= det
    labels, n = ndimage.label(blob, structure=np.ones((3, 3), dtype=int))
    if n == 0:
        return []

    src_crs = CRS.from_user_input(scene.crs)
    to_m = Transformer.from_crs(src_crs, METRIC_CRS, always_xy=True)
    to_ll = Transformer.from_crs(METRIC_CRS, "EPSG:4326", always_xy=True)
    invalid = ~np.isfinite(scene.vh_db) | excluded
    edge_zone = ndimage.binary_dilation(invalid, iterations=1)
    edge_zone[0, :] = edge_zone[-1, :] = edge_zone[:, 0] = edge_zone[:, -1] = True

    lin = np.power(10.0, scene.vh_db / 10.0)
    chip = _rel_chip(scene.tif_path)
    out: list[Detection] = []
    for idx, sl in enumerate(ndimage.find_objects(labels), start=1):
        if sl is None:
            continue
        sub = labels[sl] == idx
        rr, cc = np.nonzero(sub)
        rr = rr + sl[0].start
        cc = cc + sl[1].start
        xs, ys = _pixel_centers(scene.transform, rr.astype(float), cc.astype(float))
        xm, ym = to_m.transform(xs, ys)
        xm, ym = np.asarray(xm), np.asarray(ym)
        length, width, heading = measure_cluster(xm, ym, pixel_m)
        if length < min_length_m:
            continue
        lon, lat = to_ll.transform(float(xm.mean()), float(ym.mean()))
        vh = scene.vh_db[rr, cc]
        vv = scene.vv_db[rr, cc]
        k = int(np.nanargmax(vh))
        bgk = bg[rr[k], cc[k]]
        ratio = float(10 * math.log10(lin[rr[k], cc[k]] / bgk)) if np.isfinite(bgk) and bgk > 0 else float("nan")
        out.append(Detection(
            detection_id=detection_id(pass_ts, lat, lon),
            pass_ts_utc=pass_ts,
            orbit_direction=meta.get("orbit_direction"),
            source_scene_id=meta.get("source_scene_id"),
            lat=round(float(lat), 6),
            lon=round(float(lon), 6),
            h3_r7=h3_cell(lat, lon),
            est_length_m=round(length, 1),
            est_width_m=round(width, 1),
            est_heading_deg=round(heading, 1),
            vh_peak_db=round(float(np.nanmax(vh)), 2),
            vv_peak_db=round(float(np.nanmax(vv)), 2) if np.isfinite(vv).any() else float("nan"),
            cfar_ratio_db=round(ratio, 2),
            pixel_count=int(len(rr)),
            touches_edge=bool(edge_zone[rr, cc].any()),
            possible_merged_pair=bool(width >= merged_width_m),
            chip_path=chip,
        ))
    out.sort(key=lambda d: -d.est_length_m)
    return out


# --------------------------------------------------------------------------
# Outputs
# --------------------------------------------------------------------------
COLUMNS = [f for f in Detection.__dataclass_fields__]


def _schema():
    import pyarrow as pa
    return pa.schema([
        ("detection_id", pa.string()), ("pass_ts_utc", pa.string()),
        ("orbit_direction", pa.string()), ("source_scene_id", pa.string()),
        ("lat", pa.float64()), ("lon", pa.float64()), ("h3_r7", pa.string()),
        ("est_length_m", pa.float64()), ("est_width_m", pa.float64()),
        ("est_heading_deg", pa.float64()), ("vh_peak_db", pa.float64()),
        ("vv_peak_db", pa.float64()), ("cfar_ratio_db", pa.float64()),
        ("pixel_count", pa.int32()), ("touches_edge", pa.bool_()),
        ("possible_merged_pair", pa.bool_()), ("chip_path", pa.string()),
    ])


def output_paths(tif: Path, out_dir: Path = DEFAULT_OUT_DIR) -> tuple[Path, Path]:
    stem = Path(tif).stem
    return Path(out_dir) / f"detections_{stem}.parquet", Path(out_dir) / f"detections_{stem}.geojson"


def write_outputs(dets: list[Detection], tif: Path, out_dir: Path, params: dict) -> tuple[Path, Path]:
    import pyarrow as pa
    import pyarrow.parquet as pq
    pq_path, gj_path = output_paths(tif, out_dir)
    pq_path.parent.mkdir(parents=True, exist_ok=True)
    rows = [asdict(d) for d in dets]
    schema = _schema()
    table = pa.Table.from_pylist(rows, schema=schema) if rows else schema.empty_table()
    table = table.replace_schema_metadata({b"drk_vssl": json.dumps(params).encode()})
    tmp = pq_path.with_name(pq_path.name + ".part")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, pq_path)

    fc = {"type": "FeatureCollection", "name": f"detections_{Path(tif).stem}", "drk_vssl": params,
          "features": [{"type": "Feature", "id": r["detection_id"],
                        "geometry": {"type": "Point", "coordinates": [r["lon"], r["lat"]]},
                        "properties": {k: (None if isinstance(v, float) and math.isnan(v) else v)
                                       for k, v in r.items()}} for r in rows]}
    tmp = gj_path.with_name(gj_path.name + ".part")
    tmp.write_text(json.dumps(fc, indent=1) + "\n", encoding="utf-8")
    os.replace(tmp, gj_path)
    return pq_path, gj_path


def summary_table(dets: list[Detection]) -> str:
    hdr = f"{'#':>2}  {'detection_id':<34} {'lat':>9} {'lon':>10} {'len_m':>6} {'wid_m':>6} {'hdg':>5} {'VH_dB':>6} {'VV_dB':>6} {'px':>4} {'edge':>4} {'pair?':>5}"
    lines = [hdr, "-" * len(hdr)]
    for i, d in enumerate(dets, 1):
        lines.append(f"{i:>2}  {d.detection_id:<34} {d.lat:>9.5f} {d.lon:>10.5f} {d.est_length_m:>6.0f} "
                     f"{d.est_width_m:>6.0f} {d.est_heading_deg:>5.0f} {d.vh_peak_db:>6.1f} "
                     f"{d.vv_peak_db:>6.1f} {d.pixel_count:>4} {'y' if d.touches_edge else '':>4} "
                     f"{'y' if d.possible_merged_pair else '':>5}")
    return "\n".join(lines)


# --------------------------------------------------------------------------
# Driver
# --------------------------------------------------------------------------
def run(tif: Path, mask_dir="masks", out_dir: Path = DEFAULT_OUT_DIR,
        guard_radius_m: float = GUARD_RADIUS_M, bg_radius_m: float = BG_RADIUS_M,
        pfa: float = PFA, enl: float = ENL, threshold_db: float | None = None,
        min_bg_frac: float = MIN_BG_FRAC, min_length_m: float = MIN_HULL_LENGTH_M,
        merge_px: int = MERGE_PX, censor: bool = CENSOR, censor_pfa: float = CENSOR_PFA,
        censor_dilate_px: int = CENSOR_DILATE_PX,
        merged_width_m: float = MERGED_WIDTH_M) -> tuple[list[Detection], Path, Path]:
    scene = load_scene(tif)
    h, w = scene.vh_db.shape
    excluded = masks_phase2a.build_exclusion_mask(scene.transform, w, h, crs=scene.crs, mask_dir=mask_dir)
    pixel_m = float(scene.meta.get("pixel_resolution_m", 10.0))
    guard_px = max(1, int(round(guard_radius_m / pixel_m)))
    bg_px = max(guard_px + 1, int(round(bg_radius_m / pixel_m)))
    alpha = 10 ** (threshold_db / 10.0) if threshold_db is not None else cfar_alpha(pfa, enl)
    det, bg, cens = ca_cfar(scene.vh_db, excluded, guard_px, bg_px, alpha, min_bg_frac,
                            censor=censor, censor_alpha=cfar_alpha(censor_pfa, enl),
                            censor_dilate_px=censor_dilate_px, return_censored=True)
    dets = extract_detections(scene, det, bg, excluded, min_length_m, merge_px, merged_width_m)
    params = {
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "input_tif": _rel_chip(tif), "pass_ts_utc": scene.meta.get("acquisition_utc"),
        "cfar": {"band": "VH", "domain": "linear_power", "guard_radius_m": guard_radius_m,
                 "bg_radius_m": bg_radius_m, "guard_px": guard_px, "bg_px": bg_px, "pfa": pfa, "enl": enl,
                 "threshold_db": round(10 * math.log10(alpha), 3), "min_bg_frac": min_bg_frac,
                 "censored": censor, "censor_pfa": censor_pfa, "censor_dilate_px": censor_dilate_px,
                 "censored_px": int(cens.sum())},
        "merged_width_m": merged_width_m,
        "min_length_m": min_length_m, "merge_px": merge_px,
        "masked_px": int(excluded.sum()), "nodata_px": int((~np.isfinite(scene.vh_db)).sum()),
        "cfar_hit_px": int(det.sum()), "n_detections": len(dets),
        "mask_layers": list(masks_phase2a.EXCLUSION_LAYERS),
    }
    pq_path, gj_path = write_outputs(dets, tif, out_dir, params)
    return dets, pq_path, gj_path


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Phase 2A VH CA-CFAR ship detector on S1 5 km crops.")
    ap.add_argument("tif", type=Path, nargs="+", help="crop GeoTIFF(s) from fetch_sar_phase2a.py")
    ap.add_argument("--mask-dir", default="masks")
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    ap.add_argument("--guard-radius-m", type=float, default=GUARD_RADIUS_M)
    ap.add_argument("--bg-radius-m", type=float, default=BG_RADIUS_M)
    ap.add_argument("--pfa", type=float, default=PFA, help="CFAR false-alarm rate per pixel")
    ap.add_argument("--enl", type=float, default=ENL, help="clutter looks for gamma model")
    ap.add_argument("--threshold-db", type=float, help="fixed dB over background (overrides --pfa)")
    ap.add_argument("--min-bg-frac", type=float, default=MIN_BG_FRAC)
    ap.add_argument("--min-length-m", type=float, default=MIN_HULL_LENGTH_M)
    ap.add_argument("--merge-px", type=int, default=MERGE_PX)
    ap.add_argument("--censor", action=argparse.BooleanOptionalAction, default=CENSOR,
                    help="2-pass censored CA-CFAR (default on; --no-censor = plain CA-CFAR)")
    ap.add_argument("--censor-pfa", type=float, default=CENSOR_PFA, help="pass-1 outlier rate")
    ap.add_argument("--censor-dilate-px", type=int, default=CENSOR_DILATE_PX)
    ap.add_argument("--merged-width-m", type=float, default=MERGED_WIDTH_M,
                    help="flag possible_merged_pair when est_width_m >= this")
    return ap


def main(argv: list[str] | None = None) -> int:
    a = build_parser().parse_args(argv)
    rc = 0
    for tif in a.tif:
        try:
            dets, pq_path, gj_path = run(
                tif, a.mask_dir, a.out_dir, a.guard_radius_m, a.bg_radius_m, a.pfa, a.enl,
                a.threshold_db, a.min_bg_frac, a.min_length_m, a.merge_px,
                a.censor, a.censor_pfa, a.censor_dilate_px, a.merged_width_m)
        except (FileNotFoundError, ValueError, KeyError, masks_phase2a.MaskFileError) as e:
            print(f"[error] {tif}: {e}", file=sys.stderr)
            rc = 1
            continue
        print(f"\n{Path(tif).name}: {len(dets)} detection(s) >= {a.min_length_m:.0f} m")
        if dets:
            print(summary_table(dets))
        print(f"[ok] {pq_path}\n[ok] {gj_path}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
