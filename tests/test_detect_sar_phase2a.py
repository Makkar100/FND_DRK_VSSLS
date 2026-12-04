"""Offline tests for detect_sar_phase2a.py on synthetic 500x500 UINT16 crops."""
import json
import math
import warnings
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
from pyproj import Geod, Transformer
from rasterio.transform import from_bounds
from shapely.geometry import Point

import detect_sar_phase2a as d
import fetch_sar_phase2a as sar
import masks_phase2a as m

GEOD = Geod(ellps="WGS84")
CENTER = (1.85, 104.75)
ACQ = datetime(2026, 11, 27, 22, 45, 12, tzinfo=timezone.utc)
TO_M = Transformer.from_crs("EPSG:4326", "EPSG:32648", always_xy=True)
TO_LL = Transformer.from_crs("EPSG:32648", "EPSG:4326", always_xy=True)

OCEAN_VH_DB = -24.0
OCEAN_VV_DB = -16.0


@pytest.fixture(autouse=True)
def quiet_missing_layers():
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="mask layer missing")
        yield


def grid():
    b = sar.bbox_around(*CENTER)
    return b, from_bounds(*b, 500, 500)


def clutter(rng, mean_db, enl=4.4, shape=(500, 500)):
    lin = rng.gamma(enl, 10 ** (mean_db / 10) / enl, size=shape)
    return 10 * np.log10(lin)


def paint_ship(vh, vv, transform, lat, lon, length_m, width_m, heading_deg, vh_db=0.0, vv_db=5.0):
    """Set pixels whose centers fall inside a rotated rectangle (metric) to bright values."""
    cx, cy = TO_M.transform(lon, lat)
    h, w = vh.shape
    rows, cols = np.mgrid[0:h, 0:w]
    xs = transform.c + (cols + 0.5) * transform.a
    ys = transform.f + (rows + 0.5) * transform.e
    xm, ym = TO_M.transform(xs, ys)
    th = math.radians(heading_deg)
    ux, uy = math.sin(th), math.cos(th)  # heading from north, clockwise
    dx, dy = xm - cx, ym - cy
    along = dx * ux + dy * uy
    across = -dx * uy + dy * ux
    inside = (np.abs(along) <= length_m / 2) & (np.abs(across) <= width_m / 2)
    vh[inside] = vh_db
    vv[inside] = vv_db
    return int(inside.sum())


def offset(lat, lon, az, dist):
    lo, la, _ = GEOD.fwd(lon, lat, az, dist)
    return la, lo


def make_scene(tmp_path, ships=(), seed=7, nodata_cols=0):
    rng = np.random.default_rng(seed)
    b, t = grid()
    vh = clutter(rng, OCEAN_VH_DB)
    vv = clutter(rng, OCEAN_VV_DB)
    for s in ships:
        paint_ship(vh, vv, t, **s)
    if nodata_cols:
        vh[:, :nodata_cols] = np.nan
        vv[:, :nodata_cols] = np.nan
    p = sar.Pass(scene_id="S1A_TEST_SCENE", acquired=ACQ, orbit="ASC", geometry=None, bbox=None,
                 properties={"sat:relative_orbit": 18})
    tif, metap = sar.crop_paths(tmp_path / "data" / "sar", ACQ, "ASC", *CENTER)
    meta = sar.build_metadata(p, CENTER[0], CENTER[1], b, tif.name)
    enc = meta["encoding"]
    tif.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(tif, "w", driver="GTiff", width=500, height=500, count=2, dtype="uint16",
                       crs="EPSG:4326", transform=t, nodata=0) as dst:
        dst.write(d.encode_db(vh, enc), 1)
        dst.write(d.encode_db(vv, enc), 2)
    metap.write_text(json.dumps(meta))
    return tif


def run(tmp_path, tif, mask_dir=None, **kw):
    return d.run(tif, mask_dir=mask_dir or (tmp_path / "masks"), out_dir=tmp_path / "outputs" / "sar", **kw)


def dist_m(lat1, lon1, lat2, lon2):
    return GEOD.inv(lon1, lat1, lon2, lat2)[2]


# ---------------------------------------------------------------- decode
def test_decode_roundtrip_and_nodata():
    enc = {"db_min": -50.0, "db_max": 20.0, "nodata_dn": 0}
    db = np.array([[-50.0 + 1e-3, -24.0, 0.0, 19.99, np.nan]])
    out = d.decode_db(d.encode_db(db, enc), enc)
    assert np.allclose(out[0, :4], db[0, :4], atol=70 / 65535)
    assert np.isnan(out[0, 4])
    assert np.isnan(d.decode_db(np.array([0], dtype=np.uint16), enc)[0])
    assert d.decode_db(np.array([65535], dtype=np.uint16), enc)[0] == pytest.approx(20.0)


def test_load_scene_reads_sidecar(tmp_path):
    tif = make_scene(tmp_path, nodata_cols=10)
    sc = d.load_scene(tif)
    assert sc.vh_db.shape == (500, 500)
    assert np.isnan(sc.vh_db[:, :10]).all() and np.isfinite(sc.vh_db[:, 10:]).all()
    assert np.nanmean(sc.vh_db) == pytest.approx(OCEAN_VH_DB - 1.0, abs=1.0)  # log of gamma bias
    assert sc.meta["acquisition_utc"] == "2026-11-27T22:45:12Z"


def test_missing_sidecar(tmp_path):
    tif = make_scene(tmp_path)
    d.meta_path_for(tif).unlink()
    with pytest.raises(FileNotFoundError):
        d.load_scene(tif)


# ---------------------------------------------------------------- CFAR core
def test_cfar_alpha_reasonable():
    a = d.cfar_alpha(1e-6, 4.4)
    assert 5.0 < 10 * math.log10(a) < 9.0
    assert d.cfar_alpha(1e-6, 1.0) == pytest.approx(-math.log(1e-6), rel=1e-6)  # exponential case


def test_box_sum_matches_brute():
    rng = np.random.default_rng(0)
    a = rng.random((20, 23))
    bs = d._box_sum(a, 3)
    for r, c in [(0, 0), (10, 11), (19, 22), (5, 0)]:
        assert bs[r, c] == pytest.approx(a[max(0, r - 3):r + 4, max(0, c - 3):c + 4].sum())


def test_background_ignores_masked_and_nodata():
    vh = np.full((101, 101), -24.0)
    vh[:, 60:] = 10.0              # very bright "land" on the right
    excl = np.zeros_like(vh, dtype=bool)
    excl[:, 60:] = True            # ...but masked
    vh[:, :5] = np.nan             # nodata strip
    _, bg = d.ca_cfar(vh, excl, guard_px=3, bg_px=8, alpha=5.0, min_bg_frac=0.3)
    assert 10 * math.log10(bg[50, 55]) == pytest.approx(-24.0, abs=1e-6)
    assert 10 * math.log10(bg[50, 8]) == pytest.approx(-24.0, abs=1e-6)


# ---------------------------------------------------------------- end-to-end
def test_tanker_detected(tmp_path):
    lat, lon = offset(*CENTER, 45, 600)
    tif = make_scene(tmp_path, ships=[dict(lat=lat, lon=lon, length_m=220, width_m=40, heading_deg=30)])
    dets, _, _ = run(tmp_path, tif)
    assert len(dets) == 1
    t = dets[0]
    assert dist_m(t.lat, t.lon, lat, lon) < 15
    assert t.est_length_m >= 120
    assert 200 <= t.est_length_m <= 245
    assert 30 <= t.est_width_m <= 60
    assert abs(t.est_heading_deg - 30) < 5
    assert t.vh_peak_db == pytest.approx(0.0, abs=0.01)
    assert t.vv_peak_db == pytest.approx(5.0, abs=0.01)
    assert t.cfar_ratio_db > 15
    assert t.pass_ts_utc == "2026-11-27T22:45:12Z"
    assert not t.touches_edge
    assert t.possible_merged_pair is False


def test_small_boat_rejected(tmp_path):
    lat, lon = offset(*CENTER, 200, 800)
    tif = make_scene(tmp_path, ships=[dict(lat=lat, lon=lon, length_m=50, width_m=12, heading_deg=100)])
    dets, _, _ = run(tmp_path, tif)
    assert dets == []
    # it IS a CFAR hit; only the 120 m rule drops it
    dets0, _, _ = run(tmp_path, tif, min_length_m=0)
    near = [x for x in dets0 if dist_m(x.lat, x.lon, lat, lon) < 15]
    assert len(near) == 1 and 40 <= near[0].est_length_m < 120
    # anything else is a 1-2 px clutter speckle (expected at Pfa 1e-6)
    assert all(x.pixel_count <= 2 for x in dets0 if x is not near[0])


def test_masked_object_ignored_but_anchorage_not(tmp_path):
    plat = offset(*CENTER, 300, 900)
    tank = offset(*CENTER, 120, 900)
    tif = make_scene(tmp_path, ships=[
        dict(lat=plat[0], lon=plat[1], length_m=250, width_m=60, heading_deg=0),
        dict(lat=tank[0], lon=tank[1], length_m=220, width_m=40, heading_deg=75),
    ])
    md = tmp_path / "masks"
    md.mkdir()
    poly = m.buffer_metric(Point(plat[1], plat[0]), 250.0)
    (md / m.MANUAL_FILE).write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {}, "geometry": poly.__geo_interface__}]}))
    anch = m.buffer_metric(Point(tank[1], tank[0]), 400.0)
    (md / m.ANCHORAGES_FILE).write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {}, "geometry": anch.__geo_interface__}]}))

    dets, _, _ = run(tmp_path, tif, mask_dir=md)
    assert len(dets) == 1
    assert dist_m(dets[0].lat, dets[0].lon, *tank) < 15   # anchorage ship kept
    # control: without the manual mask the platform-size object IS detected
    (md / m.MANUAL_FILE).unlink()
    assert len(run(tmp_path, tif, mask_dir=md)[0]) == 2


def test_pure_clutter_zero(tmp_path):
    for seed in (1, 2, 3):
        tif = make_scene(tmp_path / str(seed), seed=seed)
        dets, pq_path, gj_path = run(tmp_path / str(seed), tif)
        assert dets == []
        assert pq.read_table(pq_path).num_rows == 0
        assert json.loads(gj_path.read_text())["features"] == []


def test_nodata_border_does_not_fire(tmp_path):
    lat, lon = offset(*CENTER, 90, 1200)
    tif = make_scene(tmp_path, nodata_cols=150,
                     ships=[dict(lat=lat, lon=lon, length_m=220, width_m=40, heading_deg=0)])
    dets, _, _ = run(tmp_path, tif)
    assert len(dets) == 1 and dist_m(dets[0].lat, dets[0].lon, lat, lon) < 15


def test_outputs_naming_and_schema(tmp_path):
    lat, lon = offset(*CENTER, 45, 600)
    tif = make_scene(tmp_path, ships=[dict(lat=lat, lon=lon, length_m=220, width_m=40, heading_deg=30)])
    dets, pq_path, gj_path = run(tmp_path, tif)
    stem = "s1_grd_20261127T224512Z_ASC_lat1.8500_lon104.7500_5km_vh_vv"
    assert tif.stem == stem
    assert pq_path == tmp_path / "outputs" / "sar" / f"detections_{stem}.parquet"
    assert gj_path == tmp_path / "outputs" / "sar" / f"detections_{stem}.geojson"
    assert d.output_paths(tif) == (d.DEFAULT_OUT_DIR / f"detections_{stem}.parquet",
                                   d.DEFAULT_OUT_DIR / f"detections_{stem}.geojson")

    tbl = pq.read_table(pq_path)
    required = ["detection_id", "pass_ts_utc", "lat", "lon", "h3_r7", "est_length_m", "est_width_m",
                "est_heading_deg", "vh_peak_db", "vv_peak_db", "pixel_count", "chip_path",
                "possible_merged_pair"]
    for c in required:
        assert c in tbl.column_names
    assert tbl.schema == d._schema().with_metadata(tbl.schema.metadata)
    row = tbl.to_pylist()[0]
    import h3
    assert row["h3_r7"] == h3.latlng_to_cell(row["lat"], row["lon"], 7)
    assert h3.get_resolution(row["h3_r7"]) == 7
    assert row["chip_path"].endswith(f"data/sar/2026-11-27/{stem}.tif")
    assert not row["chip_path"].startswith("/")
    assert 0 <= row["est_heading_deg"] < 180
    assert row["detection_id"] == d.detection_id(row["pass_ts_utc"], row["lat"], row["lon"])
    assert row["detection_id"].startswith("s1d_20261127T224512Z_")
    assert tbl.schema.field("possible_merged_pair").type == pa.bool_()
    assert row["possible_merged_pair"] is False
    meta = json.loads(tbl.schema.metadata[b"drk_vssl"])
    assert meta["cfar"]["censored"] is True and meta["merged_width_m"] == 90.0
    assert meta["cfar"]["domain"] == "linear_power" and meta["min_length_m"] == 120.0

    gj = json.loads(gj_path.read_text())
    assert gj["type"] == "FeatureCollection" and len(gj["features"]) == 1
    f0 = gj["features"][0]
    assert f0["geometry"] == {"type": "Point", "coordinates": [row["lon"], row["lat"]]}
    assert set(f0["properties"]) == set(tbl.column_names)
    assert f0["id"] == row["detection_id"]


def test_detection_id_deterministic():
    a = d.detection_id("2026-11-27T22:45:12Z", 1.851234, 104.751234)
    assert a == d.detection_id("2026-11-27T22:45:12Z", 1.851234, 104.751234)
    assert a != d.detection_id("2026-11-27T22:45:12Z", 1.861234, 104.751234)


def test_cli_and_min_length_override(tmp_path, capsys):
    lat, lon = offset(*CENTER, 200, 800)
    tif = make_scene(tmp_path, ships=[dict(lat=lat, lon=lon, length_m=50, width_m=12, heading_deg=100)])
    args = [str(tif), "--mask-dir", str(tmp_path / "masks"), "--out-dir", str(tmp_path / "o")]
    assert d.main(args) == 0
    assert "0 detection(s) >= 120 m" in capsys.readouterr().out
    assert d.main(args + ["--min-length-m", "30"]) == 0
    out = capsys.readouterr().out
    assert "1 detection(s) >= 30 m" in out and "detection_id" in out  # speckle < 30 m


def test_cli_bad_input(tmp_path):
    assert d.main([str(tmp_path / "nope.tif"), "--out-dir", str(tmp_path)]) == 1


# ---------------------------------------------------------------- crowded anchorage
def test_censor_cleans_ring_vectorized():
    vh = np.full((121, 121), -24.0)
    vh[60:62, 85:88] = 18.0                  # bright neighbour in the ring of (60, 60)
    excl = np.zeros_like(vh, dtype=bool)
    _, bg_plain = d.ca_cfar(vh, excl, 20, 40, alpha=5.0, censor=False)
    _, bg_cens, cens = d.ca_cfar(vh, excl, 20, 40, alpha=5.0, censor=True, return_censored=True)
    assert 10 * math.log10(bg_plain[60, 60]) > -20          # inflated
    assert 10 * math.log10(bg_cens[60, 60]) == pytest.approx(-24.0, abs=1e-6)
    assert cens[60:62, 85:88].all()


def test_neighbour_tankers_250m_both_detected(tmp_path):
    # B is ~18 dB brighter than A, 250 m east: B sits in A's 200-400 m ring.
    a = offset(*CENTER, 270, 125)
    b = offset(*CENTER, 90, 125)
    tif = make_scene(tmp_path, ships=[
        dict(lat=a[0], lon=a[1], length_m=220, width_m=40, heading_deg=0, vh_db=0.0, vv_db=5.0),
        dict(lat=b[0], lon=b[1], length_m=220, width_m=40, heading_deg=0, vh_db=18.0, vv_db=19.0),
    ])
    # control: plain CA-CFAR loses the dimmer tanker A
    plain, _, _ = run(tmp_path, tif, censor=False)
    assert not any(dist_m(x.lat, x.lon, *a) < 30 and x.est_length_m >= 120 for x in plain)

    dets, _, _ = run(tmp_path, tif)  # censored = default
    big = [x for x in dets if x.est_length_m >= 120]
    assert len(big) == 2
    assert min(dist_m(x.lat, x.lon, *a) for x in big) < 15
    assert min(dist_m(x.lat, x.lon, *b) for x in big) < 15
    assert all(200 <= x.est_length_m <= 245 for x in big)
    assert not any(x.possible_merged_pair for x in big)


def test_sts_pair_side_by_side_flagged(tmp_path):
    lat, lon = offset(*CENTER, 0, 700)
    tif = make_scene(tmp_path, ships=[dict(lat=lat, lon=lon, length_m=220, width_m=110, heading_deg=60)])
    dets, pq_path, _ = run(tmp_path, tif)
    assert len(dets) == 1
    t = dets[0]
    assert dist_m(t.lat, t.lon, lat, lon) < 15
    assert t.est_length_m >= 120 and t.est_width_m >= 90
    assert t.possible_merged_pair is True
    assert pq.read_table(pq_path).column("possible_merged_pair").to_pylist() == [True]
    # threshold is configurable
    dets2, _, _ = run(tmp_path, tif, merged_width_m=150.0)
    assert dets2[0].possible_merged_pair is False


def test_cli_no_censor_and_merged_width_flags(tmp_path, capsys):
    lat, lon = offset(*CENTER, 0, 700)
    tif = make_scene(tmp_path, ships=[dict(lat=lat, lon=lon, length_m=220, width_m=110, heading_deg=60)])
    base = [str(tif), "--mask-dir", str(tmp_path / "masks"), "--out-dir", str(tmp_path / "o")]
    assert d.main(base + ["--no-censor", "--merged-width-m", "200"]) == 0
    out_pq = tmp_path / "o" / f"detections_{tif.stem}.parquet"
    md = json.loads(pq.read_table(out_pq).schema.metadata[b"drk_vssl"])
    assert md["cfar"]["censored"] is False and md["merged_width_m"] == 200.0
    assert pq.read_table(out_pq).column("possible_merged_pair").to_pylist() == [False]
