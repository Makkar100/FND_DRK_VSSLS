"""Offline tests for build_anchorages_phase3.py. No network: OSM + AIS are synthetic."""
import hashlib
import json
import shutil
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from pyproj import Geod
from shapely.geometry import Point, box, shape

import build_anchorages_phase3 as b
import masks_phase2a as m

GEOD = Geod(ellps="WGS84")
REPO_MASKS = Path(__file__).resolve().parents[1] / "masks"


@pytest.fixture(autouse=True)
def no_real_http(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("real HTTP attempted")
    monkeypatch.setattr(requests.Session, "request", boom)


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------
OPL_FC = {"type": "FeatureCollection", "features": [
    {"type": "Feature", "properties": {"zone_id": "sg_changi_small_craft", "counts_as_drift": True},
     "geometry": {"type": "Polygon", "coordinates": [[[104.0, 1.265], [104.03, 1.265], [104.03, 1.318],
                                                       [104.0, 1.318], [104.0, 1.265]]]}},
    {"type": "Feature", "properties": {"zone_id": "opl_east_tg_penyusop", "counts_as_drift": False},
     "geometry": {"type": "Polygon", "coordinates": [[[104.3, 1.345], [104.4, 1.345], [104.4, 1.42],
                                                       [104.3, 1.42], [104.3, 1.345]]]}},
    {"type": "Feature", "properties": {"zone_id": "opl_east_main", "counts_as_drift": False},
     "geometry": {"type": "Polygon", "coordinates": [[[104.45, 1.36], [104.8, 1.36], [104.8, 1.55],
                                                       [104.45, 1.55], [104.45, 1.36]]]}},
]}


@pytest.fixture
def opl_file(tmp_path):
    p = tmp_path / "masks" / "anchorages.geojson"
    p.parent.mkdir(parents=True)
    p.write_text(json.dumps(OPL_FC))
    return p


def ring(lon0, lat0, dlon, dlat):
    return [{"lat": lat0, "lon": lon0}, {"lat": lat0, "lon": lon0 + dlon},
            {"lat": lat0 + dlat, "lon": lon0 + dlon}, {"lat": lat0 + dlat, "lon": lon0},
            {"lat": lat0, "lon": lon0}]


OVERPASS = {"elements": [
    # closed way anchorage, open water (no OPL)
    {"type": "way", "id": 11, "tags": {"seamark:type": "anchorage", "seamark:name": "Test Anch"},
     "geometry": ring(105.00, 2.00, 0.02, 0.02)},
    # harbour multipolygon relation with a hole
    {"type": "relation", "id": 12, "tags": {"seamark:type": "harbour", "type": "multipolygon"},
     "members": [{"type": "way", "role": "outer", "geometry": ring(104.10, 1.45, 0.04, 0.04)},
                 {"type": "way", "role": "inner", "geometry": ring(104.11, 1.46, 0.01, 0.01)}]},
    # anchorage overlapping opl_east_main -> must NOT suppress
    {"type": "way", "id": 13, "tags": {"seamark:type": "anchorage"},
     "geometry": ring(104.78, 1.50, 0.05, 0.03)},
    # berth as an open line -> buffered
    {"type": "way", "id": 14, "tags": {"seamark:type": "berth"},
     "geometry": [{"lat": 1.47, "lon": 104.20}, {"lat": 1.471, "lon": 104.202}]},
    # wrong tag -> ignored
    {"type": "way", "id": 15, "tags": {"seamark:type": "buoy_lateral"}, "geometry": ring(104.9, 1.9, 0.01, 0.01)},
    # outside AOI -> dropped
    {"type": "way", "id": 16, "tags": {"seamark:type": "anchorage"}, "geometry": ring(103.70, 1.25, 0.02, 0.02)},
    # duplicate id -> deduped
    {"type": "way", "id": 11, "tags": {"seamark:type": "anchorage"}, "geometry": ring(105.00, 2.00, 0.02, 0.02)},
]}


def scatter(lon, lat, n, radius_m, rng):
    az = rng.uniform(0, 360, n)
    d = rng.uniform(0, radius_m, n)
    lo, la, _ = GEOD.fwd(np.full(n, lon), np.full(n, lat), az, d)
    return lo, la


def make_rows(mmsi, lon, lat, n, radius_m, rng, t0, days, sog=0.1, nav=1):
    lo, la = scatter(lon, lat, n, radius_m, rng)
    ts = [t0 + pd.Timedelta(days=float(d)) for d in np.linspace(0, days, n, endpoint=False)]
    return pd.DataFrame({"ts_utc": ts, "mmsi": mmsi, "lat": la, "lon": lo, "sog_kn": sog,
                         "cog_deg": 0.0, "true_heading": None, "nav_status": nav, "h3_r7": None})


T0 = pd.Timestamp("2026-10-20T00:00:00Z")
ANCH = (105.10, 2.10)        # open-water anchorage, outside OSM + OPL
OPL_ANCH = (104.60, 1.45)    # inside opl_east_main
SOLO = (105.30, 2.40)        # one ship only
MOVING = (104.95, 1.80)      # many ships, but moving / not at anchor


def ais_frame(days=35, seed=1):
    rng = np.random.default_rng(seed)
    parts = []
    for k in range(4):
        parts.append(make_rows(563000100 + k, *ANCH, 40, 400, rng, T0, days))
        parts.append(make_rows(563000200 + k, *OPL_ANCH, 40, 400, rng, T0, days))
    parts.append(make_rows(563000300, *SOLO, 80, 400, rng, T0, days))
    for k in range(5):  # moving fast with nav_status 1
        parts.append(make_rows(563000400 + k, *MOVING, 40, 400, rng, T0, days, sog=0.5))
    for k in range(5):  # slow but under way (nav_status 0)
        parts.append(make_rows(563000500 + k, *MOVING, 40, 400, rng, T0, days, sog=0.1, nav=0))
    for k in range(5):  # slow, at anchor flag missing
        parts.append(make_rows(563000600 + k, *MOVING, 40, 400, rng, T0, days, sog=0.1, nav=None))
    # outside AOI anchor cluster -> ignored
    for k in range(4):
        parts.append(make_rows(563000700 + k, 103.80, 1.25, 40, 400, rng, T0, days))
    return pd.concat(parts, ignore_index=True)


def write_ais(root: Path, df: pd.DataFrame) -> Path:
    base = root / "ais_positions"
    df = df.copy()
    df["date"] = pd.to_datetime(df["ts_utc"], utc=True).dt.strftime("%Y-%m-%d")
    for d, grp in df.groupby("date"):
        p = base / f"date={d}" / "ais_positions.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        g = grp.drop(columns="date").copy()
        g["nav_status"] = g["nav_status"].astype("Int32")
        pq.write_table(pa.Table.from_pandas(g, preserve_index=False), p, compression="zstd")
    return root


@pytest.fixture
def ais_dir(tmp_path):
    return write_ais(tmp_path / "ais", ais_frame())


def contains(feat, lon, lat):
    return shape(feat["geometry"]).contains(Point(lon, lat))


# --------------------------------------------------------------------------
# Overpass query
# --------------------------------------------------------------------------
def test_overpass_bbox_order_is_south_west_north_east():
    assert b.overpass_bbox() == "1.2000,104.0000,2.6000,105.5000"


def test_overpass_query_tags_and_types():
    q = b.build_overpass_query()
    assert q.startswith("[out:json]")
    assert "out geom;" in q
    for t in ("anchorage", "anchor_berth", "harbour", "berth"):
        assert f'way["seamark:type"="{t}"](1.2000,104.0000,2.6000,105.5000);' in q
        assert f'relation["seamark:type"="{t}"](1.2000,104.0000,2.6000,105.5000);' in q
    assert "node[" not in q


def test_print_query_cli_no_network(capsys):
    assert b.main(["--print-query"]) == 0
    assert "1.2000,104.0000,2.6000,105.5000" in capsys.readouterr().out


def test_fetch_overpass_uses_injected_session():
    class Resp:
        status_code = 200
        def json(self):
            return OVERPASS

    class Sess:
        def post(self, url, data, headers, timeout):
            self.url, self.data = url, data
            return Resp()

    s = Sess()
    assert b.fetch_overpass(b.build_overpass_query(), s) is OVERPASS
    assert s.url == b.OVERPASS_URL and "seamark:type" in s.data["data"]


def test_fetch_overpass_http_error():
    class Resp:
        status_code = 429
        text = "busy"

    class Sess:
        def post(self, *a, **k):
            return Resp()

    with pytest.raises(b.AnchorageError, match="429"):
        b.fetch_overpass("q", Sess())


# --------------------------------------------------------------------------
# OSM parsing
# --------------------------------------------------------------------------
def test_parse_overpass_polygons():
    items, st = b.parse_osm_anchorages(OVERPASS)
    ids = {i["osm_id"]: i for i in items}
    assert set(ids) == {"way/11", "relation/12", "way/13", "way/14"}
    assert st["osm_duplicates"] == 1 and st["osm_outside_aoi"] == 1 and st["osm_skipped_type"] == 1
    for it in items:
        assert it["geometry"].geom_type in ("Polygon", "MultiPolygon")
        assert it["geometry"].is_valid and not it["geometry"].is_empty
    assert ids["way/11"]["name"] == "Test Anch" and ids["way/11"]["seamark_type"] == "anchorage"
    assert ids["way/11"]["geometry_origin"] == "polygon"
    rel = ids["relation/12"]["geometry"]
    assert rel.contains(Point(104.135, 1.485)) and not rel.contains(Point(104.115, 1.465))  # hole
    assert ids["way/14"]["geometry_origin"] == "buffered_line"
    assert ids["way/14"]["seamark_type"] == "berth"


def test_parse_skips_open_ways_when_buffer_zero():
    items, st = b.parse_osm_anchorages(OVERPASS, point_buffer_m=0)
    assert "way/14" not in {i["osm_id"] for i in items}
    assert st["osm_skipped_geometry"] == 1


def test_parse_geojson_input_with_node_buffer():
    gj = {"type": "FeatureCollection", "features": [
        {"type": "Feature", "id": "node/99", "properties": {"seamark:type": "anchor_berth"},
         "geometry": {"type": "Point", "coordinates": [105.2, 2.2]}},
        {"type": "Feature", "properties": {"@id": "way/98", "tags": {"seamark:type": "harbour"}},
         "geometry": {"type": "Polygon", "coordinates": [[[104.5, 2.0], [104.52, 2.0], [104.52, 2.02],
                                                          [104.5, 2.02], [104.5, 2.0]]]}},
    ]}
    items, _ = b.parse_osm_anchorages(gj, point_buffer_m=150)
    by = {i["osm_id"]: i for i in items}
    assert by["node/99"]["geometry_origin"] == "buffered_node"
    r = [GEOD.inv(105.2, 2.2, x, y)[2] for x, y in by["node/99"]["geometry"].exterior.coords]
    assert min(r) == pytest.approx(150, abs=2) and max(r) == pytest.approx(150, abs=2)
    assert by["way/98"]["seamark_type"] == "harbour"


def test_parse_rejects_garbage():
    with pytest.raises(b.AnchorageError):
        b.parse_osm_anchorages({"foo": 1})


# --------------------------------------------------------------------------
# DBSCAN
# --------------------------------------------------------------------------
def test_dbscan_basic():
    rng = np.random.default_rng(0)
    a = rng.normal([0, 0], 30, (20, 2))
    c = rng.normal([5000, 5000], 30, (20, 2))
    noise = np.array([[20000, 0], [0, 20000]])
    lab = b.dbscan(np.vstack([a, c, noise]), eps=200, min_samples=5)
    assert set(lab[:20]) == {0} and set(lab[20:40]) == {1}
    assert list(lab[40:]) == [-1, -1]


def test_dbscan_border_point_joins_cluster():
    xy = np.array([[0, 0], [10, 0], [0, 10], [10, 10], [5, 5], [105, 5]], float)
    lab = b.dbscan(xy, eps=100, min_samples=5)
    assert (lab == 0).all()


def test_dbscan_empty_and_no_core():
    assert len(b.dbscan(np.empty((0, 2)), 100, 5)) == 0
    assert (b.dbscan(np.array([[0, 0], [1, 1]]), 100, 5) == -1).all()


def test_filter_at_anchor_is_strict():
    df = pd.DataFrame({"mmsi": [1, 2, 3, 4, 5, 6], "nav_status": [1, 1, 0, None, 1, 1],
                       "sog_kn": [0.49, 0.5, 0.1, 0.1, None, 0.0],
                       "lat": 1.5, "lon": 104.5, "ts_utc": T0})
    assert sorted(b.filter_at_anchor(df)["mmsi"]) == [1, 6]


# --------------------------------------------------------------------------
# Empirical source on synthetic parquet
# --------------------------------------------------------------------------
def test_empirical_clusters(ais_dir):
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)  # 35 days -> no coverage warning
        items, st = b.build_empirical(ais_dir)
    assert st["ais_days_covered"] >= 30
    assert len(items) == 2, st
    assert st["clusters_rejected_min_mmsi"] == 1          # the solo ship
    ids = [i["zone_id"] for i in items]
    assert ids == ["emp_dbscan_001", "emp_dbscan_002"]    # deterministic south->north
    anch = [i for i in items if i["geometry"].contains(Point(*ANCH))]
    opl = [i for i in items if i["geometry"].contains(Point(*OPL_ANCH))]
    assert len(anch) == 1 and len(opl) == 1
    assert anch[0]["unique_mmsi"] == 4
    for it in items:
        g = it["geometry"]
        assert g.geom_type == "Polygon" and g.is_valid
        assert not g.contains(Point(*SOLO)) and not g.contains(Point(*MOVING))
        # hull of 400 m scatter + 300 m buffer: every vertex within ~700 m+ of centre
        c = g.centroid
        r = [GEOD.inv(c.x, c.y, x, y)[2] for x, y in g.exterior.coords]
        assert 300 < min(r) and max(r) < 800


def test_empirical_ignores_moving_and_not_at_anchor(tmp_path):
    rng = np.random.default_rng(3)
    parts = [make_rows(1000 + k, *MOVING, 50, 300, rng, T0, 35, sog=3.0) for k in range(5)]
    parts += [make_rows(2000 + k, *MOVING, 50, 300, rng, T0, 35, nav=5) for k in range(5)]
    d = write_ais(tmp_path / "ais", pd.concat(parts, ignore_index=True))
    items, st = b.build_empirical(d)
    assert items == [] and st["ais_rows_at_anchor"] == 0


def test_single_mmsi_noise_rejected_even_when_dense(tmp_path):
    rng = np.random.default_rng(4)
    d = write_ais(tmp_path / "ais", make_rows(7, *SOLO, 500, 300, rng, T0, 35))
    items, st = b.build_empirical(d)
    assert items == [] and st["dbscan_clusters"] == 1 and st["clusters_rejected_min_mmsi"] == 1
    items2, _ = b.build_empirical(d, min_mmsi=1)
    assert len(items2) == 1


def test_short_coverage_warns_not_crashes(tmp_path):
    d = write_ais(tmp_path / "ais", ais_frame(days=3))
    with pytest.warns(UserWarning, match="only 3 day"):
        items, st = b.build_empirical(d)
    assert st["ais_days_covered"] == 3 and len(items) == 2


def test_window_keeps_last_n_days(tmp_path):
    df = ais_frame(days=60)
    d = write_ais(tmp_path / "ais", df)
    _, st = b.build_empirical(d, window_days=30)
    assert st["ais_days_covered"] in (30, 31)
    assert st["ais_last_ts_utc"] >= "2026-12-18"


def test_no_ais_files_warns(tmp_path):
    with pytest.warns(UserWarning, match="no ais_positions"):
        items, st = b.build_empirical(tmp_path / "missing")
    assert items == [] and st["ais_days_covered"] == 0


# --------------------------------------------------------------------------
# OPL rule
# --------------------------------------------------------------------------
def test_load_opl_zones(opl_file):
    z = b.load_opl_zones(opl_file)
    assert set(z) == {"opl_east_main", "opl_east_tg_penyusop"}


def test_load_opl_zones_missing_is_hard_error(tmp_path):
    p = tmp_path / "a.geojson"
    p.write_text(json.dumps({"type": "FeatureCollection", "features": OPL_FC["features"][:2]}))
    with pytest.raises(b.AnchorageError, match="opl_east_main"):
        b.load_opl_zones(p)
    with pytest.raises(b.AnchorageError):
        b.load_opl_zones(tmp_path / "nope.geojson")


def test_opl_rule_flags(opl_file):
    z = b.load_opl_zones(opl_file)
    inside = b.apply_opl_rule({}, box(104.5, 1.4, 104.6, 1.5), z)
    assert inside["is_opl_zone"] is True and inside["suppress_open_water_alerts"] is False
    assert inside["opl_zone_ids"] == ["opl_east_main"]
    partial = b.apply_opl_rule({}, box(104.79, 1.54, 104.9, 1.6), z)
    assert partial["is_opl_zone"] is True and partial["suppress_open_water_alerts"] is False
    harbour = b.apply_opl_rule({}, box(104.0, 1.42, 104.05, 1.47), z)
    assert harbour["is_opl_zone"] is False and harbour["suppress_open_water_alerts"] is True
    touching = b.apply_opl_rule({}, box(104.8, 1.40, 104.9, 1.45), z)  # shares an edge only
    assert touching["is_opl_zone"] is False


def test_real_repo_anchorages_has_opl_zones():
    p = REPO_MASKS / "anchorages.geojson"
    if not p.is_file():
        pytest.skip("repo masks/anchorages.geojson not present")
    assert set(b.load_opl_zones(p)) == set(b.OPL_ZONE_IDS)


# --------------------------------------------------------------------------
# Merge + write
# --------------------------------------------------------------------------
def test_merge_and_write(tmp_path, opl_file, ais_dir):
    fc = b.build(OVERPASS, ais_dir, opl_file, osm_source="test")
    out = b.write_geojson(tmp_path / "masks" / "anchorages_phase3.geojson", fc)
    data = json.loads(out.read_text())
    assert data["type"] == "FeatureCollection"
    feats = data["features"]
    ids = [f["properties"]["zone_id"] for f in feats]
    assert len(ids) == len(set(ids))
    assert ids[:2] == ["opl_east_main", "opl_east_tg_penyusop"]
    for f in feats:
        p = f["properties"]
        g = shape(f["geometry"])
        assert g.is_valid and g.geom_type in ("Polygon", "MultiPolygon") and g.area > 0
        assert isinstance(p["suppress_open_water_alerts"], bool)
        assert isinstance(p["is_opl_zone"], bool)
        assert p["suppress_open_water_alerts"] is (not p["is_opl_zone"])
        assert p["use"] == "ais_loitering_proximity_only" and p["sar_masking_allowed"] is False
    by = {f["properties"]["zone_id"]: f["properties"] for f in feats}
    assert by["osm_way_11"]["suppress_open_water_alerts"] is True
    assert by["osm_relation_12"]["suppress_open_water_alerts"] is True
    assert by["osm_way_13"]["is_opl_zone"] is True
    assert by["osm_way_13"]["suppress_open_water_alerts"] is False
    emp = [f for f in feats if f["properties"]["source"] == "ais_dbscan"]
    assert len(emp) == 2
    opl_emp = [f for f in emp if contains(f, *OPL_ANCH)][0]["properties"]
    assert opl_emp["is_opl_zone"] is True and opl_emp["suppress_open_water_alerts"] is False
    open_emp = [f for f in emp if contains(f, *ANCH)][0]["properties"]
    assert open_emp["suppress_open_water_alerts"] is True and open_emp["unique_mmsi"] == 4
    meta = data["drk_vssl"]
    assert meta["sar_masking_allowed"] is False and "NEVER" in meta["purpose"]
    assert meta["ais_days_covered"] >= 30 and meta["ais_days_ok"] is True
    assert meta["crs"] == "EPSG:4326" and meta["metric_crs"] == "EPSG:32648"
    assert not (out.parent / (out.name + ".part")).exists()


def test_merge_drops_empirical_duplicate_of_osm(opl_file):
    z = b.load_opl_zones(opl_file)
    osm = [{"zone_id": "osm_way_1", "osm_id": "way/1", "seamark_type": "anchorage", "name": None,
            "geometry_origin": "polygon", "geometry": box(105.0, 2.0, 105.1, 2.1)}]
    emp = [{"zone_id": "emp_dbscan_001", "geometry": box(105.02, 2.02, 105.05, 2.05),
            "unique_mmsi": 3, "n_points": 9, "n_pings": 9, "first_ts_utc": "x", "last_ts_utc": "y"},
           {"zone_id": "emp_dbscan_002", "geometry": box(105.09, 2.09, 105.2, 2.2),
            "unique_mmsi": 3, "n_points": 9, "n_pings": 9, "first_ts_utc": "x", "last_ts_utc": "y"}]
    feats, st = b.merge_layers(osm, emp, z)
    ids = [f["properties"]["zone_id"] for f in feats]
    assert "emp_dbscan_001" not in ids and "emp_dbscan_002" in ids
    assert st["empirical_dropped_dup_osm"] == 1
    partial = [f for f in feats if f["properties"]["zone_id"] == "emp_dbscan_002"][0]
    assert partial["properties"]["overlaps_zone_ids"] == ["osm_way_1"]


def test_build_is_reproducible(opl_file, ais_dir):
    a = b.build(OVERPASS, ais_dir, opl_file)
    c = b.build(OVERPASS, ais_dir, opl_file)
    a["drk_vssl"].pop("generated_utc"), c["drk_vssl"].pop("generated_utc")
    assert json.dumps(a, sort_keys=True) == json.dumps(c, sort_keys=True)


# --------------------------------------------------------------------------
# Safety boundary
# --------------------------------------------------------------------------
@pytest.mark.parametrize("name", ["anchorages.geojson", "manual_infra_mask.geojson",
                                  "osm_coast_ports.geojson", "gfw_offshore_infra.geojson"])
def test_refuses_protected_outputs(tmp_path, name):
    with pytest.raises(b.AnchorageError, match="protected"):
        b.write_geojson(tmp_path / name, {"type": "FeatureCollection", "features": []})


def test_default_out_path():
    assert b.DEFAULT_OUT.name == "anchorages_phase3.geojson"
    assert b.DEFAULT_OUT.parent.name == "masks"


def test_phase3_layer_never_in_sar_exclusion_mask():
    assert "anchorages_phase3.geojson" not in m.EXCLUSION_LAYERS
    assert b.DEFAULT_OUT.name not in m.EXCLUSION_LAYERS


def _digest(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def test_cli_offline_end_to_end_leaves_v0_masks_untouched(tmp_path, ais_dir, capsys):
    masks = tmp_path / "masks"
    masks.mkdir()
    src = REPO_MASKS / "anchorages.geojson"
    v0 = masks / "anchorages.geojson"
    if src.is_file():
        shutil.copy(src, v0)
    else:
        v0.write_text(json.dumps(OPL_FC))
    manual = masks / "manual_infra_mask.geojson"
    manual.write_text(json.dumps({"type": "FeatureCollection", "features": []}))
    before = (_digest(v0), _digest(manual))
    osm = tmp_path / "overpass.json"
    osm.write_text(json.dumps(OVERPASS))
    out = masks / "anchorages_phase3.geojson"
    rc = b.main(["--osm-file", str(osm), "--ais-dir", str(ais_dir), "--opl-file", str(v0),
                 "--out", str(out)])
    assert rc == 0
    assert "Never a SAR mask" in capsys.readouterr().out
    assert (_digest(v0), _digest(manual)) == before
    data = json.loads(out.read_text())
    assert data["drk_vssl"]["osm_source"].startswith("file:overpass.json sha256=")
    assert all("suppress_open_water_alerts" in f["properties"] for f in data["features"])


def test_cli_refuses_protected_out(tmp_path, opl_file, capsys):
    rc = b.main(["--no-ais", "--opl-file", str(opl_file), "--out", str(opl_file)])
    assert rc == 2
    assert "protected" in capsys.readouterr().err
    assert json.loads(opl_file.read_text()) == OPL_FC


def test_cli_without_osm_source_warns(tmp_path, opl_file):
    with pytest.warns(UserWarning, match="no OSM source"):
        rc = b.main(["--no-ais", "--opl-file", str(opl_file), "--out", str(tmp_path / "o.geojson")])
    assert rc == 0
    data = json.loads((tmp_path / "o.geojson").read_text())
    assert [f["properties"]["zone_id"] for f in data["features"]] == ["opl_east_main", "opl_east_tg_penyusop"]
    assert all(f["properties"]["suppress_open_water_alerts"] is False for f in data["features"])


def test_cli_missing_osm_file_errors(tmp_path, opl_file):
    rc = b.main(["--osm-file", str(tmp_path / "nope.json"), "--no-ais", "--opl-file", str(opl_file),
                 "--out", str(tmp_path / "o.geojson")])
    assert rc == 2
