"""Offline tests for masks_phase2a.py. No network: Overpass/GFW data are synthetic."""
import json
import warnings
from pathlib import Path

import numpy as np
import pytest
import requests
from pyproj import Geod
from rasterio.transform import from_bounds
from shapely.geometry import Point, box, shape

import fetch_sar_phase2a as sar
import masks_phase2a as m

GEOD = Geod(ellps="WGS84")


@pytest.fixture(autouse=True)
def no_real_http(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("real HTTP attempted")
    monkeypatch.setattr(requests.Session, "request", boom)


def geod_m(lon1, lat1, lon2, lat2):
    return GEOD.inv(lon1, lat1, lon2, lat2)[2]


def offset(lon, lat, az_deg, dist_m):
    lo, la, _ = GEOD.fwd(lon, lat, az_deg, dist_m)
    return lo, la


def ring_dists(geom, lon, lat):
    return [geod_m(lon, lat, x, y) for x, y in geom.exterior.coords]


def g(lonlat):
    return [{"lat": la, "lon": lo} for lo, la in lonlat]


# Synthetic Overpass `out geom` response
COAST_W_E = [(103.80, 1.50), (104.50, 1.50), (105.70, 1.50)]  # land on LEFT = north
ISLAND_CCW = [(105.20, 1.30), (105.22, 1.30), (105.22, 1.32), (105.20, 1.32), (105.20, 1.30)]
PIER = [(104.60, 1.48), (104.60, 1.47)]
BREAKWATER_CLOSED = [(104.70, 1.48), (104.701, 1.48), (104.701, 1.481), (104.70, 1.481), (104.70, 1.48)]
PORT_OUTER = [(104.80, 1.51), (104.82, 1.51), (104.82, 1.53), (104.80, 1.53), (104.80, 1.51)]
BUOY = (104.90, 1.40)

OVERPASS = {"elements": [
    {"type": "way", "id": 1, "tags": {"natural": "coastline"}, "geometry": g(COAST_W_E)},
    {"type": "way", "id": 2, "tags": {"natural": "coastline"}, "geometry": g(ISLAND_CCW)},
    {"type": "way", "id": 3, "tags": {"man_made": "pier"}, "geometry": g(PIER)},
    {"type": "way", "id": 4, "tags": {"man_made": "breakwater"}, "geometry": g(BREAKWATER_CLOSED)},
    {"type": "relation", "id": 5, "tags": {"landuse": "port", "type": "multipolygon"},
     "members": [{"type": "way", "ref": 50, "role": "outer", "geometry": g(PORT_OUTER)}]},
    {"type": "node", "id": 6, "lat": BUOY[1], "lon": BUOY[0], "tags": {"seamark:type": "buoy_lateral"}},
    {"type": "node", "id": 7, "lat": 1.4, "lon": 104.1, "tags": {"amenity": "cafe"}},  # ignored
]}


# ---------------------------------------------------------------- Overpass
def test_overpass_query_padded_bbox_and_tags():
    q = m.build_overpass_query()
    assert "(1.1500,103.9500,2.6500,105.5500)" in q  # s,w,n,e with 0.05 pad
    for frag in ['"natural"="coastline"', '"landuse"="port"', '"man_made"="breakwater"',
                 '"man_made"="pier"', '"seamark:type"~"^buoy_"', "[out:json]", "out geom;"]:
        assert frag in q


def test_parse_overpass_types():
    items = m.parse_overpass(OVERPASS)
    got = {(i["osm_id"], i["feature_type"], i["geometry"].geom_type) for i in items}
    assert got == {
        ("way/1", "coastline", "LineString"),
        ("way/2", "coastline", "LineString"),
        ("way/3", "pier", "LineString"),
        ("way/4", "breakwater", "Polygon"),
        ("relation/5", "port", "Polygon"),
        ("node/6", "buoy", "Point"),
    }


def test_parse_overpass_rejects_garbage():
    with pytest.raises(m.MaskError):
        m.parse_overpass({"nope": 1})


def test_point_buffer_is_exactly_50m():
    poly = m.buffer_metric(Point(*BUOY), 50.0)
    d = ring_dists(poly, *BUOY)
    assert min(d) == pytest.approx(50.0, abs=0.1)
    assert max(d) == pytest.approx(50.0, abs=0.1)


def test_osm_mask_build(tmp_path):
    fc = m.build_osm_mask(OVERPASS)
    p = m.write_geojson(tmp_path / m.OSM_FILE, fc)
    data = json.loads(p.read_text())
    assert data["type"] == "FeatureCollection"
    assert data["drk_vssl"]["buffer_m"] == 50.0 and data["drk_vssl"]["buffer_crs"] == "EPSG:32648"
    for f_ in data["features"]:
        assert f_["properties"]["source"] == "osm"
        assert f_["properties"]["buffer_m"] == 50.0
        assert set(f_["properties"]) == {"source", "feature_type", "buffer_m", "osm_id"}
    by = {}
    for f_ in data["features"]:
        by.setdefault(f_["properties"]["feature_type"], []).append(shape(f_["geometry"]))
    assert set(by) == {"land", "coastline", "pier", "breakwater", "port", "buoy"}

    land = by["land"][0]
    assert land.contains(Point(104.75, 2.0))         # north of coast = land
    assert not land.contains(Point(104.75, 1.3))     # south = water
    assert land.contains(Point(105.21, 1.31))        # island interior
    # 50 m shoreline buffer into the water
    assert land.contains(Point(*offset(104.75, 1.5, 180, 45)))
    assert not land.contains(Point(*offset(104.75, 1.5, 180, 55)))
    # pier line buffered 50 m sideways
    pier = by["pier"][0]
    assert pier.contains(Point(*offset(104.60, 1.475, 90, 48)))
    assert not pier.contains(Point(*offset(104.60, 1.475, 90, 52)))
    # buoy
    assert by["buoy"][0].contains(Point(*offset(*BUOY, 45, 49)))
    assert not by["buoy"][0].contains(Point(*offset(*BUOY, 45, 51)))


def test_osm_mask_clipped_to_padded_bbox():
    fc = m.build_osm_mask(OVERPASS)
    pb = box(*m.padded_bbox())
    for f_ in fc["features"]:
        assert pb.buffer(1e-9).contains(shape(f_["geometry"]))


def test_cli_fetch_osm_from_saved_json(tmp_path):
    src = tmp_path / "overpass.json"
    src.write_text(json.dumps(OVERPASS))
    rc = m.main(["--fetch-osm", "--osm-json", str(src), "--mask-dir", str(tmp_path / "masks")])
    assert rc == 0
    assert (tmp_path / "masks" / m.OSM_FILE).exists()


def test_cli_dry_run_prints_query(capsys, tmp_path):
    assert m.main(["--fetch-osm", "--dry-run", "--mask-dir", str(tmp_path)]) == 0
    assert "out geom;" in capsys.readouterr().out
    assert not (tmp_path / m.OSM_FILE).exists()


def test_fetch_overpass_uses_session():
    class S:
        def __init__(self): self.calls = []
        def post(self, url, **kw):
            self.calls.append((url, kw))
            class R:
                status_code = 200
                text = ""
                def json(self): return OVERPASS
            return R()
    s = S()
    assert m.fetch_overpass("Q", session=s) == OVERPASS
    assert s.calls[0][0] == m.OVERPASS_URL and s.calls[0][1]["data"] == {"data": "Q"}


# ---------------------------------------------------------------- GFW
GFW_CSV = """structure_id,lat,lon,label,label_confidence,structure_start_date,structure_end_date
gfw_1,1.85,104.75,oil,high,2019-01-01,
gfw_2,2.10,105.30,wind,medium,2021-06-01,
gfw_3,1.90,104.80,unknown,low,2020-01-01,
gfw_4,3.50,104.75,oil,high,2019-01-01,
gfw_5,,104.70,oil,high,,
"""


def test_gfw_csv_filter_and_150m_buffer(tmp_path):
    src = tmp_path / "gfw.csv"
    src.write_text(GFW_CSV)
    fc = m.build_gfw_mask(src)
    ids = [f_["properties"]["gfw_id"] for f_ in fc["features"]]
    assert ids == ["gfw_1", "gfw_2"]
    meta = fc["drk_vssl"]
    assert (meta["rows_in"], meta["kept"], meta["dropped_label"], meta["dropped_outside_aoi"]) == (4, 2, 1, 1)
    f1 = fc["features"][0]
    assert f1["properties"]["feature_type"] == "oil"
    assert f1["properties"]["buffer_m"] == 150.0
    assert f1["properties"]["source"] == "gfw_fixed_infrastructure"
    d = ring_dists(shape(f1["geometry"]), 104.75, 1.85)
    assert min(d) == pytest.approx(150.0, abs=0.2) and max(d) == pytest.approx(150.0, abs=0.2)


def test_gfw_labels_all(tmp_path):
    src = tmp_path / "gfw.csv"
    src.write_text(GFW_CSV)
    fc = m.build_gfw_mask(src, labels=None)
    assert [f_["properties"]["gfw_id"] for f_ in fc["features"]] == ["gfw_1", "gfw_2", "gfw_3"]


def test_gfw_geojson_and_custom_buffer_cli(tmp_path):
    src = tmp_path / "gfw.geojson"
    src.write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {"structure_id": "a", "label": "Oil"},
         "geometry": {"type": "Point", "coordinates": [105.0, 2.0]}},
        {"type": "Feature", "properties": {"structure_id": "b", "label": "wind"},
         "geometry": {"type": "Point", "coordinates": [100.0, 2.0]}},  # outside AOI
    ]}))
    rc = m.main(["--import-gfw", str(src), "--gfw-buffer-m", "300", "--mask-dir", str(tmp_path / "masks")])
    assert rc == 0
    data = json.loads((tmp_path / "masks" / m.GFW_FILE).read_text())
    assert len(data["features"]) == 1
    f_ = data["features"][0]
    assert f_["properties"]["gfw_id"] == "a" and f_["properties"]["buffer_m"] == 300.0
    d = ring_dists(shape(f_["geometry"]), 105.0, 2.0)
    assert min(d) == pytest.approx(300.0, abs=0.3)


def test_gfw_bad_inputs(tmp_path):
    with pytest.raises(m.MaskError):
        m.read_gfw(tmp_path / "missing.csv")
    bad = tmp_path / "bad.geojson"
    bad.write_text("{not json")
    with pytest.raises(m.MaskFileError):
        m.read_gfw(bad)
    txt = tmp_path / "x.txt"
    txt.write_text("hi")
    with pytest.raises(m.MaskError):
        m.read_gfw(txt)


# ---------------------------------------------------------------- manual mask
def test_init_manual_mask_creates_and_never_overwrites(tmp_path):
    p, created = m.init_manual_mask(tmp_path)
    assert created
    data = json.loads(p.read_text())
    assert data["type"] == "FeatureCollection" and data["features"] == []

    data["features"].append({"type": "Feature", "properties": {"note": "human"},
                             "geometry": {"type": "Point", "coordinates": [104.7, 1.8]}})
    p.write_text(json.dumps(data))
    before = p.read_bytes()
    p2, created2 = m.init_manual_mask(tmp_path)
    assert not created2 and p2 == p
    assert p.read_bytes() == before


def test_cli_init_manual_mask_keep(tmp_path, capsys):
    assert m.main(["--init-manual-mask", "--mask-dir", str(tmp_path)]) == 0
    assert m.main(["--init-manual-mask", "--mask-dir", str(tmp_path)]) == 0
    assert "[keep]" in capsys.readouterr().out


def test_never_writes_anchorages(tmp_path):
    with pytest.raises(m.MaskError):
        m.write_geojson(tmp_path / "anchorages.geojson", m.feature_collection([], "x"))


# ---------------------------------------------------------------- rasterizer
CENTER = (1.85, 104.75)


def sar_grid():
    b = sar.bbox_around(*CENTER)  # 5 km crop, same as Task 2A-1
    return from_bounds(*b, 500, 500), b


def fc_of(*geoms):
    return {"type": "FeatureCollection",
            "features": [{"type": "Feature", "properties": {}, "geometry": gj} for gj in geoms]}


def write(dirp, name, obj):
    dirp.mkdir(parents=True, exist_ok=True)
    (dirp / name).write_text(json.dumps(obj) if not isinstance(obj, str) else obj)


def pix(transform, lon, lat):
    from rasterio.transform import rowcol
    r, c = rowcol(transform, lon, lat)
    return int(r), int(c)


@pytest.fixture
def mask_dir(tmp_path):
    d = tmp_path / "masks"
    _, (w, s, e, n) = sar_grid()
    # GFW platform at crop center, 150 m
    plat = m.buffer_metric(Point(CENTER[1], CENTER[0]), 150.0)
    write(d, m.GFW_FILE, fc_of(plat.__geo_interface__))
    # manual: small box in NW corner
    write(d, m.MANUAL_FILE, fc_of(box(w, n - 0.005, w + 0.005, n).__geo_interface__))
    # anchorage covering whole SE quadrant -> must NOT be masked
    write(d, m.ANCHORAGES_FILE, fc_of(box(CENTER[1] + 0.003, s, e, CENTER[0] - 0.003).__geo_interface__))
    return d


def test_rasterize_500x500(mask_dir):
    t, (w, s, e, n) = sar_grid()
    with pytest.warns(UserWarning, match="osm_coast_ports"):
        mk = m.build_exclusion_mask(t, 500, 500, mask_dir=mask_dir)
    assert mk.shape == (500, 500) and mk.dtype == bool
    # platform at center masked; area ~ pi*150^2 / 100 m^2 ~ 707 px (+ all_touched edge)
    assert mk[pix(t, CENTER[1], CENTER[0])]
    assert 650 < mk[150:350, 150:350].sum() < 900
    # manual NW corner masked
    assert mk[2, 2]
    # anchorage SE quadrant open (never loaded)
    se = mk[pix(t, CENTER[1] + 0.01, CENTER[0] - 0.01)]
    assert not se
    assert not mk[300:, 300:].any()
    # open water elsewhere
    assert not mk[100, 400]


def test_anchorages_file_never_opened(mask_dir, monkeypatch):
    seen = []
    real = m.load_mask_layer
    monkeypatch.setattr(m, "load_mask_layer", lambda p: (seen.append(Path(p).name), real(p))[1])
    t, _ = sar_grid()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        m.build_exclusion_mask(t, 500, 500, mask_dir=mask_dir)
    assert sorted(seen) == sorted(m.EXCLUSION_LAYERS)
    assert m.ANCHORAGES_FILE not in seen
    with pytest.raises(m.MaskError):
        real(mask_dir / m.ANCHORAGES_FILE)


def test_missing_layers_give_empty_mask(tmp_path):
    t, _ = sar_grid()
    with pytest.warns(UserWarning):
        mk = m.build_exclusion_mask(t, 500, 500, mask_dir=tmp_path / "nothing")
    assert mk.shape == (500, 500) and not mk.any()


def test_only_anchorages_present_gives_empty_mask(tmp_path):
    t, (w, s, e, n) = sar_grid()
    d = tmp_path / "masks"
    write(d, m.ANCHORAGES_FILE, fc_of(box(w, s, e, n).__geo_interface__))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        mk = m.build_exclusion_mask(t, 500, 500, mask_dir=d)
    assert not mk.any()


@pytest.mark.parametrize("bad", [
    "{broken",
    json.dumps({"type": "Feature", "geometry": None}),
    json.dumps({"type": "FeatureCollection", "features": [{"type": "Feature", "geometry": {"type": "Polygon", "coordinates": "x"}}]}),
])
def test_malformed_layer_raises(tmp_path, bad):
    d = tmp_path / "masks"
    write(d, m.MANUAL_FILE, bad)
    t, _ = sar_grid()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(m.MaskFileError, match="manual_infra_mask"):
            m.build_exclusion_mask(t, 500, 500, mask_dir=d)


def test_rasterize_in_utm_grid(mask_dir):
    c = m.to_metric(Point(CENTER[1], CENTER[0]))
    t = from_bounds(c.x - 2500, c.y - 2500, c.x + 2500, c.y + 2500, 500, 500)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        mk = m.build_exclusion_mask(t, 500, 500, crs="EPSG:32648", mask_dir=mask_dir)
    assert mk[250, 250]
    assert 650 < mk[150:350, 150:350].sum() < 900
    assert not mk[400, 400]


def test_tuple_transform_ok(mask_dir):
    t, _ = sar_grid()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        a = m.build_exclusion_mask(tuple(t)[:6], 500, 500, mask_dir=mask_dir)
        b = m.build_exclusion_mask(t, 500, 500, mask_dir=mask_dir)
    assert np.array_equal(a, b)
