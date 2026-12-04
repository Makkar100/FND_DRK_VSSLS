"""Offline tests for fetch_sar_phase2a.py. No network: all HTTP is faked."""
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
import requests

import fetch_sar_phase2a as f

TIFF_BYTES = b"II*\x00" + b"\x00" * 128
ACQ = datetime(2026, 11, 27, 22, 45, 12, 345678, tzinfo=timezone.utc)


# ---------------------------------------------------------------- fakes
class FakeResp:
    def __init__(self, status=200, json_body=None, content=b"", headers=None):
        self.status_code = status
        self._json = json_body
        self.content = content
        self.text = json.dumps(json_body) if json_body is not None else content[:50].decode("latin1")
        self.headers = headers or {}

    def json(self):
        return self._json


class FakeSession:
    """Routes POSTs by URL suffix; records every call."""

    def __init__(self, routes):
        self.routes = {k: list(v) for k, v in routes.items()}
        self.calls = []

    def post(self, url, **kw):
        self.calls.append((url, kw))
        for suffix, queue in self.routes.items():
            if url.endswith(suffix):
                return queue.pop(0) if len(queue) > 1 else queue[0]
        raise AssertionError(f"unexpected URL {url}")

    def get(self, *a, **k):
        raise AssertionError("GET not expected")

    def calls_to(self, suffix):
        return [c for c in self.calls if c[0].endswith(suffix)]


def token_resp(tok="tok-123", exp=600):
    return FakeResp(json_body={"access_token": tok, "expires_in": exp, "token_type": "Bearer"})


def feature(fid="S1A_IW_GRDH_1SDV_20261127T224512_20261127T224537_TEST",
            dt="2026-11-27T22:45:12.345678Z", orbit="ascending",
            poly=((104.0, 1.0), (106.0, 1.0), (106.0, 3.0), (104.0, 3.0))):
    ring = [list(p) for p in poly] + [list(poly[0])]
    return {
        "id": fid,
        "type": "Feature",
        "geometry": {"type": "Polygon", "coordinates": [ring]},
        "bbox": [104.0, 1.0, 106.0, 3.0],
        "properties": {"datetime": dt, "sat:orbit_state": orbit,
                       "sar:instrument_mode": "IW", "sat:relative_orbit": 18, "platform": "sentinel-1a"},
    }


@pytest.fixture
def cfg(tmp_path):
    return f.Config(client_id="id", client_secret="secret", data_dir=tmp_path / "data" / "sar")


@pytest.fixture
def no_real_http(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("real HTTP attempted")
    monkeypatch.setattr(requests.Session, "request", boom)


# ---------------------------------------------------------------- bbox math
@pytest.mark.parametrize("lat,lon", [(1.85, 104.75), (1.2, 104.0), (2.6, 105.5), (0.0, 0.0), (60.0, 10.0)])
def test_bbox_is_5km_square(lat, lon):
    min_lon, min_lat, max_lon, max_lat = f.bbox_around(lat, lon)
    # centered
    assert (min_lat + max_lat) / 2 == pytest.approx(lat, abs=1e-12)
    assert (min_lon + max_lon) / 2 == pytest.approx(lon, abs=1e-12)
    # 5 km N-S edge and E-W across the center row (within 1 m)
    assert f.haversine_m(min_lat, lon, max_lat, lon) == pytest.approx(5000, abs=1.0)
    assert f.haversine_m(lat, min_lon, lat, max_lon) == pytest.approx(5000, abs=1.0)


def test_bbox_known_values_eastern_opl():
    b = f.bbox_around(1.85, 104.75)
    dlat = 2500 / 6371008.8 * 180 / 3.141592653589793
    assert b[1] == pytest.approx(1.85 - dlat, abs=1e-12)
    assert b[3] - b[1] == pytest.approx(0.044966, abs=1e-6)  # ~0.045 deg lat
    assert b[2] - b[0] == pytest.approx(0.044989, abs=1e-6)  # slightly wider in lon at 1.85N


def test_bbox_rejects_bad_coords():
    with pytest.raises(ValueError):
        f.bbox_around(95, 104)
    with pytest.raises(ValueError):
        f.bbox_around(1.8, 200)


def test_crop_pixels_match_resolution():
    assert f.CROP_PX == 500
    assert f.CROP_PX * f.PIXEL_RES_M == f.CROP_SIZE_M


# ---------------------------------------------------------------- naming
def test_filename_format(tmp_path):
    tif, meta = f.crop_paths(tmp_path / "data" / "sar", ACQ, "ascending", 1.85, 104.75)
    assert tif == tmp_path / "data/sar/2026-11-27/s1_grd_20261127T224512Z_ASC_lat1.8500_lon104.7500_5km_vh_vv.tif"
    assert meta == tmp_path / "data/sar/2026-11-27/s1_grd_20261127T224512Z_ASC_lat1.8500_lon104.7500_5km_vh_vv.meta.json"


def test_filename_desc_and_rounding():
    name = f.crop_basename(datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc), "DESCENDING", 2.123456, 105.000049)
    assert name == "s1_grd_20260102T030405Z_DESC_lat2.1235_lon105.0000_5km_vh_vv"


def test_filename_negative_and_safe():
    name = f.crop_basename(ACQ, "DESC", -1.5, -0.25)
    assert name == "s1_grd_20261127T224512Z_DESC_lat-1.5000_lon-0.2500_5km_vh_vv"
    assert f.safe_name("a/b:c d*e?.tif") == "abcde.tif"


def test_date_dir_uses_utc_acquisition_date(tmp_path):
    # 23:30 at UTC-5 = 04:30 UTC next day
    from datetime import timedelta
    local = datetime(2026, 11, 27, 23, 30, tzinfo=timezone(timedelta(hours=-5)))
    tif, _ = f.crop_paths(tmp_path, local, "ASC", 1.85, 104.75)
    assert tif.parent.name == "2026-11-28"
    assert "20261128T043000Z" in tif.name


def test_orbit_code_rejects_unknown():
    with pytest.raises(f.SarFetchError):
        f.orbit_code("sideways")


def test_parse_utc_variants():
    assert f.parse_utc("2026-11-27T22:45:12Z") == datetime(2026, 11, 27, 22, 45, 12, tzinfo=timezone.utc)
    assert f.parse_utc("2026-11-27T22:45:12.123456789Z").microsecond == 123456
    assert f.parse_utc("2026-11-28T06:45:12+08:00").hour == 22


# ---------------------------------------------------------------- auth
def test_token_request_and_cache(cfg):
    s = FakeSession({"/token": [token_resp()]})
    now = [1000.0]
    tp = f.TokenProvider(cfg, s, clock=lambda: now[0])
    assert tp.get() == "tok-123"
    assert tp.get() == "tok-123"
    assert len(s.calls) == 1  # cached
    url, kw = s.calls[0]
    assert url == f.TOKEN_URL
    assert kw["data"] == {"grant_type": "client_credentials", "client_id": "id", "client_secret": "secret"}
    now[0] += 600  # expired
    tp.get()
    assert len(s.calls) == 2


def test_token_failure_raises(cfg):
    s = FakeSession({"/token": [FakeResp(status=401, json_body={"error": "invalid_client"})]})
    with pytest.raises(f.SarFetchError, match="HTTP 401"):
        f.TokenProvider(cfg, s).get()


def test_load_config_reads_env_file(tmp_path, monkeypatch):
    monkeypatch.delenv("SH_CLIENT_ID", raising=False)
    monkeypatch.delenv("SH_CLIENT_SECRET", raising=False)
    monkeypatch.delenv("SAR_DATA_DIR", raising=False)
    env = tmp_path / ".env"
    env.write_text("SH_CLIENT_ID=abc\nSH_CLIENT_SECRET=xyz\n")
    c = f.load_config(env)
    assert (c.client_id, c.client_secret) == ("abc", "xyz")
    assert c.token_url == f.TOKEN_URL


def test_load_config_missing_creds(tmp_path, monkeypatch):
    monkeypatch.delenv("SH_CLIENT_ID", raising=False)
    monkeypatch.delenv("SH_CLIENT_SECRET", raising=False)
    env = tmp_path / ".env"
    env.write_text("SH_CLIENT_ID=\n")
    with pytest.raises(f.SarFetchError, match="missing"):
        f.load_config(env)


def test_env_example_has_keys():
    text = (Path(f.__file__).parent / ".env.example").read_text()
    assert "SH_CLIENT_ID=" in text and "SH_CLIENT_SECRET=" in text


# ---------------------------------------------------------------- catalog
def test_search_body():
    body = f.build_search_body(datetime(2026, 11, 1, tzinfo=timezone.utc),
                               datetime(2026, 11, 2, 23, 59, 59, tzinfo=timezone.utc))
    assert body == {
        "bbox": [104.0, 1.2, 105.5, 2.6],
        "datetime": "2026-11-01T00:00:00Z/2026-11-02T23:59:59Z",
        "collections": ["sentinel-1-grd"],
        "limit": 100,
    }


def test_search_paginates_and_sorts(cfg):
    page1 = FakeResp(json_body={"features": [feature(fid="B", dt="2026-11-27T22:45:12Z")], "context": {"next": 1}})
    page2 = FakeResp(json_body={"features": [feature(fid="A", dt="2026-11-20T10:30:00Z", orbit="descending")],
                                "context": {}})
    s = FakeSession({"/token": [token_resp()], f.CATALOG_SEARCH_PATH: [page1, page2]})
    tp = f.TokenProvider(cfg, s)
    passes = f.search_passes(s, tp, cfg, datetime(2026, 11, 14, tzinfo=timezone.utc),
                             datetime(2026, 11, 28, tzinfo=timezone.utc))
    assert [p.scene_id for p in passes] == ["A", "B"]
    assert [p.orbit for p in passes] == ["DESC", "ASC"]
    calls = s.calls_to(f.CATALOG_SEARCH_PATH)
    assert calls[0][0] == f.SH_BASE_URL + f.CATALOG_SEARCH_PATH
    assert "next" not in calls[0][1]["json"] and calls[1][1]["json"]["next"] == 1
    assert calls[0][1]["headers"]["Authorization"] == "Bearer tok-123"


def test_passes_covering_footprint_and_orbit():
    inside = f.feature_to_pass(feature(fid="in"))
    outside = f.feature_to_pass(feature(fid="out", poly=((100, 0), (101, 0), (101, 1), (100, 1))))
    desc = f.feature_to_pass(feature(fid="d", dt="2026-11-27T10:00:00Z", orbit="descending"))
    dup = f.feature_to_pass(feature(fid="in-dup"))
    hits = f.passes_covering([inside, outside, desc, dup], 1.85, 104.75)
    assert [p.scene_id for p in hits] == ["in", "d"]
    assert [p.scene_id for p in f.passes_covering([inside, desc], 1.85, 104.75, "DESC")] == ["d"]


def test_point_in_multipolygon_with_hole():
    outer = [[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]]
    hole = [[4, 4], [6, 4], [6, 6], [4, 6], [4, 4]]
    g = {"type": "MultiPolygon", "coordinates": [[outer, hole]]}
    assert f.point_in_geometry(1, 1, g)
    assert not f.point_in_geometry(5, 5, g)
    assert not f.point_in_geometry(11, 11, g)


# ---------------------------------------------------------------- process API
def test_process_payload():
    bbox = f.bbox_around(1.85, 104.75)
    pl = f.build_process_payload(bbox, ACQ, "ASC")
    assert pl["input"]["bounds"] == {"bbox": list(bbox),
                                     "properties": {"crs": "http://www.opengis.net/def/crs/EPSG/0/4326"}}
    d = pl["input"]["data"][0]
    assert d["type"] == "sentinel-1-grd"
    assert d["dataFilter"]["timeRange"] == {"from": "2026-11-27T22:44:12Z", "to": "2026-11-27T22:46:12Z"}
    assert d["dataFilter"]["acquisitionMode"] == "IW"
    assert d["dataFilter"]["polarization"] == "DV"
    assert d["dataFilter"]["orbitDirection"] == "ASCENDING"
    assert d["processing"]["backCoeff"] == "SIGMA0_ELLIPSOID"
    assert d["processing"]["orthorectify"] is True
    assert pl["output"]["width"] == 500 and pl["output"]["height"] == 500
    assert pl["output"]["responses"] == [{"identifier": "default", "format": {"type": "image/tiff"}}]
    es = pl["evalscript"]
    assert es.startswith("//VERSION=3")
    assert '"VH", "VV"' in es and "bands: 2" in es and 'sampleType: "UINT16"' in es
    assert f.build_process_payload(bbox, ACQ, "DESC")["input"]["data"][0]["dataFilter"]["orbitDirection"] == "DESCENDING"


def test_fetch_crop_writes_tif_and_meta(cfg):
    p = f.feature_to_pass(feature())
    s = FakeSession({"/token": [token_resp()],
                     f.PROCESS_PATH: [FakeResp(content=TIFF_BYTES, headers={"x-processingunits-spent": "1.5"})]})
    tif, meta = f.fetch_crop(s, f.TokenProvider(cfg, s), cfg, p, 1.85, 104.75)
    assert tif.read_bytes() == TIFF_BYTES
    assert tif.name == "s1_grd_20261127T224512Z_ASC_lat1.8500_lon104.7500_5km_vh_vv.tif"
    assert tif.parent == cfg.data_dir / "2026-11-27"
    assert not list(tif.parent.glob("*.part"))

    url, kw = s.calls_to(f.PROCESS_PATH)[0]
    assert url == f.SH_BASE_URL + f.PROCESS_PATH
    assert kw["headers"]["Authorization"] == "Bearer tok-123"
    assert kw["headers"]["Accept"] == "image/tiff"

    m = json.loads(meta.read_text())
    assert m["source_scene_id"] == "S1A_IW_GRDH_1SDV_20261127T224512_20261127T224537_TEST"
    assert m["acquisition_utc"] == "2026-11-27T22:45:12Z"
    assert m["acquisition_utc_precise"] == "2026-11-27T22:45:12.345678Z"
    assert m["orbit_direction"] == "ASC"
    assert m["center_lat"] == 1.85 and m["center_lon"] == 104.75
    assert m["bbox"] == pytest.approx(list(f.bbox_around(1.85, 104.75)))
    assert m["bbox_crs"] == "EPSG:4326"
    assert m["pixel_resolution_m"] == 10.0
    assert m["width_px"] == m["height_px"] == 500
    assert m["pixel_resolution_deg"][1] == pytest.approx((m["bbox"][3] - m["bbox"][1]) / 500)
    assert m["bands"] == ["VH", "VV"]
    assert m["back_coefficient"] == "SIGMA0_ELLIPSOID"
    assert m["sample_type"] == "UINT16"
    assert m["encoding"]["nodata_dn"] == 0
    assert m["geotiff_file"] == tif.name
    assert m["processing_units"] == "1.5"


def test_fetch_crop_rejects_non_tiff(cfg):
    p = f.feature_to_pass(feature())
    s = FakeSession({"/token": [token_resp()], f.PROCESS_PATH: [FakeResp(content=b"<html>oops")]})
    with pytest.raises(f.SarFetchError, match="not a TIFF"):
        f.fetch_crop(s, f.TokenProvider(cfg, s), cfg, p, 1.85, 104.75)
    assert not (cfg.data_dir / "2026-11-27").exists() or not list((cfg.data_dir / "2026-11-27").iterdir())


def test_fetch_crop_skips_existing(cfg):
    p = f.feature_to_pass(feature())
    tif, meta = f.crop_paths(cfg.data_dir, p.acquired, p.orbit, 1.85, 104.75)
    tif.parent.mkdir(parents=True)
    tif.write_bytes(TIFF_BYTES)
    meta.write_text("{}")
    s = FakeSession({})
    f.fetch_crop(s, f.TokenProvider(cfg, s), cfg, p, 1.85, 104.75)
    assert s.calls == []


# ---------------------------------------------------------------- CLI end-to-end (mocked)
@pytest.fixture
def env_file(tmp_path, monkeypatch):
    for k in ("SH_CLIENT_ID", "SH_CLIENT_SECRET", "SAR_DATA_DIR"):
        monkeypatch.delenv(k, raising=False)
    env = tmp_path / ".env"
    env.write_text(f"SH_CLIENT_ID=id\nSH_CLIENT_SECRET=secret\nSAR_DATA_DIR={tmp_path / 'sar'}\n")
    return env


def test_cli_list_passes(env_file, capsys, no_real_http):
    s = FakeSession({"/token": [token_resp()],
                     f.CATALOG_SEARCH_PATH: [FakeResp(json_body={"features": [feature()], "context": {}})]})
    rc = f.main(["--list-passes", "--start", "2026-11-20", "--end", "2026-11-28", "--env", str(env_file)], session=s)
    assert rc == 0
    out = capsys.readouterr().out
    assert "1 pass(es)" in out and "2026-11-27T22:45:12Z" in out and "ASC" in out
    body = s.calls_to(f.CATALOG_SEARCH_PATH)[0][1]["json"]
    assert body["bbox"] == [104.0, 1.2, 105.5, 2.6]
    assert body["datetime"] == "2026-11-20T00:00:00Z/2026-11-28T23:59:59Z"


def test_cli_crop(env_file, tmp_path, capsys, no_real_http):
    s = FakeSession({"/token": [token_resp()],
                     f.CATALOG_SEARCH_PATH: [FakeResp(json_body={"features": [feature()], "context": {}})],
                     f.PROCESS_PATH: [FakeResp(content=TIFF_BYTES)]})
    rc = f.main(["--crop-center", "1.85", "104.75", "--date", "2026-11-27", "--env", str(env_file)], session=s)
    assert rc == 0
    day = tmp_path / "sar" / "2026-11-27"
    names = sorted(p.name for p in day.iterdir())
    assert names == ["s1_grd_20261127T224512Z_ASC_lat1.8500_lon104.7500_5km_vh_vv.meta.json",
                     "s1_grd_20261127T224512Z_ASC_lat1.8500_lon104.7500_5km_vh_vv.tif"]
    # catalog search for a crop is narrowed to the crop bbox and that day
    body = s.calls_to(f.CATALOG_SEARCH_PATH)[0][1]["json"]
    assert body["bbox"] == pytest.approx(list(f.bbox_around(1.85, 104.75)))
    assert body["datetime"] == "2026-11-27T00:00:00Z/2026-11-27T23:59:59Z"


def test_cli_crop_no_pass(env_file, no_real_http):
    s = FakeSession({"/token": [token_resp()],
                     f.CATALOG_SEARCH_PATH: [FakeResp(json_body={"features": [], "context": {}})]})
    assert f.main(["--crop-center", "1.85", "104.75", "--date", "2026-11-27", "--env", str(env_file)], session=s) == 2


def test_cli_crop_outside_aoi_makes_no_calls(env_file):
    s = FakeSession({})
    assert f.main(["--crop-center", "10.0", "104.75", "--date", "2026-11-27", "--env", str(env_file)], session=s) == 1
    assert s.calls == []


def test_cli_crop_requires_date(env_file):
    assert f.main(["--crop-center", "1.85", "104.75", "--env", str(env_file)], session=FakeSession({})) == 1
