"""Tests for map/build_map.py on a small synthetic project folder (no network, no real AIS)."""
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import h3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "map"))
import build_map  # noqa: E402

T0 = pd.Timestamp("2026-11-28T10:00:00Z")
BIG, SMALL, UNK = 563000001, 563000002, 563000003
EVIL_NAME = "TEST TANKER </script><b>x</b>"


def _write(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)


def _poly(lat, lon, d=0.05):
    return {"type": "Polygon", "coordinates": [[[lon - d, lat - d], [lon + d, lat - d], [lon + d, lat + d],
                                                [lon - d, lat + d], [lon - d, lat - d]]]}


@pytest.fixture()
def project(tmp_path: Path) -> Path:
    pqd = tmp_path / "data" / "ais" / "parquet"
    _write(pd.DataFrame({
        "ts_utc": [T0, T0 + pd.Timedelta(minutes=5), T0, T0],
        "mmsi": [BIG, BIG, SMALL, UNK],
        "lat": [1.80, 1.81, 1.50, 2.10], "lon": [104.70, 104.71, 104.30, 105.10],
        "sog_kn": [0.4, 0.5, 9.0, 12.0], "cog_deg": [80.0, 85.0, 200.0, None],
        "true_heading": [90, 92, None, None], "nav_status": [1, 1, 0, 0],
        "h3_r7": ["x"] * 4,
    }), pqd / "ais_positions" / "date=2026-11-28" / "10.parquet")
    _write(pd.DataFrame({
        "ts_utc": [T0, T0], "mmsi": [BIG, SMALL], "imo": [9100001, None],
        "vessel_name": [EVIL_NAME, "SMALL TUG"], "ship_type": [80, 52],
        "length_m": [250, 40], "beam_m": [44, 12],
    }), pqd / "ais_static" / "date=2026-11-28" / "ais_static.parquet")
    hb = pd.date_range(T0, periods=120, freq="min")
    state = ["connected"] * 120
    state[60] = "backoff"
    _write(pd.DataFrame({
        "ts_utc": hb, "connection_state": state, "pings_received": [100] * 120, "unique_mmsis": [20] * 120,
        "disconnect_reason": [None] * 60 + ["stall_timeout"] + [None] * 59,
    }), pqd / "collector_health" / "date=2026-11-28" / "10.parquet")

    out = tmp_path / "outputs"
    _write(pd.DataFrame({
        "h3_r7": [h3.latlng_to_cell(1.8, 104.7, 7), h3.latlng_to_cell(1.5, 104.3, 7)],
        "pings": [500, 3], "unique_mmsi": [40, 1], "active_hours": [12, 1],
    }), out / "h3_coverage_phase1.parquet")
    _write(pd.DataFrame({
        "gap_id": [1], "mmsi": [BIG], "vessel_name": [EVIL_NAME], "length_m": [250.0], "hull_class": ["large_hull"],
        "gap_start_utc": [T0], "gap_end_utc": [T0 + pd.Timedelta(hours=3)], "gap_minutes": [180.0],
        "effective_gap_minutes": [170.0], "outage_overlap_minutes": [10.0], "distance_nm": [9.5],
        "implied_speed_kn": [3.2], "sog_before_kn": [8.0], "sog_after_kn": [7.0],
        "start_lat": [1.812345], "start_lon": [104.712345], "end_lat": [1.9], "end_lon": [104.8],
        "start_zone": [None], "end_zone": [None], "gap_category": ["open_water_candidate"],
        "category_reason": [None],
    }), out / "dark_events_phase1.parquet")
    (out / "ais_phase3").mkdir(parents=True)
    (out / "ais_phase3" / "events_phase3.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "geometry": {"type": "Point", "coordinates": [104.9, 1.9]},
         "properties": {"event_kind": "gap", "label": "COVERED_AIS_GAP", "mmsi": BIG, "gap_hours": 14.0}},
        {"type": "Feature", "geometry": {"type": "Point", "coordinates": [104.95, 1.95]},
         "properties": {"event_kind": "loitering", "label": "OPEN_WATER_LOITERING", "mmsi": BIG, "duration_h": 7.5}},
        {"type": "Feature", "geometry": {"type": "Point", "coordinates": [105.0, 2.0]},
         "properties": {"event_kind": "proximity", "label": "OPEN_WATER_PROXIMITY", "mmsi_a": BIG, "mmsi_b": SMALL,
                        "min_dist_m": 80.0}},
    ]}))
    _write(pd.DataFrame({
        "detection_id": ["d1", "d2"], "pass_ts_utc": ["2026-11-28T10:45:00Z"] * 2, "orbit_direction": ["ASC"] * 2,
        "lat": [1.80, 2.20], "lon": [104.70, 105.20], "est_length_m": [240.0, 180.0], "est_width_m": [40.0, 35.0],
        "label": ["MATCHED_AIS", "UNMATCHED_SAR_TARGET"], "matched_mmsi": [BIG, None],
        "ais_vessel_name": [EVIL_NAME, None], "possible_unmatched_sts_partner": [False, False],
        "caveats_json": ["[]", json.dumps(["no AIS position within 400 m at pass time (+/-15 min window)"])],
        "chip_path": ["/secret/chip_d1.tif", "/secret/chip_d2.tif"],
    }), out / "sar" / "matched_s1_test.parquet")

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    import review_queue_phase4 as rq
    qdir = out / "review_queue"
    qdir.mkdir(parents=True)
    con = sqlite3.connect(qdir / "review_queue.sqlite")
    con.executescript(rq.SCHEMA_SQL)
    con.execute("INSERT INTO review_queue (target_id, lat, lon, first_seen_ts, last_seen_ts, pass_count, "
                "classification_prior, evidence_bundle_path) VALUES (?,?,?,?,?,?,?,?)",
                ("T0001", 2.2, 105.2, "2026-11-01T10:45:00Z", "2026-11-28T10:45:00Z", 4,
                 "LIKELY_STATIONARY_VESSEL", "/secret/evidence/T0001.json"))
    con.execute("INSERT INTO target_meta (target_id, hits_in_last_window, window_passes, confidence, coverage_verified) "
                "VALUES ('T0001', 3, 4, 'Medium', 1)")
    con.commit()
    con.close()

    masks = tmp_path / "masks"
    masks.mkdir()
    (masks / "anchorages.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "geometry": _poly(1.3, 104.1), "properties": {"zone_id": "anch", "zone_type": "anchorage"}},
        {"type": "Feature", "geometry": _poly(1.9, 104.9), "properties": {"zone_id": "opl_east_main", "zone_type": "opl_waiting"}},
    ]}))
    return tmp_path


def _payload_from_html(path: Path) -> dict:
    html = path.read_text(encoding="utf-8")
    start = html.index("window.DRK_DATA = ") + len("window.DRK_DATA = ")
    end = html.index(";</script>", start)
    return json.loads(html[start:end])


def test_local_map_has_every_layer(project):
    res = build_map.build(project)
    out = res["path"]
    assert out == project / "outputs" / "opl_map_phase1.html"
    data = _payload_from_html(out)
    v = {x["mmsi"]: x for x in data["vessels"]}
    assert v[BIG]["hull_class"] == "ge_min_length" and v[BIG]["bearing"] == 92 and v[BIG]["bearing_source"] == "true_heading"
    assert v[SMALL]["hull_class"] == "below_min_length" and v[SMALL]["bearing_source"] == "cog_deg"
    assert v[UNK]["hull_class"] == "unknown_length" and v[UNK]["bearing"] is None
    assert len(data["coverage"]) == 2 and len(data["coverage"][0]["ring"]) == 6
    assert len(data["gaps1"]) == 1 and len(data["events3"]) == 3 and len(data["sar"]) == 2
    assert data["targets"][0]["label"] == "PERSISTENT_UNVERIFIED_TARGET"
    assert (data["targets"][0]["hits_in_last_window"], data["targets"][0]["window_passes"]) == (3, 4)
    roles = sorted(f["properties"]["zone_role"] for f in data["zones"]["features"])
    assert roles == ["anchorage", "opl"]
    h = data["health"]
    assert 0.95 < h["uptime_frac"] <= 1.0 and h["disconnects"][0]["reason"] == "stall_timeout"
    assert data["sar"][1]["caveats"][0].startswith("no AIS position")


def test_labels_pass_through_unchanged(project):
    data = build_map.build(project)["payload"]
    labels = {e["label"] for e in data["events3"]} | {s["label"] for s in data["sar"]} | {t["label"] for t in data["targets"]}
    assert labels == {"COVERED_AIS_GAP", "OPEN_WATER_LOITERING", "OPEN_WATER_PROXIMITY", "MATCHED_AIS",
                      "UNMATCHED_SAR_TARGET", "PERSISTENT_UNVERIFIED_TARGET"}
    assert data["gaps1"][0]["gap_category"] == "open_water_candidate"


def test_script_breakout_is_escaped(project):
    out = build_map.build(project)["path"]
    html = out.read_text(encoding="utf-8")
    assert "</script><b>x</b>" not in html
    assert _payload_from_html(out)["vessels"][0]["vessel_name"] in (EVIL_NAME, "SMALL TUG", None)


def test_review_queue_is_read_only(project):
    q = project / "outputs" / "review_queue" / "review_queue.sqlite"
    before = hashlib.sha256(q.read_bytes()).hexdigest()
    build_map.build(project)
    assert hashlib.sha256(q.read_bytes()).hexdigest() == before


def test_missing_inputs_still_build(tmp_path):
    res = build_map.build(tmp_path)
    data = _payload_from_html(res["path"])
    assert data["vessels"] == [] and data["sar"] == [] and data["targets"] == [] and data["health"] is None
    assert any("Integrity" in s for s in build_map.summary(data))


def test_public_mode_anonymizes(project, monkeypatch):
    monkeypatch.setenv("DRK_PUBLIC_SALT", "test-salt")
    res = build_map.build(project, public=True)
    assert res["path"] == project / "outputs" / "opl_map_public.html"
    html = res["path"].read_text(encoding="utf-8")
    data = _payload_from_html(res["path"])
    for secret in (str(BIG), str(SMALL), "TEST TANKER", "SMALL TUG", "9100001", "/secret/"):
        assert secret not in html, secret
    assert data["public"] is True and data["vessels"] == []
    g = data["gaps1"][0]
    assert "end_lat" not in g and g["start_lat"] == 1.81 and g["mmsi"].startswith("Vessel #")
    prox = [e for e in data["events3"] if e["event_kind"] == "proximity"][0]
    assert prox["mmsi_a"] == build_map.anon_id(BIG, "test-salt") == g["mmsi"]
    assert "disconnects" not in data["health"]
    # stable for a fixed salt, different for another
    again = build_map.build(project, public=True)["payload"]
    assert again["gaps1"][0]["mmsi"] == g["mmsi"]
    assert build_map.anon_id(BIG, "other") != g["mmsi"]


def test_cli_main(project, capsys):
    assert build_map.main(["--base-dir", str(project), "--out", str(project / "m.html")]) == 0
    assert (project / "m.html").exists()
    assert "Watch circles:  1" in capsys.readouterr().out


def test_place_labels_in_local_and_public(project, monkeypatch):
    monkeypatch.setenv("DRK_PUBLIC_SALT", "test-salt")
    local = build_map.build(project)["payload"]["places"]
    public = build_map.build(project, public=True)["payload"]["places"]
    names = {p["name"] for p in local}
    assert {"Singapore", "SINGAPORE STRAIT", "Bintan"} <= names
    assert local == public and all(p["tier"] in (1, 2, 3) for p in local)


PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 32  # stand-in chip bytes; the builder never decodes them


@pytest.fixture()
def chip_project(project: Path) -> Path:
    """The base project plus a Phase 4 optical check with a chip, a SAR scene stem, and a sighting link."""
    out = project / "outputs"
    # The builder takes the SAR scene stem from the file name; real stems carry the crop centre.
    sar = out / "sar" / "matched_s1_test.parquet"
    sar.rename(sar.with_name("matched_s1_S1A_20261128T104500_2.200000_105.200000.parquet"))
    opt = out / "review_queue" / "optical"
    opt.mkdir(parents=True)
    (opt / "T0001_s2.png").write_bytes(PNG)
    (opt / "T0001_s2.meta.json").write_text(json.dumps({"scene_ts_utc": "2026-11-27T03:15:00Z"}))
    con = sqlite3.connect(out / "review_queue" / "review_queue.sqlite")
    con.execute("CREATE TABLE optical_checks (id INTEGER PRIMARY KEY AUTOINCREMENT, target_id TEXT, "
                "optical_status TEXT, scene_ts_utc TEXT, cloud_cover_pct REAL, chip_path TEXT)")
    con.execute("INSERT INTO optical_checks (target_id, optical_status, scene_ts_utc, cloud_cover_pct, chip_path) "
                "VALUES ('T0001', 'CLEAR', '2026-11-27T03:15:00Z', 4.2, '/elsewhere/T0001_s2.png')")
    con.execute("INSERT INTO target_sightings (target_id, pass_ts_utc, stem, detection_id) VALUES "
                "('T0001', '2026-11-28T10:45:00Z', 'S1A_20261128T104500_2.200000_105.200000', 'd2')")
    con.commit()
    con.close()
    return project


def test_chip_relative_path_and_sar_link(chip_project):
    res = build_map.build(chip_project)
    data = _payload_from_html(res["path"])
    t = data["targets"][0]
    assert t["chip_src"] == "review_queue/optical/T0001_s2.png"  # relative to outputs/opl_map_phase1.html
    assert t["chip_cloud_pct"] == 4.2 and t["chip_scene_ts_utc"] == "2026-11-27T03:15:00Z"
    assert "chip_file" not in t and data["chips"] == 1
    sar = {s["detection_id"]: s for s in data["sar"]}
    assert sar["d2"]["target_id"] == "T0001" and "target_id" not in sar["d1"]
    assert "S1A_20261128T104500" in sar["d2"]["stem"]  # local map keeps the stem
    assert data["ui"] == {"embed": False, "standalone": False}


def test_standalone_embeds_chip_as_base64(chip_project):
    data = build_map.build(chip_project, standalone=True)["payload"]
    src = data["targets"][0]["chip_src"]
    assert src.startswith("data:image/png;base64,") and data["ui"]["standalone"] is True


def test_public_strips_stem_and_chip_fields(chip_project, monkeypatch):
    monkeypatch.setenv("DRK_PUBLIC_SALT", "test-salt")
    res = build_map.build(chip_project, public=True, standalone=True)
    html = res["path"].read_text(encoding="utf-8")
    data = _payload_from_html(res["path"])
    assert "S1A_20261128T104500" not in html and "T0001_s2" not in html and "base64," not in html
    for s in data["sar"]:
        assert "stem" not in s
    for k in data["targets"][0]:
        assert not k.startswith("chip_"), k
    assert data["chips"] == 0


def test_embed_flag_and_default_name(project, monkeypatch):
    monkeypatch.setenv("DRK_PUBLIC_SALT", "test-salt")
    res = build_map.build(project, public=True, embed=True)
    assert res["path"] == project / "outputs" / "opl_map_public_embed.html"
    assert res["payload"]["ui"]["embed"] is True
    assert build_map.main(["--base-dir", str(project), "--embed", "--out", str(project / "e.html")]) == 0
    assert _payload_from_html(project / "e.html")["ui"]["embed"] is True


def _write_s1_crop(project: Path, stem: str = "s1_test") -> Path:
    import numpy as np
    import rasterio
    from rasterio.transform import from_bounds
    d = project / "data" / "sar" / "2026-11-28"
    d.mkdir(parents=True, exist_ok=True)
    tif = d / f"{stem}.tif"
    dn = (np.random.default_rng(0).random((2, 20, 20)) * 30000).astype("uint16")
    dn[1, 5, 5] = 60000  # one bright hull
    with rasterio.open(tif, "w", driver="GTiff", width=20, height=20, count=2, dtype="uint16", crs="EPSG:4326",
                       transform=from_bounds(104.69, 1.79, 104.71, 1.81, 20, 20)) as w:
        w.write(dn)
    (d / f"{stem}.meta.json").write_text(json.dumps({"bands": ["VH", "VV"], "platform": "sentinel-1a",
        "acquisition_utc": "2026-11-28T10:45:00Z", "crop_size_m": 2000.0,
        "encoding": {"db_min": -50.0, "db_max": 20.0, "nodata_dn": 0}}))
    return tif


def test_sar_scene_quicklook_local_and_standalone(project):
    _write_s1_crop(project)
    data = build_map.build(project)["payload"]
    assert len(data["scenes"]) == 1 and data["scene_imgs"] == 1
    sc = data["scenes"][0]
    assert sc["src"] == "sar/quicklook/s1_test_quicklook.png" and sc["n_det"] == 2 and sc["band"] == "VV"
    assert sc["bounds"] == [[pytest.approx(1.79), pytest.approx(104.69)], [pytest.approx(1.81), pytest.approx(104.71)]]
    png = project / "outputs" / sc["src"]
    assert png.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
    solo = build_map.build(project, standalone=True)["payload"]["scenes"][0]
    assert solo["src"].startswith("data:image/png;base64,") and "file" not in solo


def test_public_map_has_no_sar_scenes(project, monkeypatch):
    monkeypatch.setenv("DRK_PUBLIC_SALT", "test-salt")
    _write_s1_crop(project)
    res = build_map.build(project, public=True, standalone=True)
    assert res["payload"]["scenes"] == [] and res["payload"]["scene_imgs"] == 0
    assert "quicklook" not in res["path"].read_text(encoding="utf-8").split("window.DRK_DATA = ", 1)[1].split(";</script>")[0]


def test_missing_crop_marks_scene_missing(project):
    sc = build_map.build(project)["payload"]["scenes"]
    assert len(sc) == 1 and sc[0]["missing"] is True and "src" not in sc[0]


# --------------------------------------------------------------------------- #
# Map polish: share link, vessel search, gap list CSV
# --------------------------------------------------------------------------- #
import re  # noqa: E402
import shutil  # noqa: E402
import subprocess  # noqa: E402

MAP_JS = Path(build_map.ASSETS_DIR) / "map.js"


def _js_list(name: str) -> list[str]:
    src = MAP_JS.read_text(encoding="utf-8")
    m = re.search(r"var " + name + r" = \[(.*?)\];", src, re.S)
    assert m, name
    return re.findall(r'"([^"]+)"', m.group(1))


def test_public_csv_columns_carry_no_ids_or_exact_positions():
    cols = _js_list("CSV_PUBLIC")
    banned = set(build_map.ID_FIELDS) | set(build_map.NAME_FIELDS) | set(build_map.PATH_FIELDS)
    banned |= {"lat", "lon", "end_lat", "end_lon", "start_lat", "start_lon", "gap_id", "detection_id", "target_id"}
    assert not banned & set(cols), banned & set(cols)
    assert {"lat_approx", "lon_approx"} <= set(cols)
    assert "mmsi" in _js_list("CSV_LOCAL")


def test_shell_has_search_and_tools(project):
    html = build_map.build(project)["path"].read_text(encoding="utf-8")
    assert 'id="drk-search-in"' in html and 'id="drk-search" class="drk-search" role="search" hidden' in html
    for marker in ('id: "csv"', 'id: "link"', "function readHash", "history.replaceState"):
        assert marker in html, marker
    # the search box only switches on for the local map (public payload has no vessels and public=True)
    assert "var srch = !D.public && vItems.length" in html


NODE = shutil.which("node")


@pytest.mark.skipif(NODE is None, reason="node not installed")
def test_gap_csv_text_public_and_local():
    """Run the pure CSV builder from map.js under node (no browser, no Leaflet)."""
    items = [
        {"src": "phase1", "glab": "open_water_candidate", "len": "ge", "lat": 1.8123, "lon": 104.7391,
         "rec": {"mmsi": 563000001, "vessel_name": "=HYPERLINK(\"x\")", "effective_gap_minutes": 90,
                 "gap_start_utc": "2026-11-28T10:00:00Z", "gap_end_utc": "2026-11-28T11:30:00Z",
                 "end_lat": 1.9, "end_lon": 104.8, "category_reason": "a, b"}},
        {"src": "phase3", "glab": "COVERED_AIS_GAP", "len": "unknown", "lat": 1.5, "lon": 104.25,
         "rec": {"mmsi": "Vessel #ABC123", "gap_hours": 7.5, "gap_start_utc": "2026-11-27T00:00:00Z"}},
    ]
    script = (
        "global.window = {}; global.document = { readyState: 'loading', addEventListener: function () {} };\n"
        "require(process.argv[1]);\n"
        "var items = JSON.parse(process.argv[2]);\n"
        "process.stdout.write(JSON.stringify([window.DRK_gapCsvText(items, true), window.DRK_gapCsvText(items, false)]));\n"
    )
    out = subprocess.run([NODE, "-e", script, str(MAP_JS), json.dumps(items)], capture_output=True, text=True, check=True)
    pub, loc = json.loads(out.stdout)
    assert pub["n"] == loc["n"] == 2
    p_lines = pub["text"].strip().split("\r\n")
    assert p_lines[0] == "source,label,length_class,start_utc,end_utc,duration_h,lat_approx,lon_approx"
    assert p_lines[1] == "phase3_gap_event,COVERED_AIS_GAP,unknown,2026-11-27T00:00:00Z,,7.50,1.5,104.3"  # sorted by start
    assert p_lines[2].endswith(",1.50,1.8,104.7")
    for secret in ("563000001", "Vessel #", "HYPERLINK", "1.8123", "104.7391", "1.9", "104.8"):
        assert secret not in pub["text"], secret
    l_lines = loc["text"].strip().split("\r\n")
    assert l_lines[0].startswith("source,label,mmsi,vessel_name")
    assert "563000001" in loc["text"] and "1.8123" in loc["text"]
    assert "\"'=HYPERLINK(\"\"x\"\")\"" in loc["text"]   # formula neutralised and quoted
    assert '"a, b"' in loc["text"]
