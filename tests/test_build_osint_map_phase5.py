"""Tests for build_osint_map_phase5.py on a synthetic project folder (no network, no real AIS).

Fixtures are written with the Phase 3/4 writers' own code (ais_analytics_phase3.write_parquet,
review_queue_phase4.SCHEMA_SQL, fetch_s2_optical_phase4.OPTICAL_SQL) so on-disk types and
column names match what those phases produce.
"""
import hashlib
import json
import re
import socket
import sqlite3
import struct
import zlib
from pathlib import Path

import h3
import pandas as pd
import pytest

import ais_analytics_phase3 as a3
import build_osint_map_phase5 as p5
import fetch_s2_optical_phase4 as s2
import review_queue_phase4 as rq

T0 = pd.Timestamp("2026-11-20T00:00:00")
EVIL = "</script><img src=x onerror=alert(1)>"
CAV = json.dumps([a3.CAVEAT_OBSERVABLE, a3.CAVEAT_DRAUGHT])


def _png(w=4, h=4) -> bytes:
    def chunk(t, d):
        return struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)
    raw = b"".join(b"\x00" + b"\x80\x90\xa0" * w for _ in range(h))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b""))


def _poly(lat, lon, d=0.05):
    return {"type": "Polygon", "coordinates": [[[lon - d, lat - d], [lon + d, lat - d], [lon + d, lat + d],
                                                [lon - d, lat + d], [lon - d, lat - d]]]}


@pytest.fixture()
def project(tmp_path: Path) -> Path:
    p3 = tmp_path / "outputs" / "ais_phase3"
    p3.mkdir(parents=True)
    c1, c2 = h3.latlng_to_cell(1.9, 104.9, 7), h3.latlng_to_cell(1.5, 104.4, 7)
    hours = pd.date_range(T0, periods=48, freq="h")
    base = []
    for cell, up in ((c1, 1.0), (c2, 0.80)):
        for i, hr in enumerate(hours):
            base.append({"h3_r7": cell, "hour_utc": hr, "day_utc": hr.date(), "pings": 10 + i % 5,
                         "unique_mmsi": 3 if cell == c1 else 1, "collector_up_frac": up,
                         "baseline_unique_mmsi_7d": None, "baseline_pings_7d": None, "baseline_hours": 0})
    a3.write_parquet(pd.DataFrame(base), p3 / a3.OUT_FILES["baselines"])

    def gap(label, lat, start):
        return {"mmsi": 563000001, "gap_start_utc": start, "last_lat": lat, "last_lon": 104.9,
                "last_sog_kn": 0.3, "h3_r7": c1, "in_opl_zone": True, "gap_end_utc": start + pd.Timedelta(hours=14),
                "gap_hours": 14.0, "collector_uptime_frac": 0.99, "neighbour_cells": 7, "gap_whole_hours": 13,
                "neighbour_unique_mmsi_obs": 20.0, "neighbour_unique_mmsi_baseline": 21.0,
                "neighbour_traffic_ratio": 0.95, "gate1_uptime_ok": True, "gate2_traffic_ok": True,
                "label": label, "label_reason": "x", "length_m": 250.0, "length_class": "ge_min_length",
                "caveats_json": json.dumps([a3.CAVEAT_OBSERVABLE, a3.CAVEAT_GAP])}
    a3.write_parquet(pd.DataFrame([gap(a3.LABEL_GAP, 1.90, T0), gap(a3.LABEL_OUTAGE, 1.95, T0),
                                   gap(a3.LABEL_INSUFFICIENT, 2.00, T0),
                                   gap(a3.LABEL_GAP, 1.85, pd.Timestamp("2026-10-01"))]),
                     p3 / a3.OUT_FILES["gaps"])
    a3.write_parquet(pd.DataFrame([{
        "mmsi": 563000001, "start_utc": T0, "end_utc": T0 + pd.Timedelta(hours=8), "n_pings": 50,
        "mean_sog_kn": 0.2, "in_opl_zone": True, "h3_r7": c1, "duration_h": 8.0, "extent_m": 120.0,
        "lon": 104.92, "lat": 1.91, "label": a3.LABEL_LOITER, "length_m": 250.0, "length_class": "ge_min_length",
        "draught_before_m": 8.0, "draught_before_ts_utc": "2026-11-19T00:00:00Z", "draught_after_m": 11.4,
        "draught_after_ts_utc": "2026-11-21T00:00:00Z", "draught_delta_m": 3.4, "draught_delta_flag": True,
        "caveats_json": CAV}]), p3 / a3.OUT_FILES["loitering"])
    a3.write_parquet(pd.DataFrame([{
        "mmsi_a": 563000001, "mmsi_b": 563000009, "n_bins": 40, "min_dist_m": 60.0, "median_dist_m": 90.0,
        "in_opl_zone": True, "duration_h": 7.0, "start_utc": T0, "end_utc": T0 + pd.Timedelta(hours=7),
        "lon": 104.95, "lat": 1.93, "label": a3.LABEL_PROX, "a_length_m": 250.0, "a_length_class": "ge_min_length",
        "b_length_m": 180.0, "b_length_class": "ge_min_length", "pair_length_class": "ge_min_length",
        "a_draught_before_m": 9.0, "a_draught_before_ts_utc": None, "a_draught_after_m": 9.2,
        "a_draught_after_ts_utc": None, "a_draught_delta_m": 0.2, "a_draught_delta_flag": False,
        "b_draught_before_m": 12.0, "b_draught_before_ts_utc": None, "b_draught_after_m": 10.5,
        "b_draught_after_ts_utc": None, "b_draught_delta_m": -1.5, "b_draught_delta_flag": True,
        "draught_delta_flag": True, "caveats_json": CAV}]), p3 / a3.OUT_FILES["proximity"])
    (p3 / a3.OUT_FILES["geojson"]).write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "geometry": {"type": "Point", "coordinates": [104.9, 1.9]},
         "properties": {"event_kind": "gap", "label": a3.LABEL_GAP, "mmsi": 1, "gap_hours": 13.0,
                        "gap_start_utc": "2026-11-20T00:00:00Z", "caveats_json": "[]"}}]}))
    (p3 / a3.OUT_FILES["summary"]).write_text("{}")

    masks = tmp_path / "masks"
    masks.mkdir()
    (masks / "anchorages.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "geometry": _poly(1.3, 104.1), "properties": {"zone_id": "anch", "zone_type": "anchorage"}},
        {"type": "Feature", "geometry": _poly(1.9, 104.9),
         "properties": {"zone_id": "opl_east_main", "name": "OPL main", "zone_type": "opl_waiting"}},
        {"type": "Feature", "geometry": _poly(1.5, 104.6),
         "properties": {"zone_id": "opl_east_tg_penyusop", "name": "OPL inner", "zone_type": "opl_waiting"}}]}))
    (masks / "anchorages_phase3.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "geometry": _poly(1.9, 104.9),
         "properties": {"zone_id": "opl_east_main", "source": "anchorages.geojson (v0, read-only)",
                        "zone_type": "opl_waiting", "is_opl_zone": True}},
        {"type": "Feature", "geometry": _poly(1.35, 104.2),
         "properties": {"zone_id": "emp_001", "source": "ais_dbscan", "zone_type": "anchorage",
                        "is_opl_zone": False, "suppress_open_water_alerts": True}}]}))
    (masks / "manual_infra_mask.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": []}))
    (masks / "osm_coast_ports.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": []}))

    qdir = tmp_path / "outputs" / "review_queue"
    (qdir / "optical").mkdir(parents=True)
    (qdir / "evidence").mkdir()
    chip = qdir / "optical" / "s2_l2a_T0001_20261119T030000Z_5km_rgb.png"
    chip.write_bytes(_png())
    chip.with_name(chip.name[:-4] + ".meta.json").write_text(json.dumps({"cloud_cover_pct": 4.2}))
    (qdir / "evidence" / "T0001.json").write_text(json.dumps({"caveats_json": ["Evidence caveat one."]}))
    con = sqlite3.connect(qdir / "review_queue.sqlite")
    con.executescript(rq.SCHEMA_SQL)
    con.executescript(s2.OPTICAL_SQL)
    ins = ("INSERT INTO review_queue (target_id, lat, lon, centroid_spread_m, heading_var_deg, first_seen_ts, "
           "last_seen_ts, pass_count, pass_hit_rate, s2_optical_chip_path, optical_status, disposition, "
           "reviewer_notes, classification_prior, evidence_bundle_path) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")
    con.execute(ins, ("T0001", 1.95, 105.0, 120.0, 31.5, "2026-11-08T22:40:00Z", "2026-11-20T22:40:00Z", 4, 1.0,
                      str(chip), "CLEAR", "PENDING", EVIL, "LIKELY_STATIONARY_VESSEL",
                      str(qdir / "evidence" / "T0001.json")))
    con.execute(ins, ("T0002", 2.10, 105.2, 20.0, 2.0, "2026-11-08T22:40:00Z", "2026-11-20T22:40:00Z", 4, 1.0,
                      None, "CLOUD_BLOCKED", "DEFERRED_CLOUD_COVER", None, "LIKELY_UNLISTED_INFRA", None))
    con.execute(ins, ("T0003", 2.20, 105.3, 300.0, None, "2026-11-08T22:40:00Z", "2026-11-20T22:40:00Z", 3, 0.75,
                      "/elsewhere/vm/s2_l2a_T0003_x.png", "CLEAR", "PENDING", None, "AMBIGUOUS", None))
    con.execute("INSERT INTO target_meta (target_id, mean_aspect_ratio, confidence) VALUES ('T0001', 5.2, 'Medium')")
    for i, ts in enumerate(("2026-11-08T22:40:00Z", "2026-11-14T22:40:00Z", "2026-11-20T22:40:00Z")):
        con.execute("INSERT INTO target_sightings (target_id, pass_ts_utc, est_length_m, est_width_m) "
                    "VALUES ('T0002', ?, 60, 30)", (ts,))
    con.execute("INSERT INTO optical_checks (target_id, run_utc, ref_ts_utc, optical_status, scene_ts_utc, "
                "cloud_cover_pct) VALUES ('T0001', '2026-11-21T00:00:00Z', '2026-11-20T22:40:00Z', 'CLEAR', "
                "'2026-11-19T03:00:00Z', 3.1)")
    con.commit()
    con.close()
    return tmp_path


def _hashes(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file() and "map_phase5" not in p.parts}


def _overlays(html: str) -> dict[str, str]:
    """Layer-control overlay name -> Folium JS variable."""
    m = re.search(r'overlays\s*:\s*\{(.*?)\}', html, re.S)
    return dict(re.findall(r'"([^"]+)"\s*:\s*(feature_group_\w+)', m.group(1)))


def _run(project, *flags):
    assert p5.main(["--base-dir", str(project), *flags]) == 0
    out = project / "outputs" / "map_phase5"
    return out, (out / p5.HTML_NAME).read_text(encoding="utf-8")


def test_full_build_layers_and_popups(project):
    out, html = _run(project)
    meta = json.loads((out / p5.META_NAME).read_text())
    c = meta["counts"]
    assert (c["opl_zones"], c["hybrid_anchorages"], c["h3_cells"], c["h3_low_uptime"]) == (2, 1, 2, 1)
    assert (c["covered_gap"], c["receiver_outage"], c["insufficient_data"]) == (2, 1, 1)
    assert (c["loitering"], c["proximity"], c["draught_badges"], c["sar"]) == (1, 1, 2, 3)
    assert (c["chips_found"], c["chips_missing"]) == (1, 1)
    assert "World_Light_Gray_Base" in html and "World_Dark_Gray_Base" in html
    assert "cartocdn" not in html and "API KEY" not in html.upper().replace("_", " ")
    assert "Δ draught +3.4 m" in html and "Δ draught -1.5 m" in html
    assert "Evidence caveat one." in html and "AIS draught (ais_static.draught_m)" in html
    assert "chips/s2_l2a_T0001_20261119T030000Z_5km_rgb.png" in html
    assert (out / "chips" / "s2_l2a_T0001_20261119T030000Z_5km_rgb.png").is_file()
    assert "L/W ratio" in html and "5.20" in html and "2.00" in html  # meta ratio; sightings 60/30
    assert "31.5°" in html and "3.1 %" in html and "-1.8 d" in html
    assert "S2 chip listed in the review queue but not found" in html
    assert 'id="p5-kpi"' in html.replace("'", '"') and 'id="p5-filter"' in html.replace("'", '"')
    for v in ("optical_status", "prior", "disposition"):
        assert f"data-f='{v}'" in html
    assert EVIL not in html and "&lt;/script&gt;&lt;img" in html


def test_outage_layers_default_off(project):
    _, html = _run(project)
    ov = _overlays(html)
    off = {n: v for n, v in ov.items() if n.startswith(("RECEIVER_OUTAGE", "INSUFFICIENT_DATA"))}
    on = {n: v for n, v in ov.items() if n.startswith(("COVERED_AIS_GAP", "OPEN_WATER", "SAR", "H3", "OPL"))}
    assert len(off) == 2 and len(on) == 6
    for var in off.values():
        assert not re.search(rf"\b{var}\.addTo\(", html)
    for var in on.values():
        assert re.search(rf"\b{var}\.addTo\(", html)
    # belt and braces: the page also removes them from the map on load, so they render unchecked
    m = re.search(r"\[(feature_group_\w+(?:, feature_group_\w+)*)\]\.forEach\(function\(g\)\{ if \(map\.hasLayer", html)
    assert m and set(m.group(1).split(", ")) == set(off.values())


def test_missing_layers_and_chips(project):
    p3 = project / "outputs" / "ais_phase3"
    (p3 / a3.OUT_FILES["loitering"]).unlink()
    (p3 / a3.OUT_FILES["baselines"]).unlink()
    (project / "masks" / "anchorages_phase3.geojson").unlink()
    for f in (project / "outputs" / "review_queue" / "optical").glob("*.png"):
        f.unlink()
    out, html = _run(project)
    meta = json.loads((out / p5.META_NAME).read_text())
    assert set(meta["missing_layers"]) == {"loitering", "baselines", "hybrid_anchorages"}
    assert meta["counts"]["loitering"] == 0 and meta["counts"]["h3_cells"] == 0
    assert meta["counts"]["chips_found"] == 0 and meta["counts"]["chips_missing"] == 2
    assert "No Sentinel-2 chip" in html and not (out / "chips").exists()
    # empty H3 layer: no ramp, no 'single class' placeholder
    assert "single class" not in html and "H3 r7 median unique MMSI" not in html


def test_gap_parquet_missing_falls_back_to_geojson(project):
    (project / "outputs" / "ais_phase3" / a3.OUT_FILES["gaps"]).unlink()
    res = p5.build(project)
    assert res["counts"]["covered_gap"] == 1 and "gaps" not in res["missing_layers"]


def test_no_phase3_or_phase4_outputs_at_all(tmp_path):
    (tmp_path / "masks").mkdir()
    res = p5.build(tmp_path)
    assert res["html"].is_file()
    assert {"gaps", "loitering", "proximity", "baselines", "review_queue", "opl_zones"} <= set(res["missing_layers"])


def test_standalone_embeds_chips(project):
    out, html = _run(project, "--standalone")
    assert "data:image/png;base64," in html
    assert "src='chips/" not in html and not (out / "chips").exists()
    assert json.loads((out / p5.META_NAME).read_text())["flags"]["standalone"] is True


def test_anonymize_paths(project):
    out, html = _run(project, "--anonymize-paths", "--standalone")
    meta_txt = (out / p5.META_NAME).read_text()
    host = socket.gethostname()
    for text in (html, meta_txt):
        assert str(project) not in text and str(Path.home()) not in text
        assert "/elsewhere/vm" not in text and "/Users/" not in text
        if len(host) >= 3:
            assert host.lower() not in text.lower()
    assert "s2_l2a_T0001_20261119T030000Z_5km_rgb.png" in html  # basename kept
    meta = json.loads(meta_txt)
    assert "base_dir" not in meta and "host" not in meta
    assert meta["inputs"]["anchorages_v0"]["file"] == "anchorages.geojson"


def test_not_anonymized_keeps_paths(project):
    out, html = _run(project)
    assert "/elsewhere/vm/s2_l2a_T0003_x.png" in html
    assert json.loads((out / p5.META_NAME).read_text())["base_dir"] == str(project.resolve())


def test_inputs_untouched_sha256(project):
    before = _hashes(project)
    masks_before = {n: hashlib.sha256((project / "masks" / n).read_bytes()).hexdigest()
                    for n in ("anchorages.geojson", "anchorages_phase3.geojson", "manual_infra_mask.geojson",
                              "osm_coast_ports.geojson")}
    for flags in ((), ("--standalone",), ("--anonymize-paths",), ("--dry-run",),
                  ("--min-date", "2026-11-01", "--max-date", "2026-11-30")):
        _run(project, *flags)
    assert _hashes(project) == before
    for n, h in masks_before.items():
        assert hashlib.sha256((project / "masks" / n).read_bytes()).hexdigest() == h
    meta = json.loads((project / "outputs" / "map_phase5" / p5.META_NAME).read_text())
    assert meta["inputs"]["anchorages_v0"]["sha256"] == masks_before["anchorages.geojson"]
    assert meta["inputs"]["manual_mask"]["sha256"] == masks_before["manual_infra_mask.geojson"]


def test_dry_run_writes_nothing(project, capsys):
    assert p5.main(["--base-dir", str(project), "--dry-run"]) == 0
    assert not (project / "outputs" / "map_phase5").exists()
    out = capsys.readouterr().out
    assert "schemas: OK" in out and re.search(r"sar\s+3", out)


def test_schema_mismatch_fails(project, capsys):
    path = project / "outputs" / "ais_phase3" / a3.OUT_FILES["loitering"]
    df = pd.read_parquet(path).drop(columns=["draught_delta_m"])
    df.to_parquet(path)
    assert p5.main(["--base-dir", str(project), "--dry-run"]) == 2
    assert "draught_delta_m" in capsys.readouterr().err


def test_date_filter(project):
    res = p5.build(project, min_date="2026-11-01", max_date="2026-11-30", dry_run=True)
    assert res["counts"]["covered_gap"] == 1  # the 2026-10-01 gap is out
    res = p5.build(project, min_date="2026-11-22", dry_run=True)
    assert res["counts"]["sar"] == 0 and res["counts"]["loitering"] == 0 and res["counts"]["h3_cells"] == 0


@pytest.mark.parametrize("sub", ["masks", "outputs/ais_phase3", "outputs/review_queue/x", "outputs", "."])
def test_refuses_protected_output_dirs(project, sub):
    with pytest.raises(p5.MapError):
        p5.build(project, output_dir=project / sub, dry_run=True)


def test_carto_only_with_key_and_never_when_anonymized(project, monkeypatch):
    monkeypatch.setenv("CARTO_API_KEY", "k-test-123")
    _, html = _run(project)
    assert "cartocdn" in html and "key=k-test-123" in html and "World_Light_Gray_Base" in html
    _, html = _run(project, "--anonymize-paths")
    assert "cartocdn" not in html and "k-test-123" not in html


def test_layer_control_offset_and_ui_polish(project):
    _, html = _run(project)
    assert "getElementById('p5-kpi')" in html and ".leaflet-top" in html  # controls pushed below KPI strip
    assert '"collapsed": false' in html
    assert "accent-color: #1f2937" in html
    assert re.search(r"#p5-legend \{ bottom: (\d+)px", html) and int(
        re.search(r"#p5-legend \{ bottom: (\d+)px", html).group(1)) >= 48


def test_fit_bounds_tight_to_loaded_zones(project):
    res = p5.build(project, dry_run=True)
    (s, w), (n, e) = res["bounds"]
    # fixture extent: hybrid anchorage SW corner (1.30, 104.15) to SAR target T0003 (2.20, 105.30), +0.02 pad
    assert (s, w, n, e) == pytest.approx((1.28, 104.13, 2.22, 105.32), abs=1e-6)
    assert (n - s) < (p5.AOI_NE[0] - p5.AOI_SW[0]) and (e - w) < (p5.AOI_NE[1] - p5.AOI_SW[1])
    _, html = _run(project)
    assert f"[[{s}, {w}], [{n}, {e}]]" in html and '"padding": [24, 24]' in html


def test_fit_bounds_falls_back_to_aoi_when_empty(tmp_path):
    (tmp_path / "masks").mkdir()
    assert p5.build(tmp_path, dry_run=True)["bounds"] == [list(p5.AOI_SW), list(p5.AOI_NE)]


def test_client_side_date_filter(project):
    res = p5.build(project, dry_run=True)
    assert res["date_extent"] == ["2026-10-01", "2026-11-20"]
    _, html = _run(project)
    assert "id='p5-date-lo' value='2026-10-01'" in html and "id='p5-date-hi' value='2026-11-20'" in html
    assert '"t0":"2026-11-08","t1":"2026-11-20"' in html  # SAR target span carried to the client
    assert "function inRange(p, a, b)" in html


def test_embed_mode(project):
    out, html = _run(project, "--embed")
    assert "p5-embed" in html and '"collapsed": true' in html
    assert "DRK VSSL · Phase 5</div>" not in html  # no title block
    assert "p5-panel p5-collapsed" in html
    assert json.loads((out / p5.META_NAME).read_text())["flags"]["embed"] is True


def test_demo_map(project):
    before = _hashes(project)
    assert p5.main(["--base-dir", str(project), "--demo"]) == 0
    out = project / "outputs" / "map_phase5"
    html = (out / p5.DEMO_HTML_NAME).read_text(encoding="utf-8")
    meta = json.loads((out / p5.DEMO_META_NAME).read_text())
    c = meta["counts"]
    assert meta["demo"] is True and meta["inputs"] == {}
    assert c["h3_cells"] > 50 and c["h3_low_uptime"] > 0
    assert c["covered_gap"] and c["receiver_outage"] and c["insufficient_data"]
    assert c["loitering"] and c["proximity"] and c["draught_badges"] >= 2
    assert c["sar"] == 9 and c["chips_found"] == 5 and c["chips_missing"] == 0
    assert html.count("data:image/png;base64,") == 5 and not (out / "chips").exists()
    assert "DEMO · synthetic data" in html and "/p5demo_" not in html and str(project) not in html
    assert not (out / p5.HTML_NAME).exists()  # the real map is not touched
    assert _hashes(project) == before  # nothing outside outputs/map_phase5 changed


def test_placeholder_chip_is_500px_png():
    blob = p5.placeholder_chip("vessel", 1)
    assert blob[:8] == b"\x89PNG\r\n\x1a\n"
    w, h = struct.unpack(">II", blob[16:24])
    assert (w, h) == (500, 500)
