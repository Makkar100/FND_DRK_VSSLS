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
