"""Offline tests for match_sar_ais_phase2b.py on synthetic Parquet files."""
import json
import math
import warnings
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyproj import Transformer

import detect_sar_phase2a as d
import fetch_sar_phase2a as sar
import match_sar_ais_phase2b as m

CENTER = (1.85, 104.75)
PASS = datetime(2026, 11, 27, 22, 45, 12, tzinfo=timezone.utc)
PASS_S = "2026-11-27T22:45:12Z"
BBOX = sar.bbox_around(*CENTER)
TO_M = Transformer.from_crs("EPSG:4326", "EPSG:32648", always_xy=True)
TO_LL = Transformer.from_crs("EPSG:32648", "EPSG:4326", always_xy=True)
CX, CY = TO_M.transform(CENTER[1], CENTER[0])
TS = pa.timestamp("ms", tz="UTC")

POS_SCHEMA = pa.schema([("ts_utc", TS), ("mmsi", pa.int64()), ("lat", pa.float64()), ("lon", pa.float64()),
                        ("sog_kn", pa.float64()), ("cog_deg", pa.float64()), ("true_heading", pa.int32()),
                        ("nav_status", pa.int32()), ("h3_r7", pa.string())])
STATIC_SCHEMA = pa.schema([("ts_utc", TS), ("mmsi", pa.int64()), ("imo", pa.int64()),
                           ("vessel_name", pa.string()), ("callsign", pa.string()), ("ship_type", pa.int32()),
                           ("dim_a", pa.int32()), ("dim_b", pa.int32()), ("dim_c", pa.int32()),
                           ("dim_d", pa.int32()), ("length_m", pa.int32()), ("beam_m", pa.int32()),
                           ("draught_m", pa.float64()), ("destination", pa.string()), ("flag_mid", pa.string())])
HEALTH_SCHEMA = pa.schema([("ts_utc", TS), ("connection_state", pa.string()), ("pings_received", pa.int64()),
                           ("unique_mmsis", pa.int64()), ("buffer_rows", pa.int64()),
                           ("disconnect_reason", pa.string()), ("reconnect_attempts", pa.int64()),
                           ("unsynced_files_48h", pa.int64())])


@pytest.fixture(autouse=True)
def quiet_missing_layers():
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="mask layer missing")
        yield


# ---------------------------------------------------------------- helpers
def ll(dx_m, dy_m):
    """lat, lon of a point dx (east) / dy (north) metres from crop center."""
    lon, lat = TO_LL.transform(CX + dx_m, CY + dy_m)
    return float(lat), float(lon)


def xy(lat, lon):
    x, y = TO_M.transform(lon, lat)
    return x - CX, y - CY


def ping(mmsi, dt_min, dx, dy, sog=0.0, cog=0.0):
    lat, lon = ll(dx, dy)
    return {"ts_utc": PASS + timedelta(minutes=dt_min), "mmsi": mmsi, "lat": lat, "lon": lon,
            "sog_kn": sog, "cog_deg": cog, "true_heading": None, "nav_status": 0, "h3_r7": None}


def static(mmsi, length, beam, name="TEST", ship_type=80, dt_min=-600):
    return {"ts_utc": PASS + timedelta(minutes=dt_min), "mmsi": mmsi, "imo": None, "vessel_name": name,
            "callsign": None, "ship_type": ship_type, "dim_a": None, "dim_b": None, "dim_c": None,
            "dim_d": None, "length_m": length, "beam_m": beam, "draught_m": None,
            "destination": None, "flag_mid": None}


def det(dx, dy, length=200.0, width=40.0, merged=None, edge=False, pass_ts=PASS_S, chip="x.tif"):
    lat, lon = ll(dx, dy)
    return {"detection_id": f"s1d_{dx:.0f}_{dy:.0f}", "pass_ts_utc": pass_ts, "orbit_direction": "DESC",
            "source_scene_id": "S1A_TEST", "lat": lat, "lon": lon, "h3_r7": "x",
            "est_length_m": length, "est_width_m": width, "est_heading_deg": 0.0,
            "vh_peak_db": 0.0, "vv_peak_db": 5.0, "cfar_ratio_db": 20.0, "pixel_count": 50,
            "touches_edge": edge, "possible_merged_pair": (width >= 90) if merged is None else merged,
            "chip_path": chip}


def write_ais(root, positions, statics=(), health=None):
    pdir = root / "ais" / "ais_positions" / "date=2026-11-27"
    sdir = root / "ais" / "ais_static" / "date=2026-11-27"
    pdir.mkdir(parents=True)
    sdir.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(list(positions), schema=POS_SCHEMA), pdir / "ais_positions_22.parquet")
    pq.write_table(pa.Table.from_pylist(list(statics), schema=STATIC_SCHEMA), sdir / "ais_static.parquet")
    if health is not None:
        hdir = root / "ais" / "collector_health" / "date=2026-11-27"
        hdir.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(list(health), schema=HEALTH_SCHEMA), hdir / "collector_health_22.parquet")
    return root / "ais"


def write_dets(root, rows, name="detections_s1_grd_test.parquet", params=None):
    schema = d._schema()
    t = pa.Table.from_pylist(rows, schema=schema) if rows else schema.empty_table()
    t = t.replace_schema_metadata({b"drk_vssl": json.dumps(params or {"pass_ts_utc": PASS_S}).encode()})
    p = root / name
    pq.write_table(t, p)
    return p


def heartbeats(start_min=-20, end_min=20, step_s=60, state="connected", skip=()):
    out, t = [], PASS + timedelta(minutes=start_min)
    while t <= PASS + timedelta(minutes=end_min):
        if not any(a <= (t - PASS).total_seconds() / 60 < b for a, b in skip):
            out.append({"ts_utc": t, "connection_state": state, "pings_received": 1, "unique_mmsis": 1,
                        "buffer_rows": 0, "disconnect_reason": None, "reconnect_attempts": 0,
                        "unsynced_files_48h": 0})
        t += timedelta(seconds=step_s)
    return out


def run(tmp_path, dets, positions, statics=(), health=None, **kw):
    ais = write_ais(tmp_path, positions, statics, health)
    p = write_dets(tmp_path, dets)
    kw.setdefault("bbox", BBOX)
    return m.run(p, ais_dir=ais, out_dir=tmp_path / "out", mask_dir=tmp_path / "nomasks", **kw)


def by_id(res):
    return {r["detection_id"]: r for r in res["rows"]}


def truth(res):
    return {t["mmsi"]: t for t in res["truth"]}


# ---------------------------------------------------------------- constants
def test_constants_pre_registered():
    assert m.MIN_HULL_LENGTH_M == 120.0
    assert m.AIS_MATCH_WINDOW_MIN == 15.0
    assert m.AIS_MATCH_RADIUS_M == 400.0
    assert m.PERSISTENT_MIN_PASSES == 3 and m.PERSISTENT_LAST_N_PASSES == 4
    assert m.PERSISTENT_WATCH_CIRCLE_M == 500.0


# ---------------------------------------------------------------- position estimation
def _pos_df(rows):
    df = pa.Table.from_pylist(rows, schema=POS_SCHEMA).to_pandas()
    return m._ts_col(df)


def test_two_sided_linear_interpolation():
    # -5 min at (0,0), +10 min at (1500, 0): at pass -> 1/3 of the way = 500 m east
    est = m.estimate_positions(_pos_df([ping(1, -5, 0, 0, sog=99, cog=180), ping(1, 10, 1500, 0)]),
                               m.parse_utc(PASS_S))
    r = est.iloc[0]
    assert r["position_method"] == "interpolated"
    x, y = xy(r["lat"], r["lon"])
    assert x == pytest.approx(500, abs=2) and y == pytest.approx(0, abs=2)
    assert r["ais_time_offset_sec"] == pytest.approx(300.0)   # nearest ping 5 min BEFORE pass


def test_one_sided_dead_reckoning_forward_and_backward():
    pts = m.parse_utc(PASS_S)
    # forward: ping 10 min before, 10 kn east -> 10*1852/6 = 3086.7 m east
    est = m.estimate_positions(_pos_df([ping(1, -10, 0, 0, sog=10, cog=90)]), pts).iloc[0]
    assert est["position_method"] == "dead_reckoned_forward"
    x, y = xy(est["lat"], est["lon"])
    assert x == pytest.approx(3086.7, abs=5) and y == pytest.approx(0, abs=5)
    assert est["ais_time_offset_sec"] == pytest.approx(600.0)
    # backward: ping 6 min AFTER pass, heading north 12 kn -> was 2222.4 m south
    est = m.estimate_positions(_pos_df([ping(2, 6, 0, 0, sog=12, cog=0)]), pts).iloc[0]
    assert est["position_method"] == "dead_reckoned_backward"
    x, y = xy(est["lat"], est["lon"])
    assert y == pytest.approx(-2222.4, abs=5) and x == pytest.approx(0, abs=5)
    assert est["ais_time_offset_sec"] == pytest.approx(-360.0)


def test_interpolation_differs_from_one_sided_dr():
    """Same first ping; with an after-ping the track bends, so interpolation wins over DR."""
    pts = m.parse_utc(PASS_S)
    a = ping(1, -5, 0, 0, sog=10, cog=90)
    dr = m.estimate_positions(_pos_df([a]), pts).iloc[0]
    it = m.estimate_positions(_pos_df([a, ping(1, 5, 0, 1000, sog=10, cog=0)]), pts).iloc[0]
    assert dr["position_method"] == "dead_reckoned_forward"
    assert it["position_method"] == "interpolated"
    assert xy(dr["lat"], dr["lon"])[0] == pytest.approx(1543.3, abs=5)
    assert xy(it["lat"], it["lon"])[1] == pytest.approx(500, abs=3)


def test_exact_ping_and_stationary_without_cog():
    pts = m.parse_utc(PASS_S)
    r = m.estimate_positions(_pos_df([ping(1, 0, 100, 100, sog=np.nan, cog=np.nan)]), pts).iloc[0]
    assert r["position_method"] == "exact" and r["ais_time_offset_sec"] == 0
    r = m.estimate_positions(_pos_df([ping(2, -8, 0, 0, sog=0.0, cog=np.nan)]), pts).iloc[0]
    assert r["position_method"] == "dead_reckoned_forward"
    assert xy(r["lat"], r["lon"])[0] == pytest.approx(0, abs=1)


@pytest.mark.parametrize("sog,cog,method", [(np.nan, 90.0, "skipped_invalid_sog"),
                                            (102.3, 90.0, "skipped_invalid_sog"),
                                            (-1.0, 90.0, "skipped_invalid_sog"),
                                            (8.0, np.nan, "skipped_invalid_cog"),
                                            (8.0, 360.0, "skipped_invalid_cog")])
def test_one_sided_skips_invalid_sog_cog(sog, cog, method):
    r = m.estimate_positions(_pos_df([ping(1, -5, 0, 0, sog=sog, cog=cog)]), m.parse_utc(PASS_S)).iloc[0]
    assert r["position_method"] == method
    assert not np.isfinite(r["lat"])


def test_ping_20_min_away_is_not_matched(tmp_path):
    res = run(tmp_path, [det(0, 0)], [ping(5, -20, 0, 0, sog=0.0, cog=0.0), ping(5, 20, 0, 0)],
              [static(5, 200, 32)])
    r = res["rows"][0]
    assert r["label"] == m.LABEL_UNMATCHED and r["matched_mmsi"] is None
    assert res["summary"]["n_ais_vessels"] == 0     # outside +/- 15 min: never loaded


def test_ping_at_exactly_15_min_is_used(tmp_path):
    res = run(tmp_path, [det(0, 0)], [ping(5, -15, 0, 0, sog=0.0, cog=0.0)], [static(5, 200, 32)])
    assert res["rows"][0]["label"] == m.LABEL_MATCHED


# ---------------------------------------------------------------- matching
def test_one_to_one_no_double_claim(tmp_path):
    # det1 (0,0), det2 (300,0); AIS p at (100,0), q at (-250,0).
    # Greedy nearest gives det1->p and leaves det2 with q at 550 m (no match).
    # Optimal 1-to-1 gives det1->q (250 m), det2->p (200 m): both matched, distinct MMSI.
    dets = [det(0, 0), det(300, 0)]
    pos = [ping(111, 0, 100, 0), ping(222, 0, -250, 0)]
    res = run(tmp_path, dets, pos, [static(111, 180, 30), static(222, 190, 32)])
    rows = by_id(res)
    a, b = rows["s1d_0_0"], rows["s1d_300_0"]
    assert a["label"] == b["label"] == m.LABEL_MATCHED
    assert {a["matched_mmsi"], b["matched_mmsi"]} == {111, 222}
    assert a["matched_mmsi"] == 222 and a["match_distance_m"] == pytest.approx(250, abs=2)
    assert b["matched_mmsi"] == 111 and b["match_distance_m"] == pytest.approx(200, abs=2)


def test_two_dets_one_ais_only_one_claims(tmp_path):
    res = run(tmp_path, [det(0, 0), det(150, 0)], [ping(111, 0, 20, 0)], [static(111, 200, 32)])
    labels = sorted(r["label"] for r in res["rows"])
    assert labels == [m.LABEL_MATCHED, m.LABEL_UNMATCHED]
    claimed = [r for r in res["rows"] if r["label"] == m.LABEL_MATCHED][0]
    assert claimed["detection_id"] == "s1d_0_0"


def test_match_radius_boundary():
    pairs, _ = m.match_one_to_one(np.array([[0.0, 0.0]]), np.array([[400.0, 0.0]]))
    assert len(pairs) == 1
    pairs, _ = m.match_one_to_one(np.array([[0.0, 0.0]]), np.array([[400.5, 0.0]]))
    assert pairs == []
    pairs, dist = m.match_one_to_one(np.zeros((0, 2)), np.array([[1.0, 1.0]]))
    assert pairs == [] and dist.shape == (0, 1)


def test_bright_target_no_ais_is_unmatched(tmp_path):
    res = run(tmp_path, [det(0, 0, length=250, width=45)], [ping(9, 0, 1500, 1500)], [static(9, 200, 32)])
    r = res["rows"][0]
    assert r["label"] == "UNMATCHED_SAR_TARGET"
    assert r["matched_mmsi"] is None and r["match_distance_m"] is None
    assert r["possible_unmatched_sts_partner"] is False
    assert r["nearest_ais_m"] == pytest.approx(math.hypot(1500, 1500), abs=3)
    assert any("no AIS position within 400 m" in c for c in json.loads(r["caveats_json"]))


# ---------------------------------------------------------------- STS
def test_merged_sts_blob_matched_to_45m_beam_tanker(tmp_path):
    res = run(tmp_path, [det(0, 0, length=330, width=110)], [ping(777, -3, 0, 0, sog=0.2, cog=10)],
              [static(777, 330, 45, name="BIG TANKER")])
    r = res["rows"][0]
    assert r["label"] == m.LABEL_MATCHED and r["matched_mmsi"] == 777
    assert r["possible_merged_pair"] is True
    assert r["possible_unmatched_sts_partner"] is True
    cav = " ".join(json.loads(r["caveats_json"]))
    assert "110 m" in cav and "45 m" in cav and "second hull" in cav
    for word in ("illegal", "dark", "smuggl", "sanction"):
        assert word not in cav.lower()


@pytest.mark.parametrize("label,merged,width,beam,want", [
    (m.LABEL_MATCHED, False, 85.0, 45.0, True),    # 85 >= 1.8*45 = 81
    (m.LABEL_MATCHED, False, 60.0, 45.0, False),
    (m.LABEL_MATCHED, False, 200.0, None, False),  # no beam -> width rule off
    (m.LABEL_MATCHED, True, 60.0, None, True),     # Phase 2A merged flag alone
    (m.LABEL_UNMATCHED, True, 120.0, 45.0, False),
])
def test_sts_flag_rules(label, merged, width, beam, want):
    assert m.sts_flag(label, merged, width, beam) is want


# ---------------------------------------------------------------- recall truth
def test_missed_ais_ge_120m_recorded_for_recall(tmp_path):
    mdir = tmp_path / "masks"
    mdir.mkdir()
    a, b = ll(1500, -1500), ll(1700, -1300)
    ring = [[a[1], a[0]], [b[1], a[0]], [b[1], b[0]], [a[1], b[0]], [a[1], a[0]]]
    (mdir / "manual_infra_mask.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {}, "geometry": {"type": "Polygon", "coordinates": [ring]}}]}))
    pos = [ping(1, 0, 0, 0),              # matched
           ping(2, 0, -1500, 1500),       # 250 m, nothing there -> missed
           ping(3, 0, 1500, 1500),        # unknown length
           ping(4, 0, -1500, -1500),      # 80 m
           ping(5, 0, 1600, -1400),       # inside manual mask
           ping(6, 0, 4000, 0)]           # outside 5 km crop, inside buffer
    sta = [static(1, 200, 32), static(2, 250, 40), static(3, None, None), static(4, 80, 14),
           static(5, 300, 50), static(6, 300, 50)]
    ais = write_ais(tmp_path, pos, sta)
    p = write_dets(tmp_path, [det(0, 0)])
    res = m.run(p, ais_dir=ais, out_dir=tmp_path / "out", mask_dir=mdir, bbox=BBOX)
    t = truth(res)
    assert t[1]["recall_class"] == "MATCHED_SAR" and t[1]["matched_detection_id"] == "s1d_0_0"
    assert t[2]["recall_class"] == "MISSED_GE_MIN_LENGTH" and t[2]["in_crop"] and not t[2]["in_masked_area"]
    assert t[3]["recall_class"] == "UNMATCHED_UNKNOWN_LENGTH" and t[3]["is_unknown_length"] is True
    assert t[4]["recall_class"] == "BELOW_MIN_LENGTH"
    assert t[5]["recall_class"] == "IN_MASKED_AREA"
    assert t[6]["recall_class"] == "OUTSIDE_CROP" and t[6]["in_crop"] is False
    s = res["summary"]
    assert s["n_missed_ais_ge_min"] == 1 and s["n_unmatched_unknown_length"] == 1
    assert s["n_ais_ge_min_in_crop_matched"] == 1
    tt = pq.read_table(res["paths"][2]).to_pylist()
    assert {r["mmsi"]: r["recall_class"] for r in tt}[2] == "MISSED_GE_MIN_LENGTH"


def test_unknown_length_kept_and_tagged_on_match(tmp_path):
    res = run(tmp_path, [det(0, 0)], [ping(42, 0, 50, 0)], [static(42, 0, 0)])
    r = res["rows"][0]
    assert r["label"] == m.LABEL_MATCHED and r["is_unknown_length"] is True
    assert r["ais_length_m"] is None or not np.isfinite(r["ais_length_m"])
    assert "no length" in r["caveats_json"]


def test_static_latest_non_null_per_field(tmp_path):
    rows = [static(7, 150, 25, name="OLD", dt_min=-900), static(7, None, None, name="NEW", dt_min=-60)]
    f = tmp_path / "s.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=STATIC_SCHEMA), f)
    s = m.load_static([f])
    assert s.loc[7, "vessel_name"] == "NEW"
    assert s.loc[7, "length_m"] == 150 and s.loc[7, "beam_m"] == 25


# ---------------------------------------------------------------- coverage
def test_coverage_verified_true_false_none(tmp_path):
    pts = m.parse_utc(PASS_S)
    ok = m._ts_col(pa.Table.from_pylist(heartbeats(), schema=HEALTH_SCHEMA).to_pandas())
    assert m.coverage_check(ok, pts)[0] is True
    gap = m._ts_col(pa.Table.from_pylist(heartbeats(skip=[(-2, 3)]), schema=HEALTH_SCHEMA).to_pandas())
    v, why = m.coverage_check(gap, pts)
    assert v is False and "gap" in why
    bad = heartbeats()
    bad[20]["connection_state"] = "backoff"
    bad = m._ts_col(pa.Table.from_pylist(bad, schema=HEALTH_SCHEMA).to_pandas())
    assert m.coverage_check(bad, pts)[0] is False
    assert m.coverage_check(None, pts)[0] is None


def test_coverage_flows_to_outputs(tmp_path):
    res = run(tmp_path, [det(0, 0)], [ping(1, 0, 0, 0)], [static(1, 200, 32)], health=heartbeats())
    assert res["rows"][0]["coverage_verified"] is True
    assert res["truth"][0]["coverage_verified"] is True
    assert "coverage not verified" not in res["rows"][0]["caveats_json"]


# ---------------------------------------------------------------- IO / outputs
def test_outputs_names_schema_geojson(tmp_path):
    res = run(tmp_path, [det(0, 0, width=110), det(2000, 2000)], [ping(1, 0, 0, 0)], [static(1, 300, 45)])
    pq_path, gj_path, truth_path = res["paths"]
    assert pq_path.name == "matched_s1_grd_test.parquet"
    assert gj_path.name == "matched_s1_grd_test.geojson"
    assert truth_path.name == "ais_truth_s1_grd_test.parquet"
    t = pq.read_table(pq_path)
    for c in d._schema().names:
        assert c in t.column_names, c
    for c in ["matched_mmsi", "match_distance_m", "ais_time_offset_sec", "ais_length_m", "ais_beam_m",
              "is_unknown_length", "label", "possible_unmatched_sts_partner", "coverage_verified",
              "caveats_json"]:
        assert c in t.column_names, c
    assert t.schema.field("matched_mmsi").type == pa.int64()
    meta = json.loads(t.schema.metadata[b"drk_vssl"])
    assert meta["constants"]["AIS_MATCH_RADIUS_M"] == 400.0 and meta["pass_ts_utc"] == PASS_S
    assert meta["crop_area_km2"] == pytest.approx(25.0, rel=0.01)
    assert meta["unmasked_area_km2"] == pytest.approx(meta["crop_area_km2"])  # no mask layers
    gj = json.loads(gj_path.read_text())
    assert len(gj["features"]) == 2
    f0 = [f for f in gj["features"] if f["properties"]["label"] == m.LABEL_MATCHED][0]
    assert f0["properties"]["possible_unmatched_sts_partner"] is True
    assert isinstance(json.loads(f0["properties"]["caveats_json"]), list)
    assert res["rows"][0]["coverage_verified"] is None  # no health data given


def test_empty_detections_still_write_truth(tmp_path):
    ais = write_ais(tmp_path, [ping(2, 0, 0, 0)], [static(2, 250, 40)])
    p = write_dets(tmp_path, [])
    res = m.run(p, ais_dir=ais, out_dir=tmp_path / "out", mask_dir=tmp_path / "nomasks", bbox=BBOX)
    assert res["summary"]["n_detections"] == 0 and res["summary"]["n_missed_ais_ge_min"] == 1
    assert pq.read_table(res["paths"][0]).num_rows == 0


def test_bbox_from_crop_sidecar(tmp_path):
    tif = tmp_path / "s1_grd_test.tif"
    meta = {"bbox": list(BBOX), "width_px": 500, "height_px": 500, "acquisition_utc": PASS_S,
            "encoding": {"nodata_dn": 0}}
    (tmp_path / "s1_grd_test.meta.json").write_text(json.dumps(meta))
    ais = write_ais(tmp_path, [ping(1, 0, 0, 0)], [static(1, 200, 32)])
    p = write_dets(tmp_path, [det(0, 0, chip=str(tif))],
                   params={"pass_ts_utc": PASS_S, "input_tif": str(tif)})
    res = m.run(p, ais_dir=ais, out_dir=tmp_path / "out", mask_dir=tmp_path / "nomasks")
    assert res["rows"][0]["label"] == m.LABEL_MATCHED
    meta_out = json.loads(pq.read_table(res["paths"][0]).schema.metadata[b"drk_vssl"])
    assert meta_out["crop_bbox"] == pytest.approx(list(BBOX))


def test_missing_bbox_and_mixed_pass_errors(tmp_path):
    ais = write_ais(tmp_path, [ping(1, 0, 0, 0)])
    p = write_dets(tmp_path, [det(0, 0, chip="nowhere/x.tif")])
    with pytest.raises(m.MatchInputError, match="bbox"):
        m.run(p, ais_dir=ais, out_dir=tmp_path / "out")
    p2 = write_dets(tmp_path, [det(0, 0), det(10, 10, pass_ts="2026-11-28T10:00:00Z")], name="detections_mix.parquet")
    with pytest.raises(m.MatchInputError, match="more than one"):
        m.run(p2, ais_dir=ais, out_dir=tmp_path / "out", bbox=BBOX)


def test_window_filter_ignores_other_day_partitions(tmp_path):
    ais = write_ais(tmp_path, [ping(1, 0, 0, 0)], [static(1, 200, 32)])
    far = ais / "ais_positions" / "date=2026-10-01"
    far.mkdir()
    (far / "broken.parquet").write_bytes(b"not parquet")   # must never be opened
    p = write_dets(tmp_path, [det(0, 0)])
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        warnings.filterwarnings("ignore", message="mask layer missing")
        res = m.run(p, ais_dir=ais, out_dir=tmp_path / "out", mask_dir=tmp_path / "nomasks", bbox=BBOX)
    assert res["rows"][0]["label"] == m.LABEL_MATCHED


def test_main_prints_summary(tmp_path, capsys):
    ais = write_ais(tmp_path, [ping(1, 0, 0, 0), ping(2, 0, -1500, 1500)],
                    [static(1, 330, 45), static(2, 250, 40)])
    p = write_dets(tmp_path, [det(0, 0, width=110), det(2000, -2000)])
    rc = m.main([str(p), "--ais-dir", str(ais), "--out-dir", str(tmp_path / "out"),
                 "--mask-dir", str(tmp_path / "nomasks"), "--bbox", *map(str, BBOX)])
    out = capsys.readouterr().out
    assert rc == 0
    assert "MATCHED_AIS                    : 1" in out
    assert "UNMATCHED_SAR_TARGET           : 1" in out
    assert "possible STS partner (merged)  : 1" in out
    assert "missed AIS >= 120 m (unmasked)  : 1" in out
    assert "matched_detections_s1_grd_test" not in out and "matched_s1_grd_test.parquet" in out


def test_main_error_returns_1(tmp_path, capsys):
    rc = m.main([str(tmp_path / "nope.parquet"), "--ais-dir", str(tmp_path)])
    assert rc == 1 and "[error]" in capsys.readouterr().err
