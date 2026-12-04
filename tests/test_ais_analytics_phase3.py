"""Offline tests for ais_analytics_phase3.py. No network: all AIS data are synthetic."""
import hashlib
import json
from pathlib import Path

import h3
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from pyproj import Geod

import ais_analytics_phase3 as a

GEOD = Geod(ellps="WGS84")
T0 = pd.Timestamp("2026-11-01T00:00:00Z")


@pytest.fixture(autouse=True)
def no_real_http(monkeypatch):
    def boom(*x, **k):
        raise AssertionError("real HTTP attempted")
    monkeypatch.setattr(requests.Session, "request", boom)


# --------------------------------------------------------------------------
# Synthetic data builders
# --------------------------------------------------------------------------
def offset(lon, lat, az, d):
    lo, la, _ = GEOD.fwd(lon, lat, az, d)
    return float(lo), float(la)


def track(mmsi, lon, lat, t_start, hours, step_min=10, sog=8.0, skip=None):
    """Stationary pings every step_min minutes. skip = (t0, t1) silent window."""
    ts = pd.date_range(t_start, t_start + pd.Timedelta(hours=hours), freq=f"{step_min}min",
                       inclusive="left")
    if skip is not None:
        ts = ts[(ts < skip[0]) | (ts >= skip[1])]
    return pd.DataFrame({"ts_utc": ts, "mmsi": mmsi, "lat": lat, "lon": lon, "sog_kn": sog,
                         "h3_r7": h3.latlng_to_cell(lat, lon, 7)})


def moving_track(mmsi, lon0, lat0, az, sog_kn, t_start, hours, step_min=10):
    ts = pd.date_range(t_start, t_start + pd.Timedelta(hours=hours), freq=f"{step_min}min",
                       inclusive="left")
    d = (ts - t_start).total_seconds().to_numpy() * sog_kn * 1852 / 3600
    lo, la, _ = GEOD.fwd(np.full(len(d), lon0), np.full(len(d), lat0), np.full(len(d), az), d)
    return pd.DataFrame({"ts_utc": ts, "mmsi": mmsi, "lat": la, "lon": lo, "sog_kn": sog_kn,
                         "h3_r7": [h3.latlng_to_cell(y, x, 7) for x, y in zip(lo, la)]})


def health_frame(t_start, hours, down=()):
    ts = pd.date_range(t_start, t_start + pd.Timedelta(hours=hours), freq="1min", inclusive="left")
    for d0, d1 in down:
        ts = ts[(ts < d0) | (ts >= d1)]
    return pd.DataFrame({"ts_utc": ts, "connection_state": "connected"})


def static_frame(rows):
    """rows: (mmsi, length_m, draught_m, ts)."""
    return pd.DataFrame([{"ts_utc": t, "mmsi": m, "length_m": l, "draught_m": d} for m, l, d, t in rows],
                        columns=["ts_utc", "mmsi", "length_m", "draught_m"])


def anch_file(tmp_path, features):
    p = tmp_path / "anchorages_phase3.geojson"
    p.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    return p


def box_feat(lon0, lat0, lon1, lat1, suppress, opl, zid):
    return {"type": "Feature",
            "properties": {"zone_id": zid, "suppress_open_water_alerts": suppress, "is_opl_zone": opl},
            "geometry": {"type": "Polygon", "coordinates": [[[lon0, lat0], [lon1, lat0], [lon1, lat1],
                                                              [lon0, lat1], [lon0, lat0]]]}}


# --------------------------------------------------------------------------
# Gap world: 10 days, target vessel + 6 neighbours in a 600 m ring
# --------------------------------------------------------------------------
P = (104.90, 1.90)
DAYS = 10
GAP0 = T0 + pd.Timedelta(days=8, hours=6)
GAP1 = GAP0 + pd.Timedelta(hours=14)
TARGET = 563111000


def gap_world(center=P, neighbours_silent=False, health_down=(), target_len=200):
    parts = [track(TARGET, *center, T0, 24 * DAYS, skip=(GAP0, GAP1))]
    for k in range(6):
        lon, lat = offset(*center, 60 * k, 600)
        skip = (GAP0, GAP1) if neighbours_silent else None
        parts.append(track(563222000 + k, lon, lat, T0, 24 * DAYS, skip=skip))
    pos = pd.concat(parts, ignore_index=True)
    health = health_frame(T0, 24 * DAYS, down=health_down)
    static = static_frame([(TARGET, target_len, 9.0, T0)])
    return pos, static, health


def target_gaps(res):
    g = res["gaps"]
    return g[g["mmsi"] == TARGET] if len(g) else g


# --------------------------------------------------------------------------
# Baselines (DuckDB)
# --------------------------------------------------------------------------
CELL_P = (105.0, 2.0)


def baseline_world(silent_days=(), own_silent_day=None):
    rows = []
    for k in range(3):
        df = track(564000000 + k, *CELL_P, T0, 24 * 9, step_min=60)
        day = (df["ts_utc"] - T0).dt.days
        drop = day.isin(list(silent_days) + ([own_silent_day] if own_silent_day is not None else []))
        rows.append(df[~drop])
    return pd.concat(rows, ignore_index=True)


def _baselines(pos, health):
    con = a.connect()
    p = a.tag_zones(a.clean_positions(pos), None, None)
    a.register_inputs(con, p, health)
    return a.build_baselines(con)


def base_for(df, day):
    cell = h3.latlng_to_cell(CELL_P[1], CELL_P[0], 7)
    r = df[(df["h3_r7"] == cell) & (df["hour_utc"] == pd.Timestamp(T0.tz_localize(None)) + pd.Timedelta(days=day, hours=12))]
    assert len(r) == 1
    return r.iloc[0]


def test_baseline_hourly_counts_and_prior_day_median():
    df = _baselines(baseline_world(), health_frame(T0, 24 * 9))
    r = base_for(df, 3)
    assert r["unique_mmsi"] == 3 and r["pings"] == 3
    assert r["baseline_unique_mmsi_7d"] == 3 and r["baseline_pings_7d"] == 3
    assert r["collector_up_frac"] == pytest.approx(1.0)
    assert np.isnan(base_for(df, 0)["baseline_unique_mmsi_7d"])   # no prior days


def test_baseline_excludes_own_day_outage():
    # day 8: no traffic and collector down -> own count 0, baseline from days 1-7 stays 3
    down = [(T0 + pd.Timedelta(days=8), T0 + pd.Timedelta(days=8, hours=23))]
    df = _baselines(baseline_world(own_silent_day=8), health_frame(T0, 24 * 9, down=down))
    assert base_for(df, 8)["collector_up_frac"] == 0.0
    r = base_for(df, 8)
    assert r["unique_mmsi"] == 0 and r["baseline_unique_mmsi_7d"] == 3


def test_baseline_skips_low_uptime_hours():
    down = [(T0 + pd.Timedelta(days=2), T0 + pd.Timedelta(days=6))]
    world = baseline_world(silent_days=(2, 3, 4, 5))
    with_health = base_for(_baselines(world, health_frame(T0, 24 * 9, down=down)), 6)
    assert with_health["baseline_unique_mmsi_7d"] == 3
    # with no health data the zero hours count and drag the median down
    empty = pd.DataFrame({"ts_utc": pd.Series(dtype="datetime64[ns, UTC]"),
                          "connection_state": pd.Series(dtype=object)})
    no_health = base_for(_baselines(world, empty), 6)
    assert no_health["baseline_unique_mmsi_7d"] == 0


def test_baseline_dense_zero_fill():
    pos = pd.concat([track(1, *CELL_P, T0, 3, step_min=60),
                     track(2, *CELL_P, T0 + pd.Timedelta(hours=5), 1, step_min=60)])
    df = _baselines(pos, health_frame(T0, 6))
    assert len(df) == 6 and list(df["unique_mmsi"]) == [1, 1, 1, 0, 0, 1]


# --------------------------------------------------------------------------
# Gaps
# --------------------------------------------------------------------------
def test_covered_gap_passes_both_gates():
    res = a.analyse(*gap_world(), None)
    g = target_gaps(res)
    assert len(g) == 1
    r = g.iloc[0]
    assert r["label"] == a.LABEL_GAP and r["gate1_uptime_ok"] and r["gate2_traffic_ok"]
    assert r["gap_hours"] == pytest.approx(14.0, abs=0.2)
    assert r["collector_uptime_frac"] >= 0.95 and r["neighbour_traffic_ratio"] >= 0.5
    assert r["length_class"] == a.LEN_OK
    assert "observable" in json.loads(r["caveats_json"])[0]
    assert len(res["gaps"]) == 1   # neighbours have no gaps


def test_gap_low_uptime_is_insufficient_data():
    down = [(GAP0 + pd.Timedelta(hours=2), GAP0 + pd.Timedelta(hours=5))]   # 3 of 14 h down
    r = target_gaps(a.analyse(*gap_world(health_down=down), None)).iloc[0]
    assert r["label"] == a.LABEL_INSUFFICIENT and not r["gate1_uptime_ok"]
    assert r["collector_uptime_frac"] < 0.95


def test_gap_neighbour_traffic_drop_is_receiver_outage():
    res = a.analyse(*gap_world(neighbours_silent=True), None)
    g = target_gaps(res)
    assert len(g) == 1
    r = g.iloc[0]
    assert r["gate1_uptime_ok"] and not r["gate2_traffic_ok"]
    assert r["label"] == a.LABEL_OUTAGE and r["neighbour_traffic_ratio"] < 0.5
    # neighbours' own gaps are labelled the same way, never COVERED_AIS_GAP
    assert set(res["gaps"]["label"]) == {a.LABEL_OUTAGE}


def test_gap_near_aoi_edge_is_ignored():
    edge = (104.90, 1.22)   # ~2.2 km from the southern AOI edge
    res = a.analyse(*gap_world(center=(edge[0], edge[1] + 0.008)), None)
    assert len(target_gaps(res)) == 0
    assert res["summary"]["gaps"]["gaps_outside_inner_aoi"] >= 1


def test_inner_aoi_is_5km_inward():
    inner = a.inner_aoi_metric()
    x, y = a.to_metric([104.90, 104.90, 104.90], [1.2 + 4000 / 110574, 1.2 + 6000 / 110574, 1.9])
    import shapely
    assert list(shapely.contains_xy(inner, x, y)) == [False, True, True]


def test_gap_unknown_length_tagged_and_short_hull_dropped():
    pos, static, health = gap_world()
    unk = target_gaps(a.analyse(pos, static.iloc[0:0], health, None)).iloc[0]
    assert unk["length_class"] == a.LEN_UNKNOWN and unk["label"] == a.LABEL_GAP
    res = a.analyse(*gap_world(target_len=60), None)
    assert len(target_gaps(res)) == 0 and res["summary"]["gaps"]["gaps_below_min_length"] == 1


def test_gap_in_suppressed_anchorage_skipped_but_opl_kept(tmp_path):
    pos, static, health = gap_world()
    sup = anch_file(tmp_path, [box_feat(104.85, 1.85, 104.95, 1.95, True, False, "harbour")])
    assert len(target_gaps(a.analyse(pos, static, health, sup))) == 0
    opl = anch_file(tmp_path, [box_feat(104.85, 1.85, 104.95, 1.95, True, False, "harbour"),
                               box_feat(104.88, 1.88, 104.92, 1.92, False, True, "opl_east_main")])
    g = target_gaps(a.analyse(pos, static, health, opl))
    assert len(g) == 1 and bool(g.iloc[0]["in_opl_zone"]) and g.iloc[0]["label"] == a.LABEL_GAP


# --------------------------------------------------------------------------
# Loitering
# --------------------------------------------------------------------------
L = (105.10, 2.20)
LM = 565000001
LT = T0 + pd.Timedelta(days=1)


def loiter_static(length=200, d_before=8.0, d_after=10.5, hours=8):
    return static_frame([(LM, length, d_before, LT - pd.Timedelta(hours=2)),
                         (LM, length, d_after, LT + pd.Timedelta(hours=hours + 2))])


def run_loiter(pos, static, anch=None):
    return a.analyse(pos, static, health_frame(LT - pd.Timedelta(hours=1), 12), anch)["loitering"]


def test_loitering_open_water():
    ev = run_loiter(track(LM, *L, LT, 8, sog=0.3), loiter_static())
    assert len(ev) == 1
    r = ev.iloc[0]
    assert r["label"] == a.LABEL_LOITER and r["duration_h"] >= 6 and r["length_class"] == a.LEN_OK
    assert not r["in_opl_zone"]


def test_loitering_needs_6h_and_sog_below_1():
    assert len(run_loiter(track(LM, *L, LT, 5, sog=0.3), loiter_static())) == 0
    assert len(run_loiter(track(LM, *L, LT, 8, sog=1.0), loiter_static())) == 0


def test_loitering_broken_by_ping_gap():
    pos = track(LM, *L, LT, 8, sog=0.3, skip=(LT + pd.Timedelta(hours=3), LT + pd.Timedelta(hours=4, minutes=30)))
    assert len(run_loiter(pos, loiter_static())) == 0


def test_loitering_suppressed_in_anchorage(tmp_path):
    f = anch_file(tmp_path, [box_feat(105.05, 2.15, 105.15, 2.25, True, False, "osm_way_1")])
    assert len(run_loiter(track(LM, *L, LT, 8, sog=0.3), loiter_static(), f)) == 0


def test_loitering_active_in_opl_zone_even_if_overlapping_suppress(tmp_path):
    f = anch_file(tmp_path, [box_feat(105.05, 2.15, 105.15, 2.25, True, False, "osm_way_1"),
                             box_feat(105.08, 2.18, 105.12, 2.22, False, True, "opl_east_main")])
    ev = run_loiter(track(LM, *L, LT, 8, sog=0.3), loiter_static(), f)
    assert len(ev) == 1 and bool(ev.iloc[0]["in_opl_zone"])


def test_opl_flag_wins_over_bad_suppress_flag(tmp_path):
    f = anch_file(tmp_path, [box_feat(105.05, 2.15, 105.15, 2.25, True, True, "opl_bad")])
    with pytest.warns(UserWarning, match="NOT suppressed"):
        ev = run_loiter(track(LM, *L, LT, 8, sog=0.3), loiter_static(), f)
    assert len(ev) == 1


def test_loitering_length_classes():
    ev = run_loiter(track(LM, *L, LT, 8, sog=0.3), static_frame([]))
    assert len(ev) == 1 and ev.iloc[0]["length_class"] == a.LEN_UNKNOWN
    assert any("length unknown" in c for c in json.loads(ev.iloc[0]["caveats_json"]))
    res = a.analyse(track(LM, *L, LT, 8, sog=0.3), loiter_static(length=90), health_frame(LT, 9), None)
    assert len(res["loitering"]) == 0 and res["summary"]["loitering"]["dropped_below_min_length"] == 1


# --------------------------------------------------------------------------
# Draught
# --------------------------------------------------------------------------
def test_draught_delta_flag_and_caveat():
    r = run_loiter(track(LM, *L, LT, 8, sog=0.3), loiter_static()).iloc[0]
    assert r["draught_before_m"] == 8.0 and r["draught_after_m"] == 10.5
    assert r["draught_delta_m"] == pytest.approx(2.5) and bool(r["draught_delta_flag"])
    cav = json.loads(r["caveats_json"])
    assert any("manually" in c and "cannot alone prove cargo transfer" in c for c in cav)


def test_draught_small_delta_not_flagged_but_caveat_present():
    r = run_loiter(track(LM, *L, LT, 8, sog=0.3), loiter_static(d_after=8.5)).iloc[0]
    assert r["draught_delta_m"] == pytest.approx(0.5) and not bool(r["draught_delta_flag"])
    assert a.CAVEAT_DRAUGHT in json.loads(r["caveats_json"])


def test_draught_missing_after_is_nan():
    st = static_frame([(LM, 200, 8.0, LT - pd.Timedelta(hours=2))])
    r = run_loiter(track(LM, *L, LT, 8, sog=0.3), st).iloc[0]
    assert np.isnan(r["draught_delta_m"]) and not bool(r["draught_delta_flag"])
    assert a.CAVEAT_DRAUGHT in json.loads(r["caveats_json"])


def test_draught_exactly_one_metre_flags():
    tbl = a.draught_table(static_frame([(1, 200, 8.0, T0), (1, 200, 9.0, T0 + pd.Timedelta(hours=10))]))
    d = a.draught_delta(tbl, 1, (T0 + pd.Timedelta(hours=1)).tz_localize(None),
                        (T0 + pd.Timedelta(hours=8)).tz_localize(None))
    assert d["draught_delta_m"] == pytest.approx(1.0) and d["draught_delta_flag"] is True


# --------------------------------------------------------------------------
# Proximity
# --------------------------------------------------------------------------
Q = (105.30, 1.70)
QA, QB = 566000001, 566000002
QT = T0 + pd.Timedelta(days=2)


def prox_static(len_a=250, len_b=180):
    rows = [(QA, len_a, 12.0, QT - pd.Timedelta(hours=1)), (QA, len_a, 12.0, QT + pd.Timedelta(hours=9)),
            (QB, len_b, 6.0, QT - pd.Timedelta(hours=1)), (QB, len_b, 8.0, QT + pd.Timedelta(hours=9))]
    return static_frame([r for r in rows if r[1] is not None])


def run_prox(pos, static, anch=None):
    return a.analyse(pos, static, health_frame(QT - pd.Timedelta(hours=1), 12), anch)["proximity"]


def test_proximity_two_ships_close_for_7h():
    b = offset(*Q, 90, 100)
    pos = pd.concat([track(QA, *Q, QT, 7, sog=0.2), track(QB, *b, QT, 7, sog=0.2)])
    ev = run_prox(pos, prox_static())
    assert len(ev) == 1
    r = ev.iloc[0]
    assert r["label"] == a.LABEL_PROX and {r["mmsi_a"], r["mmsi_b"]} == {QA, QB}
    assert r["duration_h"] >= 6 and r["min_dist_m"] == pytest.approx(100, abs=1)
    assert r["pair_length_class"] == a.LEN_OK
    assert bool(r["b_draught_delta_flag"]) and not bool(r["a_draught_delta_flag"])
    assert bool(r["draught_delta_flag"])
    assert a.CAVEAT_DRAUGHT in json.loads(r["caveats_json"])


def test_proximity_ignores_passing_ships():
    a_track = track(QA, *Q, QT, 8, sog=0.2)
    start = offset(*Q, 270, 10_000)
    b_track = moving_track(QB, *start, 90, 10.0, QT + pd.Timedelta(hours=1), 6)
    assert len(run_prox(pd.concat([a_track, b_track]), prox_static())) == 0


def test_proximity_ignores_ships_300m_apart():
    b = offset(*Q, 0, 300)
    pos = pd.concat([track(QA, *Q, QT, 8, sog=0.2), track(QB, *b, QT, 8, sog=0.2)])
    assert len(run_prox(pos, prox_static())) == 0


def test_proximity_needs_6h():
    b = offset(*Q, 90, 100)
    pos = pd.concat([track(QA, *Q, QT, 5, sog=0.2), track(QB, *b, QT, 5, sog=0.2)])
    assert len(run_prox(pos, prox_static())) == 0


def test_proximity_unknown_length_bucket_and_short_hull_dropped():
    b = offset(*Q, 90, 100)
    pos = pd.concat([track(QA, *Q, QT, 7, sog=0.2), track(QB, *b, QT, 7, sog=0.2)])
    st = static_frame([(QA, 250, 12.0, QT)])
    ev = run_prox(pos, st)
    assert len(ev) == 1 and ev.iloc[0]["pair_length_class"] == a.LEN_UNKNOWN
    res = a.analyse(pos, prox_static(len_b=50), health_frame(QT, 8), None)
    assert len(res["proximity"]) == 0 and res["summary"]["proximity"]["dropped_below_min_length"] == 1


def test_proximity_suppressed_vs_opl(tmp_path):
    b = offset(*Q, 90, 100)
    pos = pd.concat([track(QA, *Q, QT, 7, sog=0.2), track(QB, *b, QT, 7, sog=0.2)])
    sup = anch_file(tmp_path, [box_feat(105.25, 1.65, 105.35, 1.75, True, False, "osm_way_2")])
    assert len(run_prox(pos, prox_static(), sup)) == 0
    opl = anch_file(tmp_path, [box_feat(105.25, 1.65, 105.35, 1.75, False, True, "opl_east_main")])
    ev = run_prox(pos, prox_static(), opl)
    assert len(ev) == 1 and bool(ev.iloc[0]["in_opl_zone"])


# --------------------------------------------------------------------------
# Labels, safety, CLI
# --------------------------------------------------------------------------
def test_labels_are_observable_only():
    assert set(a.ALLOWED_LABELS) == {"COVERED_AIS_GAP", "OPEN_WATER_LOITERING", "OPEN_WATER_PROXIMITY",
                                     "INSUFFICIENT_DATA", "RECEIVER_OUTAGE"}
    bad_words = ("ILLEGAL", "ILLICIT", "SMUGGL", "SANCTION", "DARK", "SUSPECT", "EVASION", "SPOOF")
    for lab in a.ALLOWED_LABELS:
        assert not any(w in lab for w in bad_words)
    with pytest.raises(a.AnalyticsError):
        a.check_labels(pd.DataFrame({"label": ["SUSPICIOUS_STS"]}))


def test_safe_out_dir_refuses_phase1_and_masks():
    with pytest.raises(a.AnalyticsError):
        a.safe_out_dir(a.PHASE1_OUT_DIR)
    with pytest.raises(a.AnalyticsError):
        a.safe_out_dir(a.MASK_DIR)
    with pytest.raises(a.AnalyticsError):
        a.safe_out_dir(a.MASK_DIR / "sub")
    assert a.DEFAULT_OUT_DIR.name == "ais_phase3" and a.DEFAULT_OUT_DIR.parent.name == "outputs"


def test_protected_file_names(tmp_path):
    with pytest.raises(a.AnalyticsError):
        a.write_json({}, tmp_path / "anchorages_phase3.geojson")
    with pytest.raises(a.AnalyticsError):
        a.write_parquet(pd.DataFrame(), tmp_path / "dark_events_phase1.parquet")


def test_missing_anchorages_file_errors(tmp_path):
    with pytest.raises(a.AnalyticsError, match="anchorages file not found"):
        a.load_anchorages(tmp_path / "nope.geojson")


def _write_tbl(root: Path, table: str, df: pd.DataFrame):
    df = df.copy()
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
    for d, grp in df.groupby(df["ts_utc"].dt.strftime("%Y-%m-%d")):
        p = root / table / f"date={d}" / f"{table}.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pandas(grp, preserve_index=False), p, compression="zstd")


def test_cli_end_to_end(tmp_path, capsys):
    pos, static, health = gap_world()
    pos = pd.concat([pos, track(LM, *L, LT, 8, sog=0.3)], ignore_index=True)
    static = pd.concat([static, loiter_static()], ignore_index=True)
    ais = tmp_path / "ais"
    _write_tbl(ais, "ais_positions", pos)
    _write_tbl(ais, "ais_static", static)
    _write_tbl(ais, "collector_health", health)
    anch = anch_file(tmp_path, [box_feat(104.0, 1.2, 104.05, 1.25, True, False, "far_away")])
    before = hashlib.sha256(anch.read_bytes()).hexdigest()
    out = tmp_path / "outputs" / "ais_phase3"
    rc = a.main(["--ais-dir", str(ais), "--anchorages-file", str(anch), "--out-dir", str(out)])
    assert rc == 0
    for name in a.OUT_FILES.values():
        assert (out / name).is_file(), name
    assert hashlib.sha256(anch.read_bytes()).hexdigest() == before
    gaps = pd.read_parquet(out / "gaps_phase3.parquet")
    assert list(gaps["label"]) == [a.LABEL_GAP]
    loit = pd.read_parquet(out / "loitering_phase3.parquet")
    assert len(loit) == 1 and bool(loit.iloc[0]["draught_delta_flag"])
    base = pd.read_parquet(out / "h3_baselines_phase3.parquet")
    assert {"h3_r7", "hour_utc", "unique_mmsi", "baseline_unique_mmsi_7d"} <= set(base.columns)
    gj = json.loads((out / "events_phase3.geojson").read_text())
    kinds = sorted(f["properties"]["event_kind"] for f in gj["features"])
    assert kinds == ["gap", "loitering"]
    assert all(f["properties"]["label"] in a.ALLOWED_LABELS for f in gj["features"])
    summ = json.loads((out / "summary_phase3.json").read_text())
    assert summ["gaps"]["by_label_length"] == {"COVERED_AIS_GAP|ge_min_length": 1}
    assert summ["params"]["min_hull_length_m"] == 120.0
    assert "ais_phase3" in capsys.readouterr().out


def test_cli_refuses_masks_out_dir(capsys):
    assert a.main(["--no-anchorages", "--out-dir", str(a.MASK_DIR)]) == 2
    assert "masks" in capsys.readouterr().err
