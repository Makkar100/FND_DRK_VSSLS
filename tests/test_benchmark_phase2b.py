"""Offline tests for benchmark_phase2b.py on synthetic multi-pass Parquet files."""
import json
import math
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyproj import Transformer

import benchmark_phase2b as b
import fetch_sar_phase2a as sar

CENTER = (1.85, 104.75)
BBOX = list(sar.bbox_around(*CENTER))
T0 = datetime(2026, 11, 1, 22, 45, 12, tzinfo=timezone.utc)
TO_M = Transformer.from_crs("EPSG:4326", "EPSG:32648", always_xy=True)
TO_LL = Transformer.from_crs("EPSG:32648", "EPSG:4326", always_xy=True)
CX, CY = TO_M.transform(CENTER[1], CENTER[0])

DET_SCHEMA = pa.schema([("detection_id", pa.string()), ("pass_ts_utc", pa.string()),
                        ("lat", pa.float64()), ("lon", pa.float64()), ("est_length_m", pa.float64()),
                        ("label", pa.string()), ("matched_mmsi", pa.int64()), ("ais_length_m", pa.float64()),
                        ("is_unknown_length", pa.bool_()), ("possible_unmatched_sts_partner", pa.bool_())])
TRUTH_SCHEMA = pa.schema([("mmsi", pa.int64()), ("pass_ts_utc", pa.string()), ("recall_class", pa.string())])


def ll(dx, dy):
    lon, lat = TO_LL.transform(CX + dx, CY + dy)
    return float(lat), float(lon)


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def D(label, length=None, unknown=None, dx=0.0, dy=0.0, i=0):
    lat, lon = ll(dx, dy)
    if unknown is None:
        unknown = label == "MATCHED_AIS" and length is None
    return {"detection_id": f"d{i}_{dx:.0f}_{dy:.0f}", "lat": lat, "lon": lon, "est_length_m": 200.0,
            "label": label, "matched_mmsi": 1 if label == "MATCHED_AIS" else None,
            "ais_length_m": length, "is_unknown_length": unknown if label == "MATCHED_AIS" else None,
            "possible_unmatched_sts_partner": False}


def tp(n, i=0):
    return [D("MATCHED_AIS", 200.0, dx=10 * k + 5000 * i, i=k) for k in range(n)]


def fp(*xy, i=0):
    return [D("UNMATCHED_SAR_TARGET", dx=x, dy=y, i=i) for x, y in xy]


def write_pass(d, k, dets, truth=(), bbox=BBOX, meta_extra=None, stem=None, ts=None):
    ts = ts or iso(T0 + timedelta(days=k))
    stem = stem or f"s1_grd_p{k:02d}"
    rows = [dict(r, pass_ts_utc=ts) for r in dets]
    meta = {"pass_ts_utc": ts, "crop_bbox": bbox, **(meta_extra or {})}
    t = pa.Table.from_pylist(rows, schema=DET_SCHEMA) if rows else DET_SCHEMA.empty_table()
    pq.write_table(t.replace_schema_metadata({b"drk_vssl": json.dumps(meta).encode()}), d / f"matched_{stem}.parquet")
    tr = [{"mmsi": 1000 + j, "pass_ts_utc": ts, "recall_class": c} for j, c in enumerate(truth)]
    tt = pa.Table.from_pylist(tr, schema=TRUTH_SCHEMA) if tr else TRUTH_SCHEMA.empty_table()
    pq.write_table(tt.replace_schema_metadata({b"drk_vssl": json.dumps(meta).encode()}), d / f"ais_truth_{stem}.parquet")


def run(tmp_path, **kw):
    return b.run([tmp_path / "in"], out_dir=tmp_path / "out", **kw)


@pytest.fixture
def ind(tmp_path):
    p = tmp_path / "in"
    p.mkdir()
    return p


# ---------------------------------------------------------------- constants
def test_constants_fixed():
    assert b.MIN_HULL_LENGTH_M == 120.0
    assert (b.PERSISTENT_MIN_PASSES, b.PERSISTENT_LAST_N_PASSES) == (3, 4)
    assert b.PERSISTENT_WATCH_CIRCLE_M == 500.0
    assert (b.GATE_MIN_PASSES, b.GATE_MIN_TP) == (10, 100)
    assert b.DEFAULT_CROP_AREA_KM2 == 25.0


# ---------------------------------------------------------------- Wilson / P / R / F1
# Reference values: statsmodels proportion_confint(method="wilson"), checked by hand.
@pytest.mark.parametrize("k,n,lo,hi", [(8, 10, 0.4901625, 0.9433178), (8, 12, 0.3906221, 0.8618799),
                                       (0, 5, 0.0, 0.4344825), (5, 5, 0.5655175, 1.0),
                                       (100, 110, 0.8407035, 0.9498697)])
def test_wilson_reference_values(k, n, lo, hi):
    a, c = b.wilson_ci(k, n)
    assert a == pytest.approx(lo, abs=1e-6) and c == pytest.approx(hi, abs=1e-6)


def test_wilson_hand_formula_8_of_10():
    z, p, n = 1.96, 0.8, 10
    den = 1 + z * z / n
    mid = (p + z * z / (2 * n)) / den
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    lo, hi = b.wilson_ci(8, 10, z=1.96)
    assert lo == pytest.approx(mid - half) and hi == pytest.approx(mid + half)
    assert lo == pytest.approx(0.4902, abs=1e-4) and hi == pytest.approx(0.9433, abs=1e-4)


def test_zero_denominators():
    assert b.wilson_ci(0, 0) == (None, None)
    assert b.ratio(0, 0) is None
    assert b.f1_score(None, 0.5) is None
    assert b.f1_score(0.0, 0.0) == 0.0
    assert b.per_1000_km2(3, 0) is None
    with pytest.raises(ValueError):
        b.wilson_ci(6, 5)
    m = b.metrics(0, 0, 0, 25.0, 1, 0)
    assert m["precision"] is None and m["recall"] is None and m["f1"] is None
    assert m["precision_ci95"] == [None, None] and m["unmatched_rate"] is None


def test_precision_recall_f1_end_to_end(tmp_path, ind):
    # pass 0: 5 TP, 1 FP, 2 FN | pass 1: 3 TP, 1 FP, 2 FN  -> TP 8, FP 2, FN 4
    write_pass(ind, 0, tp(5) + fp((2000, 2000)), ["MISSED_GE_MIN_LENGTH"] * 2 + ["MATCHED_SAR"] * 5)
    write_pass(ind, 1, tp(3) + fp((-2000, 2000)), ["MISSED_GE_MIN_LENGTH"] * 2 + ["BELOW_MIN_LENGTH"])
    r = run(tmp_path)
    m = r["metrics_ge_min_length"]
    assert (m["tp"], m["fp_proxy_unmatched"], m["fn"]) == (8, 2, 4)
    assert m["precision"] == pytest.approx(0.8)
    assert m["recall"] == pytest.approx(8 / 12)
    assert m["f1"] == pytest.approx(2 * 0.8 * (8 / 12) / (0.8 + 8 / 12))   # 0.727272...
    assert m["f1"] == pytest.approx(0.7272727, abs=1e-6)
    assert m["precision_ci95"] == pytest.approx([0.4901625, 0.9433178], abs=1e-6)
    assert m["recall_ci95"] == pytest.approx([0.3906221, 0.8618799], abs=1e-6)
    assert m["precision_n"] == 10 and m["recall_n"] == 12
    assert m["unmatched_rate"] == pytest.approx(2 / 10)


# ---------------------------------------------------------------- FPR per 1,000 km^2
def test_unmatched_per_1000_km2_default_25km2(tmp_path, ind):
    # 4 crops x 25 km^2 = 100 km^2, 3 unmatched -> 30 per 1,000 km^2
    write_pass(ind, 0, fp((1000, 0)))
    write_pass(ind, 1, fp((-1000, 0), (0, 2000)))
    write_pass(ind, 2, tp(1))
    write_pass(ind, 3, [])
    r = run(tmp_path)
    m = r["metrics_ge_min_length"]
    assert m["scanned_area_km2"] == pytest.approx(100.0)
    assert m["unmatched_per_1000_km2"] == pytest.approx(30.0)
    assert {p["area_source"] for p in r["per_pass"]} == {"default 25 km2"}


def test_area_from_metadata_and_cli_override(tmp_path, ind):
    write_pass(ind, 0, fp((0, 0)), meta_extra={"crop_area_km2": 25.0, "unmasked_area_km2": 20.0})
    write_pass(ind, 1, fp((0, 0)), meta_extra={"crop_area_km2": 25.0})
    r = run(tmp_path)
    assert r["metrics_ge_min_length"]["scanned_area_km2"] == pytest.approx(45.0)
    assert r["metrics_ge_min_length"]["unmatched_per_1000_km2"] == pytest.approx(2 / 45 * 1000)
    r = run(tmp_path, crop_area_km2=50.0)
    assert r["metrics_ge_min_length"]["unmatched_per_1000_km2"] == pytest.approx(20.0)


# ---------------------------------------------------------------- unknown length kept apart
def test_unknown_and_short_matches_do_not_touch_metrics(tmp_path, ind):
    dets = tp(4) + fp((2000, 0)) + [D("MATCHED_AIS", None, unknown=True, dx=100, i=91),
                                    D("MATCHED_AIS", 0.0, unknown=True, dx=200, i=92),
                                    D("MATCHED_AIS", 80.0, dx=300, i=93)]
    write_pass(ind, 0, dets, ["MISSED_GE_MIN_LENGTH", "UNMATCHED_UNKNOWN_LENGTH", "UNMATCHED_UNKNOWN_LENGTH"])
    r = run(tmp_path)
    m, s = r["metrics_ge_min_length"], r["separate_counts"]
    assert (m["tp"], m["fp_proxy_unmatched"], m["fn"]) == (4, 1, 1)
    assert m["precision"] == pytest.approx(4 / 5) and m["recall"] == pytest.approx(4 / 5)
    assert s["matched_unknown_length_ais"] == 2
    assert s["matched_below_min_length_ais"] == 1
    assert s["ais_unmatched_unknown_length"] == 2
    md = (tmp_path / "out" / b.MD_NAME).read_text()
    assert "unknown length | 2 |" in md and "Unknown-length AIS ships are counted apart" in md


def test_classify_detection():
    assert b.classify_detection({"label": "MATCHED_AIS", "ais_length_m": 120.0, "is_unknown_length": False}) == "tp"
    assert b.classify_detection({"label": "MATCHED_AIS", "ais_length_m": 119.9}) == "matched_below_min"
    assert b.classify_detection({"label": "MATCHED_AIS", "ais_length_m": float("nan")}) == "matched_unknown_length"
    assert b.classify_detection({"label": "UNMATCHED_SAR_TARGET"}) == "unmatched"


# ---------------------------------------------------------------- sample gate
@pytest.mark.parametrize("passes,tps,want", [(9, 100, False), (10, 99, False), (10, 100, True), (25, 400, True)])
def test_gate_rule(passes, tps, want):
    assert b.metrics(tps, 0, 0, 25.0, passes, tps)["meets_sample_gate"] is want


def test_gate_end_to_end(tmp_path, ind):
    for k in range(9):
        write_pass(ind, k, tp(12, i=k))
    r = run(tmp_path)
    assert r["n_passes"] == 9 and r["metrics_ge_min_length"]["tp"] == 108
    assert r["metrics_ge_min_length"]["meets_sample_gate"] is False
    write_pass(ind, 9, tp(12, i=9))
    r = run(tmp_path)
    assert r["n_passes"] == 10 and r["metrics_ge_min_length"]["meets_sample_gate"] is True
    assert "Pre-alert sample gate: MET" in (tmp_path / "out" / b.MD_NAME).read_text()


# ---------------------------------------------------------------- persistence
def _queue(r):
    return r["review_queue"]


def test_three_of_four_triggers_two_of_four_does_not(tmp_path, ind):
    A = (0, 0)       # hits passes 0, 1, 3 (jitter < 500 m)
    B = (2000, 0)    # hits passes 0, 2 only
    write_pass(ind, 0, fp(A, B))
    write_pass(ind, 1, fp((120, -80)))
    write_pass(ind, 2, fp((2050, 30)))
    write_pass(ind, 3, fp((-200, 150)))
    q = _queue(run(tmp_path))
    assert q["n_clusters"] == 2
    assert q["n_triggered"] == 1
    c = q["clusters"][0]
    assert c["n_hits"] == 3 and c["best_hits_in_last_4"] == 3
    assert c["trigger_pass_ts_utc"] == iso(T0 + timedelta(days=3))
    assert abs(c["lat"] - ll(*A)[0]) < 1e-6
    assert q["triggered_per_pass"] == pytest.approx(0.25)
    assert q["triggered_per_1000_km2_scanned"] == pytest.approx(1 / 100 * 1000)


def test_drift_over_500m_does_not_merge(tmp_path, ind):
    # moves 450 m per pass: pass 1 joins (450 m) but pass 2 is 900 m from first sighting
    for k in range(4):
        write_pass(ind, k, fp((450 * k, 0)))
    q = _queue(run(tmp_path))
    assert q["n_triggered"] == 0
    assert q["n_clusters"] >= 2
    # pure 600 m jumps: every pass a new circle
    for f in ind.iterdir():
        f.unlink()
    for k in range(4):
        write_pass(ind, k, fp((600 * k, 0)))
    q = _queue(run(tmp_path))
    assert q["n_clusters"] == 4 and q["n_triggered"] == 0


def test_hits_must_be_in_last_four_covering_passes(tmp_path, ind):
    # hits at passes 0, 1, 4 of 5 (same footprint): no window of 4 holds 3 hits
    for k, hit in enumerate([1, 1, 0, 0, 1]):
        write_pass(ind, k, fp((0, 0)) if hit else [])
    assert _queue(run(tmp_path))["n_triggered"] == 0


def test_non_covering_pass_is_skipped(tmp_path, ind):
    # pass 2 images a crop 20 km away: it does not cover the target, so the
    # last 4 COVERING passes are 0, 1, 3, 4 and hits at 0, 1, 4 trigger.
    far = list(sar.bbox_around(CENTER[0] + 0.2, CENTER[1] + 0.2))
    for k, hit in enumerate([1, 1, 0, 0, 1]):
        write_pass(ind, k, fp((0, 0)) if hit else [], bbox=far if k == 2 else BBOX)
    q = _queue(run(tmp_path))
    assert q["n_triggered"] == 1
    assert q["clusters"][0]["covering_passes"] == 4
    assert q["unique_footprint_km2"] == pytest.approx(50.0, rel=0.02)


def test_two_targets_one_circle_one_to_one(tmp_path, ind):
    # two targets 300 m apart, seen together each pass: one circle each, both trigger
    for k in range(3):
        write_pass(ind, k, fp((0, 0), (300, 0)))
    q = _queue(run(tmp_path))
    assert q["n_clusters"] == 2 and q["n_triggered"] == 2


def test_matched_detections_never_enter_queue(tmp_path, ind):
    for k in range(4):
        write_pass(ind, k, tp(1))
    q = _queue(run(tmp_path))
    assert q["n_clusters"] == 0 and q["n_triggered"] == 0 and q["triggered_per_pass"] == 0


# ---------------------------------------------------------------- IO
def test_pairing_and_chronological_order(tmp_path, ind):
    write_pass(ind, 0, tp(1), stem="zz_first", ts="2026-11-01T00:00:00Z")
    write_pass(ind, 1, tp(1), stem="aa_second", ts="2026-11-05T00:00:00Z")
    write_pass(ind, 2, tp(1), stem="mm_third", ts="2026-11-09T00:00:00Z")
    (ind / "ais_truth_mm_third.parquet").unlink()
    r = run(tmp_path)
    assert [p["stem"] for p in r["per_pass"]] == ["zz_first", "aa_second"]
    assert any("mm_third" in n for n in r["notes"])


def test_glob_input_and_no_pairs_error(tmp_path, ind):
    write_pass(ind, 0, tp(2))
    r = b.run([str(ind / "*.parquet")], out_dir=tmp_path / "out")
    assert r["n_passes"] == 1
    with pytest.raises(b.BenchmarkInputError):
        b.run([tmp_path / "empty_nothing"], out_dir=tmp_path / "out")


def test_outputs_json_md_and_main(tmp_path, ind, capsys):
    write_pass(ind, 0, tp(5) + fp((0, 2000)), ["MISSED_GE_MIN_LENGTH"])
    write_pass(ind, 1, tp(5) + fp((50, 2000)))
    write_pass(ind, 2, fp((-50, 2050)))
    rc = b.main([str(ind), "--out-dir", str(tmp_path / "out")])
    out = capsys.readouterr().out
    assert rc == 0
    js = json.loads((tmp_path / "out" / b.JSON_NAME).read_text())
    md = (tmp_path / "out" / b.MD_NAME).read_text()
    assert js["n_passes"] == 3 and js["metrics_ge_min_length"]["tp"] == 10
    assert js["review_queue"]["n_triggered"] == 1
    assert "95% Wilson CI" in md and "Review Queue" in md and "NOT MET" in md
    assert "| Recall |" in md and "| Precision (lower bound) |" in md
    assert "TP 10  FN 1  unmatched SAR 3" in out
    assert "Review Queue (3 of 4, 500 m): 1 of 1 circles" in out
    assert b.main([str(tmp_path / "nothing"), "--out-dir", str(tmp_path / "out")]) == 1
