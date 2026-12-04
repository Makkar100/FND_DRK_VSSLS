"""Offline tests for review_queue_phase4.py on synthetic matched_*.parquet passes.

All DBs, outputs and mask copies live in pytest tmp_path. Real repo masks are never touched.
"""
import hashlib
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyproj import Transformer
from shapely.geometry import Point, shape

import review_queue_phase4 as rq

REPO = Path(__file__).resolve().parents[1]
CENTER = (1.85, 104.75)
TO_M = Transformer.from_crs("EPSG:4326", "EPSG:32648", always_xy=True)
TO_LL = Transformer.from_crs("EPSG:32648", "EPSG:4326", always_xy=True)
CX, CY = TO_M.transform(CENTER[1], CENTER[0])
T0 = datetime(2026, 11, 1, 22, 45, 12, tzinfo=timezone.utc)


def ll(dx, dy):
    lon, lat = TO_LL.transform(CX + dx, CY + dy)
    return float(lat), float(lon)


def bbox_m(x0, y0, x1, y1):
    """lon/lat bbox from metre offsets around CENTER."""
    lon0, lat0 = TO_LL.transform(CX + x0, CY + y0)
    lon1, lat1 = TO_LL.transform(CX + x1, CY + y1)
    return [lon0, lat0, lon1, lat1]


BBOX = bbox_m(-2500, -2500, 2500, 2500)
FAR_BBOX = bbox_m(20000, 20000, 25000, 25000)  # does not cover CENTER

SCHEMA = pa.schema([("detection_id", pa.string()), ("pass_ts_utc", pa.string()), ("lat", pa.float64()),
                    ("lon", pa.float64()), ("est_length_m", pa.float64()), ("est_width_m", pa.float64()),
                    ("est_heading_deg", pa.float64()), ("chip_path", pa.string()), ("label", pa.string())])


def D(dx=0.0, dy=0.0, heading=45.0, length=60.0, width=55.0, label="UNMATCHED_SAR_TARGET", i=0):
    lat, lon = ll(dx, dy)
    return {"detection_id": f"d{i}", "lat": lat, "lon": lon, "est_length_m": length, "est_width_m": width,
            "est_heading_deg": heading, "label": label}


def write_pass(d, k, dets, bbox=BBOX, coverage=True, ts=None):
    ts = ts or (T0 + timedelta(days=k)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stem = f"s1_grd_p{k:02d}"
    rows = [dict(r, pass_ts_utc=ts, chip_path=f"data/sar/crops/{stem}.tif") for r in dets]
    t = pa.Table.from_pylist(rows, schema=SCHEMA) if rows else SCHEMA.empty_table()
    meta = {"pass_ts_utc": ts, "crop_bbox": bbox, "summary": {"coverage_verified": coverage}}
    t = t.replace_schema_metadata({b"drk_vssl": json.dumps(meta).encode()})
    d.mkdir(parents=True, exist_ok=True)
    pq.write_table(t, d / f"matched_{stem}.parquet")


@pytest.fixture
def env(tmp_path):
    sar = tmp_path / "outputs" / "sar"
    sar.mkdir(parents=True)
    out = tmp_path / "outputs" / "review_queue"
    mask = tmp_path / "masks" / "manual_infra_mask.geojson"
    mask.parent.mkdir(parents=True)
    src = REPO / "masks" / "manual_infra_mask.geojson"
    if src.is_file():
        mask.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")
    else:
        mask.write_text(json.dumps({"type": "FeatureCollection", "name": "drk_vssl_manual_infra_mask",
                                    "features": []}), encoding="utf-8")
    return {"sar": sar, "db": out / "review_queue.sqlite", "ev": out / "evidence", "mask": mask,
            "mon": out / "monitored_stationary_vessels.geojson", "tmp": tmp_path}


def run(env):
    return rq.ingest(env["sar"], env["db"], env["ev"])


def rows(env):
    con = rq.connect(env["db"])
    try:
        return rq.list_targets(con)
    finally:
        con.close()


def hit_pattern(env, pattern, bboxes=None, **kw):
    for k, h in enumerate(pattern):
        write_pass(env["sar"], k, [D(**kw)] if h else [], bbox=(bboxes[k] if bboxes else BBOX))


def platform(env, n=4):
    for k in range(n):
        write_pass(env["sar"], k, [D(dx=3.0 * (k % 2), dy=-2.0 * (k % 2), heading=(90.0 + 0.5 * k),
                                     length=60, width=55)])


def tanker(env):
    heads = [0.0, 60.0, 120.0, 170.0]
    offs = [(0, 0), (180, 60), (240, 220), (60, 260)]
    for k, (h, (dx, dy)) in enumerate(zip(heads, offs)):
        write_pass(env["sar"], k, [D(dx=dx, dy=dy, heading=h, length=250.0, width=45.0)])


# ---------------------------------------------------------------- constants / reuse
def test_constants_fixed_and_shared_with_phase2b():
    import benchmark_phase2b as b
    assert rq.PERSISTENT_MIN_PASSES == 3 and rq.PERSISTENT_LAST_N_PASSES == 4
    assert rq.PERSISTENT_WATCH_CIRCLE_M == 500.0 == b.PERSISTENT_WATCH_CIRCLE_M
    assert rq.INFRA_BUFFER_M == 150.0 and rq.MONITOR_RADIUS_M == 200.0
    assert rq.METRIC_CRS == "EPSG:32648"
    assert rq.DEFAULT_DB_PATH.parts[-3:] == ("outputs", "review_queue", "review_queue.sqlite")
    assert rq.DEFAULT_MANUAL_MASK.parts[-2:] == ("masks", "manual_infra_mask.geojson")


# ---------------------------------------------------------------- 3-of-4 gating
def test_two_of_four_stays_out(env):
    hit_pattern(env, [1, 0, 1, 0])
    r = run(env)
    assert r["n_queued_this_run"] == 0 and rows(env) == []


def test_three_of_four_enters(env):
    hit_pattern(env, [1, 0, 1, 1])
    r = run(env)
    assert r["n_queued_this_run"] == 1
    (row,) = rows(env)
    assert row["pass_count"] == 3 and row["pass_hit_rate"] == 0.75
    assert row["disposition"] == "PENDING" and row["optical_status"] == "NOT_FOUND"
    assert row["s2_optical_chip_path"] is None and row["reviewer_notes"] is None
    assert row["first_seen_ts"] < row["last_seen_ts"]


def test_non_covering_passes_do_not_dilute_window(env):
    # 6 passes; 2 in the middle do not cover the target. Covering passes: 0,1,4,5 -> hits 0,4,5 = 3 of 4.
    bxs = [BBOX, BBOX, FAR_BBOX, FAR_BBOX, BBOX, BBOX]
    hit_pattern(env, [1, 0, 0, 0, 1, 1], bboxes=bxs)
    run(env)
    (row,) = rows(env)
    assert row["pass_count"] == 3 and row["pass_hit_rate"] == 0.75


def test_covering_but_empty_passes_do_dilute(env):
    # same hit pattern but middle passes DO cover: window = last 4 covering = 2,3,4,5 -> 2 hits; 0..3 -> 1 hit.
    hit_pattern(env, [1, 0, 0, 0, 1, 1])
    run(env)
    assert rows(env) == []


def test_matched_ais_detections_ignored(env):
    for k in range(4):
        write_pass(env["sar"], k, [D(label="MATCHED_AIS")])
    run(env)
    assert rows(env) == []


# ---------------------------------------------------------------- fixed-anchor watch circle
def test_fixed_anchor_no_chain_drift(env):
    # Drifts 300 m per pass east: each step < 500 m but pass 2 is 600 m from the first sighting.
    for k in range(4):
        write_pass(env["sar"], k, [D(dx=300.0 * k)])
    run(env)
    assert rows(env) == []  # no circle gets 3 hits


def test_within_500m_of_first_sighting_stays_one_target(env):
    for k, dx in enumerate([0.0, 450.0, -450.0, 480.0]):
        write_pass(env["sar"], k, [D(dx=dx)])
    run(env)
    (row,) = rows(env)
    assert row["pass_count"] == 4
    assert 900.0 < row["centroid_spread_m"] < 960.0  # max pairwise, not distance to anchor


def test_just_over_500m_starts_new_circle(env):
    for k, dx in enumerate([0.0, 0.0, 501.0, 501.0]):
        write_pass(env["sar"], k, [D(dx=dx)])
    run(env)
    assert rows(env) == []


# ---------------------------------------------------------------- priors + stats
def test_axial_heading_var_handles_0_180_symmetry():
    assert rq.axial_heading_var_deg([0.0, 180.0, 0.0, 180.0]) == pytest.approx(0.0, abs=1e-6)
    assert rq.axial_heading_var_deg([179.0, 1.0, 0.5, 179.5]) < 2.0
    assert rq.axial_heading_var_deg([0.0, 45.0, 90.0, 135.0]) == 90.0
    assert rq.axial_heading_var_deg([10.0]) is None
    assert rq.axial_heading_var_deg([None, 10.0]) is None


def test_classify_prior_rules():
    assert rq.classify_prior(20.0, 1.0, 1.1) == rq.PRIOR_INFRA
    assert rq.classify_prior(50.0, 5.0, None) == rq.PRIOR_INFRA
    assert rq.classify_prior(200.0, 40.0, 5.5) == rq.PRIOR_VESSEL
    assert rq.classify_prior(200.0, 40.0, 1.2) == rq.PRIOR_AMBIGUOUS   # not elongated
    assert rq.classify_prior(200.0, 2.0, 5.5) == rq.PRIOR_AMBIGUOUS    # heading fixed
    assert rq.classify_prior(20.0, 30.0, 5.0) == rq.PRIOR_AMBIGUOUS    # tight but rotating
    assert rq.classify_prior(20.0, None, 5.0) == rq.PRIOR_AMBIGUOUS
    assert rq.classify_prior(600.0, 40.0, 5.5) == rq.PRIOR_AMBIGUOUS


def test_rigid_platform_prior(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    assert row["centroid_spread_m"] <= 50.0
    assert row["heading_var_deg"] < 1.0
    assert row["classification_prior"] == "LIKELY_UNLISTED_INFRA"


def test_tide_swinging_tanker_prior(env):
    tanker(env)
    run(env)
    (row,) = rows(env)
    assert 50.0 < row["centroid_spread_m"] <= 500.0
    assert row["heading_var_deg"] >= 20.0
    assert row["classification_prior"] == "LIKELY_STATIONARY_VESSEL"
    con = sqlite3.connect(env["db"])
    asp = con.execute("SELECT mean_aspect_ratio FROM target_meta").fetchone()[0]
    con.close()
    assert asp == pytest.approx(250.0 / 45.0, rel=1e-3)


def test_sighting_stats_centroid_and_std():
    lats, lons = zip(*[ll(-100, 0), ll(100, 0)])
    s = rq.sighting_stats(lats, lons)
    assert s["centroid_spread_m"] == pytest.approx(200.0, abs=0.5)
    assert s["centroid_std_m"] == pytest.approx(100.0, abs=0.5)
    assert s["lat"] == pytest.approx(CENTER[0], abs=1e-6) and s["lon"] == pytest.approx(CENTER[1], abs=1e-6)


# ---------------------------------------------------------------- schema + ids
def test_schema_has_exact_spec_columns(env):
    platform(env)
    run(env)
    con = sqlite3.connect(env["db"])
    cols = [r[1] for r in con.execute("PRAGMA table_info(review_queue)")]
    pk = [r[1] for r in con.execute("PRAGMA table_info(review_queue)") if r[5]]
    con.close()
    assert cols == ["target_id", "lat", "lon", "centroid_spread_m", "centroid_std_m", "heading_var_deg",
                    "first_seen_ts", "last_seen_ts", "pass_count", "pass_hit_rate", "s1_sar_chip_paths_json",
                    "s2_optical_chip_path", "optical_status", "disposition", "reviewer_notes",
                    "classification_prior", "evidence_bundle_path"]
    assert pk == ["target_id"]


def test_db_check_constraints_reject_bad_values(env):
    platform(env)
    run(env)
    con = sqlite3.connect(env["db"])
    with pytest.raises(sqlite3.IntegrityError):
        con.execute("UPDATE review_queue SET disposition = 'DARK_SHIP'")
    with pytest.raises(sqlite3.IntegrityError):
        con.execute("UPDATE review_queue SET optical_status = 'MAYBE'")
    con.close()


def test_target_id_stable_when_more_passes_arrive(env):
    for k in range(3):
        write_pass(env["sar"], k, [D()])
    run(env)
    (a,) = rows(env)
    assert a["target_id"].startswith("PUT_20261101_")
    write_pass(env["sar"], 3, [D(dx=10.0)])
    write_pass(env["sar"], 4, [D(dx=-10.0)])
    run(env)
    (b,) = rows(env)
    assert b["target_id"] == a["target_id"] and b["pass_count"] == 5
    lat, lon = ll(0, 0)
    h = hashlib.sha1(f"2026-11-01T22:45:12Z|{lat:.6f}|{lon:.6f}".encode()).hexdigest()[:12]
    assert a["target_id"] == f"PUT_20261101_{h}"


# ---------------------------------------------------------------- idempotent re-ingest
def test_reingest_idempotent_and_preserves_human_fields(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    tid = row["target_id"]
    rq.dispose(tid, "DEFERRED_CLOUD_COVER", "cloud over target 2026-11-05", env["db"], env["mask"], env["mon"])
    con = sqlite3.connect(env["db"])
    con.execute("UPDATE review_queue SET optical_status='CLOUD_BLOCKED', s2_optical_chip_path='s2/x.tif'")
    con.commit()
    con.close()
    r1 = run(env)
    r2 = run(env)
    assert r1["n_new"] == 0 and r2["n_new"] == 0 and r2["n_total_in_db"] == 1
    (after,) = rows(env)
    assert after["disposition"] == "DEFERRED_CLOUD_COVER"
    assert after["reviewer_notes"] == "cloud over target 2026-11-05"
    assert after["optical_status"] == "CLOUD_BLOCKED" and after["s2_optical_chip_path"] == "s2/x.tif"
    con = sqlite3.connect(env["db"])
    assert con.execute("SELECT COUNT(*) FROM target_sightings").fetchone()[0] == 4
    con.close()


def test_reingest_updates_stats(env):
    for k in range(3):
        write_pass(env["sar"], k, [D(dx=0.0)])
    run(env)
    (a,) = rows(env)
    rq.dispose(a["target_id"], "DEFERRED_CLOUD_COVER", "keep me", env["db"], env["mask"], env["mon"])
    write_pass(env["sar"], 3, [D(dx=120.0)])
    run(env)
    (b,) = rows(env)
    assert b["pass_count"] == 4 and b["last_seen_ts"] > a["last_seen_ts"]
    assert b["centroid_spread_m"] == pytest.approx(120.0, abs=1.0)
    assert b["reviewer_notes"] == "keep me" and b["disposition"] == "DEFERRED_CLOUD_COVER"


# ---------------------------------------------------------------- dispositions + masks
def _mask_feats(env):
    return json.loads(env["mask"].read_text())["features"]


def test_verified_infra_appends_once_dedup(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    before = json.loads(env["mask"].read_text())
    r1 = rq.dispose(row["target_id"], "VERIFIED_UNLISTED_INFRA", "jacket platform", env["db"], env["mask"],
                    env["mon"], reviewer="ace")
    r2 = rq.dispose(row["target_id"], "VERIFIED_UNLISTED_INFRA", "jacket platform", env["db"], env["mask"],
                    env["mon"], reviewer="ace")
    assert r1["mask_added"] is True and r2["mask_added"] is False
    feats = _mask_feats(env)
    assert len(feats) == len(before["features"]) + 1
    f = feats[-1]
    assert f["properties"]["target_id"] == row["target_id"] and f["properties"]["buffer_m"] == 150.0
    assert f["properties"]["feature_type"] == "verified_unlisted_infra"
    assert set(before.get("drk_vssl", {}).get("feature_properties", [])) <= set(f["properties"])
    poly = shape(f["geometry"])
    assert poly.contains(Point(row["lon"], row["lat"]))
    # radius ~150 m in UTM
    cx, cy = TO_M.transform(row["lon"], row["lat"])
    xs, ys = TO_M.transform(*zip(*poly.exterior.coords))
    import math
    rads = [math.hypot(x - cx, y - cy) for x, y in zip(xs, ys)]
    assert min(rads) == pytest.approx(150.0, abs=1.0) and max(rads) == pytest.approx(150.0, abs=1.0)
    assert json.loads(env["mask"].read_text()).get("drk_vssl") == before.get("drk_vssl")
    assert not env["mon"].exists()
    assert not list(env["mask"].parent.glob("*.part"))


def test_stationary_vessel_never_masked_and_monitored(env):
    tanker(env)
    run(env)
    (row,) = rows(env)
    before = env["mask"].read_bytes()
    r = rq.dispose(row["target_id"], "STATIONARY_UNMATCHED_VESSEL", "VLCC swinging at anchor", env["db"],
                   env["mask"], env["mon"])
    rq.dispose(row["target_id"], "STATIONARY_UNMATCHED_VESSEL", "VLCC swinging at anchor", env["db"],
               env["mask"], env["mon"])
    assert r["mask_added"] is False and r["monitored_added"] is True
    assert env["mask"].read_bytes() == before
    fc = json.loads(env["mon"].read_text())
    assert len(fc["features"]) == 1
    p = fc["features"][0]["properties"]
    assert p["target_id"] == row["target_id"] and p["watch_radius_m"] == 200.0 and p["masked"] is False
    assert fc["features"][0]["geometry"]["type"] == "Point"


def test_switching_from_infra_to_vessel_removes_mask(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    n0 = len(_mask_feats(env))
    rq.dispose(row["target_id"], "VERIFIED_UNLISTED_INFRA", None, env["db"], env["mask"], env["mon"])
    assert len(_mask_feats(env)) == n0 + 1
    r = rq.dispose(row["target_id"], "STATIONARY_UNMATCHED_VESSEL", "was a ship", env["db"], env["mask"], env["mon"])
    assert r["mask_removed"] is True and len(_mask_feats(env)) == n0
    assert json.loads(env["mon"].read_text())["features"][0]["properties"]["target_id"] == row["target_id"]


def test_deferred_cloud_stays_unmasked_and_queued(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    before = env["mask"].read_bytes()
    r = rq.dispose(row["target_id"], "DEFERRED_CLOUD_COVER", "100% cloud", env["db"], env["mask"], env["mon"])
    assert r["mask_added"] is False and env["mask"].read_bytes() == before
    con = rq.connect(env["db"])
    pend = rq.list_targets(con, "DEFERRED_CLOUD_COVER")
    con.close()
    assert [p["target_id"] for p in pend] == [row["target_id"]]
    assert not env["mon"].exists()


def test_dispose_rejects_bad_status_and_unknown_target(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    with pytest.raises(rq.ReviewQueueError):
        rq.dispose(row["target_id"], "DARK_SHIP", None, env["db"], env["mask"], env["mon"])
    with pytest.raises(rq.ReviewQueueError):
        rq.dispose("PUT_nope", "PENDING", None, env["db"], env["mask"], env["mon"])


def test_disposition_logged(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    rq.dispose(row["target_id"], "DEFERRED_CLOUD_COVER", "a", env["db"], env["mask"], env["mon"], reviewer="ace")
    rq.dispose(row["target_id"], "PENDING", "b", env["db"], env["mask"], env["mon"], reviewer="ace")
    con = sqlite3.connect(env["db"])
    log = con.execute("SELECT disposition, reviewer, notes FROM disposition_log ORDER BY id").fetchall()
    con.close()
    assert log == [("DEFERRED_CLOUD_COVER", "ace", "a"), ("PENDING", "ace", "b")]


# ---------------------------------------------------------------- evidence bundles
REQUIRED_BUNDLE_KEYS = {"target_id", "observable_label", "classification_prior", "confidence", "coverage_verified",
                        "sar_timestamp_offset_sec", "s1_sar_chip_paths", "s2_optical_chip_path", "optical_status",
                        "caveats_json"}


def test_evidence_bundle_written_with_required_fields(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    bp = Path(row["evidence_bundle_path"])
    assert bp.parent == env["ev"].resolve() and bp.name == f"{row['target_id']}.json"
    b = json.loads(bp.read_text())
    assert REQUIRED_BUNDLE_KEYS <= set(b)
    assert b["observable_label"] == "PERSISTENT_UNVERIFIED_TARGET"
    assert b["classification_prior"] == "LIKELY_UNLISTED_INFRA"
    assert b["confidence"] in ("Low", "Medium", "High") and b["confidence"] == "High"
    assert b["coverage_verified"] is True
    assert b["s1_sar_chip_paths"] == [f"data/sar/crops/s1_grd_p{k:02d}.tif" for k in range(4)]
    assert b["s2_optical_chip_path"] is None and b["optical_status"] == "NOT_FOUND"
    off = b["sar_timestamp_offset_sec"]
    assert off["offsets_from_first_sec"] == [0.0, 86400.0, 172800.0, 259200.0]
    assert off["span_sec"] == 259200.0 and off["median_interval_sec"] == 86400.0
    assert isinstance(b["caveats_json"], list) and b["caveats_json"]
    assert any("Not proof" in c for c in b["caveats_json"])
    assert any("Optical check" in c for c in b["caveats_json"])
    assert json.loads(row["s1_sar_chip_paths_json"]) == b["s1_sar_chip_paths"]


def test_bundle_coverage_false_lowers_confidence(env):
    for k in range(4):
        write_pass(env["sar"], k, [D(heading=90.0)], coverage=(k != 2))
    run(env)
    (row,) = rows(env)
    b = json.loads(Path(row["evidence_bundle_path"]).read_text())
    assert b["coverage_verified"] is False and b["confidence"] == "Low"
    assert any("outage" in c for c in b["caveats_json"])


def test_bundle_coverage_unknown_caveat(env):
    for k in range(3):
        write_pass(env["sar"], k, [D(heading=90.0)], coverage=None)
    run(env)
    (row,) = rows(env)
    b = json.loads(Path(row["evidence_bundle_path"]).read_text())
    assert b["coverage_verified"] is None and b["confidence"] == "Medium"
    assert any("not verified" in c for c in b["caveats_json"])


def test_bundle_updated_after_disposition(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    rq.dispose(row["target_id"], "DEFERRED_CLOUD_COVER", "recheck", env["db"], env["mask"], env["mon"])
    b = json.loads(Path(row["evidence_bundle_path"]).read_text())
    assert b["disposition"] == "DEFERRED_CLOUD_COVER" and b["reviewer_notes"] == "recheck"


# ---------------------------------------------------------------- safety + CLI
@pytest.mark.parametrize("name", ["anchorages.geojson", "anchorages_phase3.geojson", "dark_events_phase1.parquet",
                                  "matched_s1_grd_p00.parquet", "benchmark_summary_phase2b.json"])
def test_guard_refuses_protected_files(tmp_path, name):
    with pytest.raises(rq.ReviewQueueError):
        rq.guard_write_path(tmp_path / name)
    with pytest.raises(rq.ReviewQueueError):
        rq.guard_write_path(tmp_path / name, allow_manual_mask=True)


def test_guard_refuses_phase_output_dirs(tmp_path):
    for p in [tmp_path / "outputs" / "q.sqlite", tmp_path / "outputs" / "sar" / "q.sqlite",
              tmp_path / "outputs" / "ais_phase3" / "q.sqlite", tmp_path / "masks" / "q.sqlite"]:
        with pytest.raises(rq.ReviewQueueError):
            rq.guard_write_path(p)
    assert rq.guard_write_path(tmp_path / "outputs" / "review_queue" / "q.sqlite")


def test_manual_mask_cannot_be_anchorages(env):
    platform(env)
    run(env)
    (row,) = rows(env)
    bad = env["tmp"] / "masks" / "anchorages.geojson"
    with pytest.raises(rq.ReviewQueueError):
        rq.dispose(row["target_id"], "VERIFIED_UNLISTED_INFRA", None, env["db"], bad, env["mon"])
    assert not bad.exists()


def test_ingest_never_touches_inputs(env):
    platform(env)
    before = {p.name: p.read_bytes() for p in env["sar"].iterdir()}
    mask_before = env["mask"].read_bytes()
    run(env)
    assert {p.name: p.read_bytes() for p in env["sar"].iterdir()} == before
    assert env["mask"].read_bytes() == mask_before


def test_no_inputs_errors(env):
    with pytest.raises(rq.ReviewQueueError):
        run(env)


def test_cli_ingest_list_dispose(env, capsys):
    tanker(env)
    base = ["--sar-dir", str(env["sar"]), "--db-path", str(env["db"]), "--manual-mask", str(env["mask"])]
    assert rq.main(base) == 0
    assert rq.main(base + ["--pending"]) == 0
    out = capsys.readouterr().out
    assert "LIKELY_STATIONARY_VESSEL" in out and "PENDING" in out
    (row,) = rows(env)
    assert rq.main(base + ["--dispose", row["target_id"], "--status", "STATIONARY_UNMATCHED_VESSEL",
                           "--notes", "tanker at anchor", "--reviewer", "ace"]) == 0
    assert env["mon"].exists()
    assert rq.main(base + ["--show", row["target_id"]]) == 0
    assert "tanker at anchor" in capsys.readouterr().out
    assert rq.main(base + ["--dispose", row["target_id"]]) == 1
    assert rq.main(base + ["--dispose", row["target_id"], "--status", "BOGUS"]) == 1
