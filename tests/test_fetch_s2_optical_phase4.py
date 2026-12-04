"""Offline tests for fetch_s2_optical_phase4.py. All HTTP is faked; DBs and outputs live in tmp_path."""
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from pyproj import Transformer

import fetch_s2_optical_phase4 as op
import fetch_sar_phase2a as sar
import review_queue_phase4 as rq

PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64
CENTER = (1.85, 104.75)
T0 = datetime(2026, 11, 1, 22, 45, 12, tzinfo=timezone.utc)
LAST_SEEN = T0 + timedelta(days=3)  # 4 passes, one per day
TO_M = Transformer.from_crs("EPSG:4326", "EPSG:32648", always_xy=True)
TO_LL = Transformer.from_crs("EPSG:32648", "EPSG:4326", always_xy=True)
CX, CY = TO_M.transform(CENTER[1], CENTER[0])
BBOX = list(sar.bbox_around(*CENTER))
SCHEMA = pa.schema([("detection_id", pa.string()), ("pass_ts_utc", pa.string()), ("lat", pa.float64()),
                    ("lon", pa.float64()), ("est_length_m", pa.float64()), ("est_width_m", pa.float64()),
                    ("est_heading_deg", pa.float64()), ("chip_path", pa.string()), ("label", pa.string())])
TOKEN_URL = sar.TOKEN_URL
CAT = sar.CATALOG_SEARCH_PATH
PROC = sar.PROCESS_PATH


@pytest.fixture(autouse=True)
def no_real_http(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("real HTTP attempted")
    monkeypatch.setattr(requests.Session, "request", boom)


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


def scene(days_before, cc, sid=None, covers=True):
    t = LAST_SEEN - timedelta(days=days_before)
    if covers:
        ring = [[104.0, 1.0], [106.0, 1.0], [106.0, 3.0], [104.0, 3.0], [104.0, 1.0]]
    else:  # footprint east of target
        ring = [[104.80, 1.0], [106.0, 1.0], [106.0, 3.0], [104.80, 3.0], [104.80, 1.0]]
    return {"id": sid or f"S2B_MSIL2A_{t.strftime('%Y%m%dT%H%M%S')}_cc{cc}", "type": "Feature",
            "geometry": {"type": "Polygon", "coordinates": [ring]},
            "properties": {"datetime": t.strftime("%Y-%m-%dT%H:%M:%S.024Z"), "eo:cloud_cover": cc,
                           "platform": "sentinel-2b"}}


class FakeCDSE:
    """Catalog filters the given scene archive by the request datetime range."""

    def __init__(self, archive, process_status=200, process_body=PNG):
        self.archive = archive
        self.calls = []
        self.process_status, self.process_body = process_status, process_body

    def post(self, url, **kw):
        self.calls.append((url, kw))
        if url == TOKEN_URL:
            return FakeResp(json_body={"access_token": "tok", "expires_in": 600})
        if url.endswith(CAT):
            body = kw["json"]
            assert body["collections"] == ["sentinel-2-l2a"]
            a, b = (sar.parse_utc(x) for x in body["datetime"].split("/"))
            feats = [f for f in self.archive if a <= sar.parse_utc(f["properties"]["datetime"]) <= b]
            return FakeResp(json_body={"features": feats, "context": {}})
        if url.endswith(PROC):
            return FakeResp(status=self.process_status, content=self.process_body,
                            headers={"x-processingunits-spent": "1.0"})
        raise AssertionError(f"unexpected URL {url}")

    def calls_to(self, suffix):
        return [c for c in self.calls if c[0].endswith(suffix)]

    def windows(self):
        out = []
        for _, kw in self.calls_to(CAT):
            a, b = (sar.parse_utc(x) for x in kw["json"]["datetime"].split("/"))
            out.append(round((b - a).total_seconds() / 86400))
        return out


def cfg():
    return sar.Config(client_id="id", client_secret="secret")


# ---------------------------------------------------------------- queue fixture
def write_pass(d, k):
    lat, lon = CENTER
    ts = (T0 + timedelta(days=k)).strftime("%Y-%m-%dT%H:%M:%SZ")
    row = {"detection_id": "d0", "pass_ts_utc": ts, "lat": lat, "lon": lon, "est_length_m": 60.0,
           "est_width_m": 55.0, "est_heading_deg": 90.0, "chip_path": f"data/sar/p{k}.tif",
           "label": "UNMATCHED_SAR_TARGET"}
    t = pa.Table.from_pylist([row], schema=SCHEMA)
    meta = {"pass_ts_utc": ts, "crop_bbox": BBOX, "summary": {"coverage_verified": True}}
    pq.write_table(t.replace_schema_metadata({b"drk_vssl": json.dumps(meta).encode()}),
                   d / f"matched_s1_grd_p{k:02d}.parquet")


@pytest.fixture
def q(tmp_path):
    sar_dir = tmp_path / "outputs" / "sar"
    sar_dir.mkdir(parents=True)
    for k in range(4):
        write_pass(sar_dir, k)
    out = tmp_path / "outputs" / "review_queue"
    db = out / "review_queue.sqlite"
    rq.ingest(sar_dir, db, out / "evidence")
    con = rq.connect(db)
    (row,) = rq.list_targets(con)
    con.close()
    return {"sar": sar_dir, "db": db, "ev": out / "evidence", "opt": out / "optical", "tid": row["target_id"],
            "mask": tmp_path / "masks" / "manual_infra_mask.geojson", "mon": out / "mon.geojson", "tmp": tmp_path}


def go(q, archive, **kw):
    s = FakeCDSE(archive)
    c = cfg()
    kw.setdefault("optical_dir", q["opt"])
    res = op.run(s, sar.TokenProvider(c, s), c, q["db"], **kw)
    return s, res


def row(q):
    con = rq.connect(q["db"])
    try:
        return rq.get_target(con, q["tid"])
    finally:
        con.close()


def bundle(q):
    return json.loads(Path(row(q)["evidence_bundle_path"]).read_text())


# ---------------------------------------------------------------- pure logic
def test_constants():
    assert op.CLOUD_MAX_PCT == 15.0 and op.WINDOW_A_DAYS == 30 and op.WINDOW_B_DAYS == 180
    assert op.CROP_SIZE_M == 5000.0 and op.CROP_PX == 500
    assert op.DEFAULT_OPTICAL_DIR.parts[-3:] == ("outputs", "review_queue", "optical")
    assert op.DEFAULT_STATUSES == ("PENDING", "DEFERRED_CLOUD_COVER")


def test_pick_clear_prefers_clearest_then_recent():
    sc = [op.feature_to_scene(scene(d, cc)) for d, cc in [(20, 10.0), (5, 3.0), (2, 3.0), (1, 15.0)]]
    best = op.pick_clear(sc)
    assert best.cloud_cover == 3.0 and best.acquired.date() == (LAST_SEEN - timedelta(days=2)).date()
    assert op.pick_clear([op.feature_to_scene(scene(1, 15.0))]) is None  # 15 % is not clear
    assert op.pick_clear([op.feature_to_scene(scene(1, None))]) is None  # unknown cloud not clear


def test_scene_footprint_must_contain_target():
    sc = [op.feature_to_scene(scene(3, 2.0, covers=False)), op.feature_to_scene(scene(4, 2.0))]
    cov = op.scenes_covering(sc, *CENTER)
    assert len(cov) == 1 and cov[0].acquired.date() == (LAST_SEEN - timedelta(days=4)).date()


def test_search_body_has_no_cloud_filter_and_5km_bbox():
    a = datetime(2026, 10, 1, tzinfo=timezone.utc)
    b = op.build_search_body(a, a + timedelta(days=30), sar.bbox_around(*CENTER))
    assert "filter" not in b and b["collections"] == ["sentinel-2-l2a"]
    assert b["bbox"] == pytest.approx(BBOX)


def test_process_payload_true_color():
    p = op.build_process_payload(BBOX, LAST_SEEN)
    assert p["input"]["data"][0]["type"] == "sentinel-2-l2a"
    assert p["output"]["width"] == 500 and p["output"]["responses"][0]["format"]["type"] == "image/png"
    for band in ("B04", "B03", "B02"):
        assert band in p["evalscript"]


# ---------------------------------------------------------------- Step A / B / C
def test_30d_clear_hit_no_fallback(q):
    s, res = go(q, [scene(10, 4.2), scene(3, 40.0)])
    assert s.windows() == [30]  # never widened
    assert len(s.calls_to(PROC)) == 1
    r = row(q)
    assert r["optical_status"] == "CLEAR"
    chip = Path(r["s2_optical_chip_path"])
    assert chip.is_file() and chip.read_bytes() == PNG and chip.parent == q["opt"]
    meta = json.loads(chip.with_name(chip.name.replace(".png", ".meta.json")).read_text())
    assert meta["scene_id"].endswith("_cc4.2") and meta["cloud_cover_pct"] == 4.2
    assert meta["search_window_days"] == 30 and meta["scene_ts_utc"] == sar.iso_z(LAST_SEEN - timedelta(days=10))
    assert meta["bbox"] == pytest.approx(BBOX) and meta["permanent_platform_only"] is False
    assert res[0]["optical_status"] == "CLEAR" and res[0]["search_window_days"] == 30
    assert not any("180-day" in c for c in bundle(q)["caveats_json"])


def test_30d_cloudy_then_180d_clear_fallback(q):
    s, res = go(q, [scene(120, 8.0), scene(150, 2.0), scene(12, 60.0), scene(4, 90.0)])
    assert s.windows() == [30, 180]
    r = row(q)
    assert r["optical_status"] == "CLEAR" and r["s2_optical_chip_path"]
    chip = Path(r["s2_optical_chip_path"])
    meta = json.loads(chip.with_name(chip.name.replace(".png", ".meta.json")).read_text())
    assert meta["search_window_days"] == 180 and meta["cloud_cover_pct"] == 2.0
    assert meta["permanent_platform_only"] is True
    assert any("permanent platforms only" in c for c in meta["caveats"])
    b = bundle(q)
    assert b["optical_check"]["permanent_platform_only"] is True
    assert b["optical_check"]["n_scenes_30d"] == 2 and b["optical_check"]["n_clear_30d"] == 0
    assert any("180-day archive fallback" in c and "NOT temporary moored vessels" in c for c in b["caveats_json"])


def test_cloud_blocked_both_windows(q):
    s, res = go(q, [scene(5, 30.0), scene(90, 15.0), scene(170, 80.0)])
    assert s.windows() == [30, 180]
    assert s.calls_to(PROC) == []
    r = row(q)
    assert r["optical_status"] == "CLOUD_BLOCKED" and r["s2_optical_chip_path"] is None
    assert not q["opt"].exists() or not list(q["opt"].iterdir())
    b = bundle(q)
    assert b["optical_status"] == "CLOUD_BLOCKED" and b["s2_optical_chip_path"] is None
    assert any("multi-pass SAR geometry" in c for c in b["caveats_json"])
    assert b["optical_check"]["n_scenes_180d"] == 3 and b["optical_check"]["n_clear_180d"] == 0


def test_cloudy_only_in_30d_and_nothing_older_is_cloud_blocked(q):
    go(q, [scene(5, 30.0)])
    assert row(q)["optical_status"] == "CLOUD_BLOCKED"


def test_zero_scenes_not_found(q):
    s, res = go(q, [scene(300, 1.0), scene(3, 1.0, covers=False)])  # too old / misses target
    assert s.windows() == [30, 180] and s.calls_to(PROC) == []
    r = row(q)
    assert r["optical_status"] == "NOT_FOUND" and r["s2_optical_chip_path"] is None
    assert any("NOT_FOUND" in c for c in bundle(q)["caveats_json"])


def test_as_of_overrides_last_seen(q):
    as_of = LAST_SEEN + timedelta(days=100)
    s, _ = go(q, [scene(10, 2.0)], as_of=as_of)  # 110 d before as_of -> only in 180 d window
    assert s.windows() == [30, 180]
    a, b = s.calls_to(CAT)[0][1]["json"]["datetime"].split("/")
    assert sar.parse_utc(b) == as_of and sar.parse_utc(a) == as_of - timedelta(days=30)
    assert row(q)["optical_status"] == "CLEAR"


# ---------------------------------------------------------------- DB + bundle integration
def test_db_update_preserves_disposition_and_notes(q):
    rq.dispose(q["tid"], "DEFERRED_CLOUD_COVER", "cloud on 11-03, recheck", q["db"], q["mask"], q["mon"],
               reviewer="ace")
    before = row(q)
    go(q, [scene(6, 5.0)])
    after = row(q)
    assert after["disposition"] == "DEFERRED_CLOUD_COVER" and after["reviewer_notes"] == "cloud on 11-03, recheck"
    for k in before:
        if k not in ("s2_optical_chip_path", "optical_status"):
            assert after[k] == before[k], k
    assert after["optical_status"] == "CLEAR"
    b = bundle(q)
    assert b["disposition"] == "DEFERRED_CLOUD_COVER" and b["reviewer_notes"] == "cloud on 11-03, recheck"
    assert b["s2_optical_chip_path"] == after["s2_optical_chip_path"] and b["optical_status"] == "CLEAR"
    assert b["target_id"] == q["tid"] and b["observable_label"] == "PERSISTENT_UNVERIFIED_TARGET"
    assert not q["mask"].exists()  # optical check never writes masks


def test_bundle_caveats_replaced_not_stacked(q):
    go(q, [scene(5, 30.0)])
    go(q, [scene(5, 30.0), scene(2, 3.0)])
    cav = bundle(q)["caveats_json"]
    opt = [c for c in cav if c.startswith("Optical check")]
    assert not any("CLOUD_BLOCKED" in c for c in opt) and any("CLEAR chip from the 30-day" in c for c in opt)
    assert any("Not proof" in c for c in cav)  # Phase 4-1 caveats kept
    assert len(cav) == len(set(cav))


def test_clear_to_cloud_blocked_clears_chip_path(q):
    go(q, [scene(5, 3.0)])
    assert row(q)["optical_status"] == "CLEAR"
    go(q, [scene(5, 50.0)], target_id=q["tid"])
    r = row(q)
    assert r["optical_status"] == "CLOUD_BLOCKED" and r["s2_optical_chip_path"] is None


def test_optical_checks_audit_rows(q):
    go(q, [scene(5, 50.0)])
    go(q, [scene(5, 50.0), scene(2, 1.0)])
    con = sqlite3.connect(q["db"])
    rows = con.execute("SELECT optical_status, search_window_days FROM optical_checks ORDER BY id").fetchall()
    con.close()
    assert rows == [("CLOUD_BLOCKED", 180), ("CLEAR", 30)]


def test_reingest_keeps_optical_result_and_caveats(q):
    go(q, [scene(150, 2.0)])
    rq.ingest(q["sar"], q["db"], q["ev"])
    r = row(q)
    assert r["optical_status"] == "CLEAR" and r["s2_optical_chip_path"]
    b = bundle(q)
    assert b["optical_status"] == "CLEAR" and b["optical_check"]["search_window_days"] == 180
    assert any("180-day archive fallback" in c for c in b["caveats_json"])


# ---------------------------------------------------------------- target selection
def test_default_targets_pending_and_deferred_only(q):
    rq.dispose(q["tid"], "STATIONARY_UNMATCHED_VESSEL", None, q["db"], q["mask"], q["mon"])
    s, res = go(q, [scene(5, 3.0)])
    assert res == [] and s.calls_to(CAT) == []
    s, res = go(q, [scene(5, 3.0)], target_id=q["tid"])
    assert len(res) == 1 and row(q)["optical_status"] == "CLEAR"
    assert row(q)["disposition"] == "STATIONARY_UNMATCHED_VESSEL"


def test_already_clear_skipped_unless_recheck(q):
    go(q, [scene(5, 3.0)])
    s, res = go(q, [scene(5, 3.0)])
    assert res == [] and s.calls_to(CAT) == []
    s, res = go(q, [scene(5, 3.0)], recheck=True)
    assert len(res) == 1 and s.calls_to(PROC) == []  # chip on disk, not re-downloaded


def test_unknown_target_errors(q):
    with pytest.raises(op.OpticalFetchError):
        go(q, [], target_id="PUT_nope")


def test_bad_process_response_leaves_db_unchanged(q):
    s = FakeCDSE([scene(5, 3.0)], process_body=b"<html>err</html>")
    c = cfg()
    with pytest.raises(op.OpticalFetchError):
        op.run(s, sar.TokenProvider(c, s), c, q["db"], q["opt"])
    r = row(q)
    assert r["optical_status"] == "NOT_FOUND" and r["s2_optical_chip_path"] is None


# ---------------------------------------------------------------- safety + CLI
def test_refuses_protected_output_dirs(q):
    for bad in [q["tmp"] / "masks", q["tmp"] / "outputs" / "sar", q["tmp"] / "outputs"]:
        with pytest.raises(rq.ReviewQueueError):
            go(q, [scene(5, 3.0)], optical_dir=bad)
    assert row(q)["optical_status"] == "NOT_FOUND"


def test_cli_offline_with_injected_session(q, capsys):
    s = FakeCDSE([scene(150, 2.0)])
    rc = op.main(["--db-path", str(q["db"])], session=s, cfg=cfg())
    assert rc == 0
    out = capsys.readouterr().out
    assert "[CLEAR]" in out and "(180 d)" in out
    assert s.calls[0][0] == TOKEN_URL


def test_cli_missing_creds_fails_before_network(q, monkeypatch, tmp_path):
    monkeypatch.delenv("SH_CLIENT_ID", raising=False)
    monkeypatch.delenv("SH_CLIENT_SECRET", raising=False)
    empty = tmp_path / "empty.env"
    empty.write_text("")
    assert op.main(["--db-path", str(q["db"]), "--env", str(empty)]) == 1
