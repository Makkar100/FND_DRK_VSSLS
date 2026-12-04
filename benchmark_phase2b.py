#!/usr/bin/env python3
"""
benchmark_phase2b.py - Phase 2B-2: SAR vs AIS benchmark over many S1 passes.

Input : outputs/sar/matched_<stem>.parquet + outputs/sar/ais_truth_<stem>.parquet
        (match_sar_ais_phase2b.py), paired by <stem>, sorted by pass_ts_utc.
Output: outputs/sar/benchmark_summary_phase2b.json
        outputs/sar/benchmark_summary_phase2b.md

Metrics (vessels >= MIN_HULL_LENGTH_M = 120 m only):
  TP = MATCHED_AIS detections whose AIS length_m >= 120 m
  FN = ais_truth rows tagged MISSED_GE_MIN_LENGTH
  FP (proxy, upper bound) = UNMATCHED_SAR_TARGET detections. Some may be real
     ships with AIS off, so Precision here is a LOWER bound.
  Matches to unknown-length or < 120 m AIS ships are counted apart and kept
  out of every >= 120 m numerator and denominator.
  Precision, Recall, F1, 95% Wilson CIs (None when the denominator is 0).
  Unmatched per 1,000 km^2 over scanned unmasked area. Area per pass:
     --crop-area-km2 (if given) > metadata unmasked_area_km2 >
     metadata crop_area_km2 > 25.0 km^2 (5 km x 5 km crop).
  meets_sample_gate = passes >= 10 and TP >= 100 (spec Stage 4).

Persistence (pre-registered, fixed: do NOT tune):
  UNMATCHED_SAR_TARGET detections are clustered across passes in time order.
  A watch circle is centred on the cluster's FIRST sighting, radius 500 m
  (UTM 48N). Per pass, each detection joins at most one circle and each circle
  takes at most one detection (1-to-1 optimal assignment); anything left seeds
  a new circle. Fixed centre = no chain drift: a target creeping > 500 m from
  its first sighting starts a new circle.
  Review Queue: circle hit in >= 3 of the last 4 passes that COVER its centre
  (crop bbox contains it), checked at every covering pass.

Python 3.10+ compatible. No network calls.
"""

from __future__ import annotations

import argparse
import glob
import json
import math
import os
import sys
import warnings
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from pyproj import Transformer

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_IN_DIR = SCRIPT_DIR / "outputs" / "sar"
DEFAULT_OUT_DIR = SCRIPT_DIR / "outputs" / "sar"
JSON_NAME = "benchmark_summary_phase2b.json"
MD_NAME = "benchmark_summary_phase2b.md"
METRIC_CRS = "EPSG:32648"

# ---- Pre-registered constants (do NOT tune) ----
MIN_HULL_LENGTH_M = 120.0
PERSISTENT_MIN_PASSES = 3
PERSISTENT_LAST_N_PASSES = 4
PERSISTENT_WATCH_CIRCLE_M = 500.0
GATE_MIN_PASSES = 10
GATE_MIN_TP = 100
DEFAULT_CROP_AREA_KM2 = 25.0
WILSON_Z = 1.959963984540054  # 95%

LABEL_MATCHED = "MATCHED_AIS"
LABEL_UNMATCHED = "UNMATCHED_SAR_TARGET"

_TO_M = Transformer.from_crs("EPSG:4326", METRIC_CRS, always_xy=True)


class BenchmarkInputError(ValueError):
    pass


# --------------------------------------------------------------------------
# Stats
# --------------------------------------------------------------------------
def ratio(k: int, n: int) -> float | None:
    return None if n <= 0 else k / n


def wilson_ci(k: int, n: int, z: float = WILSON_Z) -> tuple[float | None, float | None]:
    """Wilson score interval for k successes in n trials. n == 0 -> (None, None)."""
    if n <= 0:
        return None, None
    if not 0 <= k <= n:
        raise ValueError(f"need 0 <= k <= n, got k={k} n={n}")
    p = k / n
    z2 = z * z
    den = 1 + z2 / n
    mid = (p + z2 / (2 * n)) / den
    half = z * math.sqrt(p * (1 - p) / n + z2 / (4 * n * n)) / den
    return max(0.0, mid - half), min(1.0, mid + half)


def f1_score(p: float | None, r: float | None) -> float | None:
    if p is None or r is None:
        return None
    return 0.0 if p + r == 0 else 2 * p * r / (p + r)


def per_1000_km2(count: int, area_km2: float) -> float | None:
    return None if area_km2 <= 0 else count / area_km2 * 1000.0


# --------------------------------------------------------------------------
# Inputs
# --------------------------------------------------------------------------
def _expand(specs) -> list[Path]:
    out = []
    for s in specs:
        s = str(s)
        if any(ch in s for ch in "*?["):
            out.extend(Path(p) for p in glob.glob(s, recursive=True))
        elif Path(s).is_dir():
            out.extend(Path(s).glob("*.parquet"))
        elif Path(s).is_file():
            out.append(Path(s))
    return sorted({p.resolve() for p in out if p.suffix == ".parquet"})


def pair_files(specs) -> tuple[list[tuple[str, Path, Path]], list[str]]:
    """-> ([(stem, matched_path, truth_path)], [warnings for unpaired])."""
    matched, truth = {}, {}
    for p in _expand(specs):
        n = p.stem
        if n.startswith("matched_"):
            matched[n[len("matched_"):]] = p
        elif n.startswith("ais_truth_"):
            truth[n[len("ais_truth_"):]] = p
    pairs, notes = [], []
    for stem in sorted(set(matched) | set(truth)):
        if stem in matched and stem in truth:
            pairs.append((stem, matched[stem], truth[stem]))
        elif stem in matched:
            notes.append(f"no ais_truth_{stem}.parquet: pass skipped")
        else:
            notes.append(f"no matched_{stem}.parquet: pass skipped")
    return pairs, notes


def _meta(table) -> dict:
    md = table.schema.metadata or {}
    try:
        return json.loads(md.get(b"drk_vssl", b"{}").decode())
    except (ValueError, UnicodeDecodeError):
        return {}


def _parse_ts(s: str) -> datetime:
    return datetime.fromisoformat(str(s).replace("Z", "+00:00")).astimezone(timezone.utc)


def load_pass(stem: str, matched_path: Path, truth_path: Path, crop_area_km2: float | None = None) -> dict:
    import pyarrow.parquet as pq
    mt, tt = pq.read_table(matched_path), pq.read_table(truth_path)
    meta = _meta(mt)
    dets, truth = mt.to_pylist(), tt.to_pylist()
    ts = meta.get("pass_ts_utc")
    if not ts:
        vals = {r.get("pass_ts_utc") for r in dets + truth if r.get("pass_ts_utc")}
        if len(vals) != 1:
            raise BenchmarkInputError(f"{matched_path.name}: cannot read one pass_ts_utc")
        ts = vals.pop()
    if crop_area_km2 is not None:
        area, src = float(crop_area_km2), "cli --crop-area-km2"
    elif meta.get("unmasked_area_km2") is not None:
        area, src = float(meta["unmasked_area_km2"]), "meta unmasked_area_km2"
    elif meta.get("crop_area_km2") is not None:
        area, src = float(meta["crop_area_km2"]), "meta crop_area_km2"
    else:
        area, src = DEFAULT_CROP_AREA_KM2, "default 25 km2"
    return {"stem": stem, "pass_ts_utc": ts, "ts": _parse_ts(ts), "bbox": meta.get("crop_bbox"),
            "area_km2": area, "area_source": src, "dets": dets, "truth": truth,
            "coverage_verified": (meta.get("summary") or {}).get("coverage_verified")}


# --------------------------------------------------------------------------
# Ground-truth metrics
# --------------------------------------------------------------------------
def _len(v) -> float | None:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) and f > 0 else None


def classify_detection(r: dict) -> str:
    if r.get("label") == LABEL_UNMATCHED:
        return "unmatched"
    if r.get("label") != LABEL_MATCHED:
        return "other"
    L = _len(r.get("ais_length_m"))
    if r.get("is_unknown_length") or L is None:
        return "matched_unknown_length"
    return "tp" if L >= MIN_HULL_LENGTH_M else "matched_below_min"


def pass_counts(p: dict) -> dict:
    c = {"tp": 0, "unmatched": 0, "matched_unknown_length": 0, "matched_below_min": 0, "other": 0}
    for r in p["dets"]:
        c[classify_detection(r)] += 1
    c["fn"] = sum(t.get("recall_class") == "MISSED_GE_MIN_LENGTH" for t in p["truth"])
    c["ais_unmatched_unknown_length"] = sum(t.get("recall_class") == "UNMATCHED_UNKNOWN_LENGTH" for t in p["truth"])
    c["n_detections"] = len(p["dets"])
    c["possible_sts_partner"] = sum(bool(r.get("possible_unmatched_sts_partner")) for r in p["dets"])
    return c


def metrics(tp: int, fp: int, fn: int, area_km2: float, n_passes: int, n_det: int) -> dict:
    prec, rec = ratio(tp, tp + fp), ratio(tp, tp + fn)
    plo, phi = wilson_ci(tp, tp + fp)
    rlo, rhi = wilson_ci(tp, tp + fn)
    return {
        "tp": tp, "fp_proxy_unmatched": fp, "fn": fn,
        "precision": prec, "precision_ci95": [plo, phi], "precision_n": tp + fp,
        "recall": rec, "recall_ci95": [rlo, rhi], "recall_n": tp + fn,
        "f1": f1_score(prec, rec),
        "unmatched_rate": ratio(fp, n_det),
        "unmatched_per_1000_km2": per_1000_km2(fp, area_km2),
        "scanned_area_km2": area_km2,
        "meets_sample_gate": bool(n_passes >= GATE_MIN_PASSES and tp >= GATE_MIN_TP),
    }


# --------------------------------------------------------------------------
# Persistence (3 of last 4, 500 m watch circle)
# --------------------------------------------------------------------------
def _covers(bbox, lat: float, lon: float) -> bool:
    if not bbox:
        return True  # unknown footprint: assume covered
    a, b, c, d = bbox
    return a <= lon <= c and b <= lat <= d


def persistence(passes: list[dict], radius_m: float = PERSISTENT_WATCH_CIRCLE_M,
                min_hits: int = PERSISTENT_MIN_PASSES, last_n: int = PERSISTENT_LAST_N_PASSES) -> list[dict]:
    """Cluster unmatched SAR targets across time-ordered passes. Returns clusters."""
    from scipy.optimize import linear_sum_assignment
    clusters: list[dict] = []
    for k, p in enumerate(passes):
        dets = [r for r in p["dets"] if r.get("label") == LABEL_UNMATCHED
                and r.get("lat") is not None and r.get("lon") is not None]
        if not dets:
            continue
        x, y = _TO_M.transform([r["lon"] for r in dets], [r["lat"] for r in dets])
        dxy = np.column_stack([np.asarray(x), np.asarray(y)])
        assigned = set()
        if clusters:
            cxy = np.array([c["xy"] for c in clusters])
            dist = np.hypot(dxy[:, None, 0] - cxy[None, :, 0], dxy[:, None, 1] - cxy[None, :, 1])
            cost = np.where(dist <= radius_m, dist, 1e9)
            for i, j in zip(*linear_sum_assignment(cost)):
                if dist[i, j] <= radius_m:
                    clusters[j]["hits"][k] = {"detection_id": dets[i].get("detection_id"),
                                              "dist_m": round(float(dist[i, j]), 1),
                                              "est_length_m": dets[i].get("est_length_m")}
                    assigned.add(i)
        for i, r in enumerate(dets):
            if i in assigned:
                continue
            clusters.append({"cluster_id": f"wc_{len(clusters) + 1:04d}", "xy": dxy[i].tolist(),
                             "lat": r["lat"], "lon": r["lon"], "first_pass": k,
                             "hits": {k: {"detection_id": r.get("detection_id"), "dist_m": 0.0,
                                          "est_length_m": r.get("est_length_m")}}})

    for c in clusters:
        cover = [k for k, p in enumerate(passes) if k >= c["first_pass"] and _covers(p["bbox"], c["lat"], c["lon"])]
        c["covering_passes"] = len(cover)
        c["triggered"], c["trigger_pass_ts"], c["best_window_hits"] = False, None, 0
        for idx in range(len(cover)):
            window = cover[max(0, idx - last_n + 1): idx + 1]
            hits = sum(1 for k in window if k in c["hits"])
            c["best_window_hits"] = max(c["best_window_hits"], hits)
            if hits >= min_hits and not c["triggered"]:
                c["triggered"], c["trigger_pass_ts"] = True, passes[cover[idx]]["pass_ts_utc"]
    return clusters


def cluster_report(c: dict, passes: list[dict]) -> dict:
    lens = [h["est_length_m"] for h in c["hits"].values() if h.get("est_length_m") is not None]
    return {"cluster_id": c["cluster_id"], "lat": c["lat"], "lon": c["lon"],
            "n_hits": len(c["hits"]), "covering_passes": c["covering_passes"],
            "best_hits_in_last_4": c["best_window_hits"], "triggered": c["triggered"],
            "trigger_pass_ts_utc": c["trigger_pass_ts"],
            "hit_passes_utc": [passes[k]["pass_ts_utc"] for k in sorted(c["hits"])],
            "detection_ids": [c["hits"][k]["detection_id"] for k in sorted(c["hits"])],
            "max_offset_from_first_m": max(h["dist_m"] for h in c["hits"].values()),
            "mean_est_length_m": round(float(np.mean(lens)), 1) if lens else None}


def unique_footprint_km2(passes: list[dict]) -> float | None:
    """Area of the union of crop bboxes (km^2), None if any bbox unknown."""
    if not passes or any(not p["bbox"] for p in passes):
        return None
    import shapely
    from shapely.geometry import box
    from shapely.ops import unary_union
    u = unary_union([box(*p["bbox"]) for p in passes])
    um = shapely.transform(u, lambda c: np.column_stack(_TO_M.transform(c[:, 0], c[:, 1])))
    return float(um.area) / 1e6


# --------------------------------------------------------------------------
# Driver
# --------------------------------------------------------------------------
def run(inputs, out_dir: Path = DEFAULT_OUT_DIR, crop_area_km2: float | None = None) -> dict:
    pairs, notes = pair_files(inputs)
    if not pairs:
        raise BenchmarkInputError("no matched_*/ais_truth_* pairs found")
    passes = sorted((load_pass(s, m, t, crop_area_km2) for s, m, t in pairs), key=lambda p: p["ts"])

    per_pass, tot = [], {}
    for p in passes:
        c = pass_counts(p)
        for k, v in c.items():
            tot[k] = tot.get(k, 0) + v
        per_pass.append({"stem": p["stem"], "pass_ts_utc": p["pass_ts_utc"], "area_km2": round(p["area_km2"], 4),
                         "area_source": p["area_source"], "coverage_verified": p["coverage_verified"], **c})
    area = float(sum(p["area_km2"] for p in passes))
    n = len(passes)
    met = metrics(tot["tp"], tot["unmatched"], tot["fn"], area, n, tot["n_detections"])

    clusters = persistence(passes)
    queue = [cluster_report(c, passes) for c in clusters if c["triggered"]]
    foot = unique_footprint_km2(passes)
    report = {
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "constants": {"MIN_HULL_LENGTH_M": MIN_HULL_LENGTH_M, "PERSISTENT_MIN_PASSES": PERSISTENT_MIN_PASSES,
                      "PERSISTENT_LAST_N_PASSES": PERSISTENT_LAST_N_PASSES,
                      "PERSISTENT_WATCH_CIRCLE_M": PERSISTENT_WATCH_CIRCLE_M,
                      "GATE_MIN_PASSES": GATE_MIN_PASSES, "GATE_MIN_TP": GATE_MIN_TP,
                      "ci": "Wilson score 95%", "metric_crs": METRIC_CRS},
        "n_passes": n, "first_pass_utc": passes[0]["pass_ts_utc"], "last_pass_utc": passes[-1]["pass_ts_utc"],
        "metrics_ge_min_length": met,
        "separate_counts": {
            "matched_unknown_length_ais": tot["matched_unknown_length"],
            "matched_below_min_length_ais": tot["matched_below_min"],
            "ais_unmatched_unknown_length": tot["ais_unmatched_unknown_length"],
            "possible_sts_partner_flags": tot["possible_sts_partner"],
            "passes_coverage_verified": sum(p["coverage_verified"] is True for p in passes),
            "passes_coverage_not_verified": sum(p["coverage_verified"] is False for p in passes),
            "passes_coverage_unknown": sum(p["coverage_verified"] is None for p in passes),
        },
        "review_queue": {
            "rule": f"unmatched SAR target in >= {PERSISTENT_MIN_PASSES} of last {PERSISTENT_LAST_N_PASSES} "
                    f"covering passes within {PERSISTENT_WATCH_CIRCLE_M:.0f} m of first sighting (fixed, pre-registered)",
            "n_clusters": len(clusters), "n_triggered": len(queue),
            "triggered_per_pass": ratio(len(queue), n),
            "triggered_per_1000_km2_scanned": per_1000_km2(len(queue), area),
            "unique_footprint_km2": foot,
            "triggered_per_1000_km2_footprint": per_1000_km2(len(queue), foot) if foot else None,
            "clusters": queue,
        },
        "per_pass": per_pass,
        "notes": notes,
    }
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    jp, mp = out_dir / JSON_NAME, out_dir / MD_NAME
    for path, text in ((jp, json.dumps(report, indent=2) + "\n"), (mp, render_md(report))):
        tmp = path.with_name(path.name + ".part")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)
    report["paths"] = (jp, mp)
    return report


# --------------------------------------------------------------------------
# Rendering
# --------------------------------------------------------------------------
def _pct(v) -> str:
    return "n/a" if v is None else f"{100 * v:.1f}%"


def _ci(ci) -> str:
    lo, hi = ci
    return "n/a" if lo is None else f"{100 * lo:.1f}% – {100 * hi:.1f}%"


def _num(v, nd=2) -> str:
    return "n/a" if v is None else f"{v:.{nd}f}"


def render_md(r: dict) -> str:
    m, s, q = r["metrics_ge_min_length"], r["separate_counts"], r["review_queue"]
    gate = "MET" if m["meets_sample_gate"] else "NOT MET"
    L = [
        "# DRK VSSL Phase 2B: SAR vs AIS benchmark",
        "",
        f"Eastern OPL, Sentinel-1 VH CA-CFAR. {r['n_passes']} pass(es), "
        f"{r['first_pass_utc']} to {r['last_pass_utc']}. Generated {r['generated_utc']}.",
        "",
        f"All metrics use vessels >= {MIN_HULL_LENGTH_M:.0f} m only. Fixed, pre-registered thresholds.",
        "",
        "## Detection metrics",
        "",
        "| Metric | Value | 95% Wilson CI | n |",
        "|---|---|---|---|",
        f"| Precision (lower bound) | {_pct(m['precision'])} | {_ci(m['precision_ci95'])} | {m['precision_n']} |",
        f"| Recall | {_pct(m['recall'])} | {_ci(m['recall_ci95'])} | {m['recall_n']} |",
        f"| F1 | {_num(m['f1'], 3)} | | |",
        f"| Unmatched SAR targets per 1,000 km² | {_num(m['unmatched_per_1000_km2'])} | | {m['fp_proxy_unmatched']} |",
        f"| Unmatched rate (of all detections) | {_pct(m['unmatched_rate'])} | | |",
        "",
        "| Count | Value |",
        "|---|---|",
        f"| True positives (SAR matched to AIS >= {MIN_HULL_LENGTH_M:.0f} m) | {m['tp']} |",
        f"| False negatives (AIS >= {MIN_HULL_LENGTH_M:.0f} m, unmasked, no SAR match) | {m['fn']} |",
        f"| Unmatched SAR targets (proxy FP) | {m['fp_proxy_unmatched']} |",
        f"| Scanned unmasked area | {m['scanned_area_km2']:.1f} km² |",
        "",
        f"**Pre-alert sample gate: {gate}** (need >= {GATE_MIN_PASSES} passes and >= {GATE_MIN_TP} TP; "
        f"have {r['n_passes']} passes, {m['tp']} TP).",
        "",
        "## Kept apart (not in the >= 120 m metrics)",
        "",
        "| Count | Value |",
        "|---|---|",
        f"| SAR matched to AIS with unknown length | {s['matched_unknown_length_ais']} |",
        f"| SAR matched to AIS < {MIN_HULL_LENGTH_M:.0f} m | {s['matched_below_min_length_ais']} |",
        f"| AIS unknown length, unmatched, unmasked | {s['ais_unmatched_unknown_length']} |",
        f"| Possible STS partner flags | {s['possible_sts_partner_flags']} |",
        f"| Passes with AIS coverage verified / not / unknown | {s['passes_coverage_verified']} / "
        f"{s['passes_coverage_not_verified']} / {s['passes_coverage_unknown']} |",
        "",
        "## Review Queue (3 of last 4 passes, 500 m watch circle)",
        "",
        f"Rule: {q['rule']}.",
        "",
        "| Measure | Value |",
        "|---|---|",
        f"| Watch circles (all unmatched targets) | {q['n_clusters']} |",
        f"| Triggered (Review Queue) | {q['n_triggered']} |",
        f"| Triggered per pass | {_num(q['triggered_per_pass'], 3)} |",
        f"| Triggered per 1,000 km² scanned | {_num(q['triggered_per_1000_km2_scanned'])} |",
        f"| Triggered per 1,000 km² unique footprint | {_num(q['triggered_per_1000_km2_footprint'])} |",
        "",
    ]
    if q["clusters"]:
        L += ["| Circle | Lat | Lon | Hits | Best in last 4 | First triggered (UTC) | Mean len m |",
              "|---|---|---|---|---|---|---|"]
        for c in q["clusters"][:25]:
            L.append(f"| {c['cluster_id']} | {c['lat']:.5f} | {c['lon']:.5f} | {c['n_hits']} | "
                     f"{c['best_hits_in_last_4']} | {c['trigger_pass_ts_utc']} | {_num(c['mean_est_length_m'], 0)} |")
        if len(q["clusters"]) > 25:
            L.append(f"\n({len(q['clusters']) - 25} more in the JSON report.)")
        L.append("")
    L += [
        "## Caveats",
        "",
        "- Unmatched SAR target means no AIS position within 400 m at pass time. It is not proof of a "
        "vessel with AIS off: it can be a non-AIS ship, an unmapped structure, a ghost/sidelobe, or an AIS coverage gap.",
        "- Precision is a lower bound and the unmatched rate an upper bound, for that reason.",
        "- Unknown-length AIS ships are counted apart. If many are >= 120 m in reality, their matches are "
        "missing from TP and their misses are missing from FN, so Recall can be off in either direction.",
        "- Review Queue items need a human look. The 3-of-4 rule was fixed before the benchmark and was not tuned.",
        "",
    ]
    if r["notes"]:
        L += ["## Input notes", ""] + [f"- {n}" for n in r["notes"]] + [""]
    return "\n".join(L)


def summary_text(r: dict) -> str:
    m, q, s = r["metrics_ge_min_length"], r["review_queue"], r["separate_counts"]
    return "\n".join([
        f"Benchmark: {r['n_passes']} pass(es), {m['scanned_area_km2']:.1f} km2 scanned (>= {MIN_HULL_LENGTH_M:.0f} m)",
        f"  TP {m['tp']}  FN {m['fn']}  unmatched SAR {m['fp_proxy_unmatched']}",
        f"  Precision {_pct(m['precision'])} [{_ci(m['precision_ci95'])}]",
        f"  Recall    {_pct(m['recall'])} [{_ci(m['recall_ci95'])}]",
        f"  F1 {_num(m['f1'], 3)}   unmatched / 1000 km2 {_num(m['unmatched_per_1000_km2'])}",
        f"  kept apart: unknown-length matches {s['matched_unknown_length_ais']}, "
        f"< {MIN_HULL_LENGTH_M:.0f} m matches {s['matched_below_min_length_ais']}",
        f"  sample gate: {'MET' if m['meets_sample_gate'] else 'NOT MET'}",
        f"  Review Queue (3 of 4, 500 m): {q['n_triggered']} of {q['n_clusters']} circles, "
        f"{_num(q['triggered_per_pass'], 3)} / pass",
    ] + [f"  note: {n}" for n in r["notes"]])


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Phase 2B SAR vs AIS benchmark (offline).")
    ap.add_argument("inputs", nargs="*", default=[str(DEFAULT_IN_DIR)],
                    help="dirs / globs / files with matched_*.parquet and ais_truth_*.parquet")
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    ap.add_argument("--crop-area-km2", type=float, default=None,
                    help="force area per pass (default: from matched metadata, else 25.0)")
    return ap


def main(argv: list[str] | None = None) -> int:
    a = build_parser().parse_args(argv)
    try:
        r = run(a.inputs, a.out_dir, a.crop_area_km2)
    except (BenchmarkInputError, FileNotFoundError, ValueError) as e:
        print(f"[error] {e}", file=sys.stderr)
        return 1
    print(summary_text(r))
    for p in r["paths"]:
        print(f"[ok] {p}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
