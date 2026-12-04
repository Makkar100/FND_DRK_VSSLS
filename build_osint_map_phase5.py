#!/usr/bin/env python3
"""
build_osint_map_phase5.py - Phase 5 Stage 1: interactive maritime OSINT map (Folium).

Reads (strictly read-only, every input optional; a missing file skips its layer):
  outputs/ais_phase3/h3_baselines_phase3.parquet   H3 r7 hourly traffic (ais_analytics_phase3.py)
  outputs/ais_phase3/gaps_phase3.parquet           COVERED_AIS_GAP / RECEIVER_OUTAGE / INSUFFICIENT_DATA
  outputs/ais_phase3/loitering_phase3.parquet      OPEN_WATER_LOITERING
  outputs/ais_phase3/proximity_phase3.parquet      OPEN_WATER_PROXIMITY (STS proximity)
  outputs/ais_phase3/events_phase3.geojson         fallback when an event parquet is missing
  outputs/ais_phase3/summary_phase3.json           generation time only
  masks/anchorages.geojson                         OPL zones opl_east_main, opl_east_tg_penyusop
  masks/anchorages_phase3.geojson                  Phase 3-1 hybrid anchorages (OSM + AIS DBSCAN)
  outputs/review_queue/review_queue.sqlite         Phase 4-1 queue (opened with SQLite mode=ro)
  outputs/review_queue/optical/*.png (+.meta.json) Phase 4-2 Sentinel-2 500 px chips
  outputs/review_queue/evidence/<target_id>.json   caveats for each target

Writes ONLY inside --output-dir (default outputs/map_phase5):
  osint_map_phase5.html        the map
  chips/<name>.png             copies of the S2 chips (not written with --standalone)
  map_phase5_meta.json         layer counts, flags, input SHA-256

With --demo, nothing above is read (except the OPL polygons in masks/anchorages.geojson, read-only):
synthetic Phase 3/4 inputs are generated in a temporary folder and the map is written to
  outputs/map_phase5/demo_map.html (+ demo_map_meta.json), standalone, paths anonymized.

Basemaps: keyless Esri World_Light_Gray_Base (default) and World_Dark_Gray_Base. CARTO Positron /
DarkMatter are added only when CARTO_API_KEY is set (env or .env) and --anonymize-paths is not used.

Labels are the pipeline's observable telemetry labels, shown unchanged. No network calls
at build time; the HTML loads Leaflet/Folium JS and map tiles from their CDNs.

Usage:
  python3 build_osint_map_phase5.py
  python3 build_osint_map_phase5.py --standalone --anonymize-paths
  python3 build_osint_map_phase5.py --min-date 2026-11-01 --max-date 2026-11-30
  python3 build_osint_map_phase5.py --dry-run
  python3 build_osint_map_phase5.py --demo            # outputs/map_phase5/demo_map.html
  python3 build_osint_map_phase5.py --embed           # full-viewport iframe build, panels collapsed
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import html
import json
import math
import os
import re
import shutil
import socket
import sqlite3
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import folium
import xyzservices.providers as xyz
import h3
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from branca.element import Element, MacroElement
from jinja2 import Template

SCRIPT_DIR = Path(__file__).resolve().parent

HTML_NAME = "osint_map_phase5.html"
META_NAME = "map_phase5_meta.json"
CHIP_DIR_NAME = "chips"

AOI_SW, AOI_NE = (1.2, 104.0), (2.6, 105.5)
OPL_ZONE_IDS = ("opl_east_main", "opl_east_tg_penyusop")
MIN_UPTIME_FRAC = 0.95
DRAUGHT_BADGE_M = 1.0
CHIP_PX = 500
CARTO_KEY_ENV = "CARTO_API_KEY"
DEMO_HTML_NAME = "demo_map.html"
DEMO_META_NAME = "demo_map_meta.json"
ESRI_LIGHT = "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}"
ESRI_DARK = "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}"
ESRI_ATTR = "Tiles &copy; Esri &mdash; Esri, HERE, Garmin, &copy; OpenStreetMap contributors"

LABEL_GAP, LABEL_OUTAGE, LABEL_INSUFF = "COVERED_AIS_GAP", "RECEIVER_OUTAGE", "INSUFFICIENT_DATA"
LABEL_LOITER, LABEL_PROX = "OPEN_WATER_LOITERING", "OPEN_WATER_PROXIMITY"
PRIORS = ("LIKELY_STATIONARY_VESSEL", "LIKELY_UNLISTED_INFRA", "AMBIGUOUS")
OPTICAL = ("CLEAR", "CLOUD_BLOCKED", "NOT_FOUND")
DISPOSITIONS = ("PENDING", "VERIFIED_UNLISTED_INFRA", "STATIONARY_UNMATCHED_VESSEL", "DEFERRED_CLOUD_COVER")

# Exact on-disk columns (from ais_analytics_phase3.py / review_queue_phase4.py writers).
# Checked only when the table has rows: Phase 3 writes a column-less parquet for zero events.
REQUIRED = {
    "baselines": ("h3_r7", "hour_utc", "day_utc", "pings", "unique_mmsi", "collector_up_frac"),
    "gaps": ("mmsi", "gap_start_utc", "gap_end_utc", "gap_hours", "last_lat", "last_lon", "label",
             "label_reason", "collector_uptime_frac", "length_class", "caveats_json"),
    "loitering": ("mmsi", "start_utc", "end_utc", "duration_h", "lat", "lon", "label", "mean_sog_kn",
                  "length_class", "draught_delta_m", "draught_delta_flag", "caveats_json"),
    "proximity": ("mmsi_a", "mmsi_b", "start_utc", "end_utc", "duration_h", "lat", "lon", "label",
                  "min_dist_m", "pair_length_class", "a_draught_delta_m", "b_draught_delta_m",
                  "draught_delta_flag", "caveats_json"),
    "review_queue": ("target_id", "lat", "lon", "centroid_spread_m", "heading_var_deg", "first_seen_ts",
                     "last_seen_ts", "pass_count", "pass_hit_rate", "s1_sar_chip_paths_json",
                     "s2_optical_chip_path", "optical_status", "disposition", "reviewer_notes",
                     "classification_prior", "evidence_bundle_path"),
}
EVENT_TIME_COL = {"gaps": "gap_start_utc", "loitering": "start_utc", "proximity": "start_utc"}
GEOJSON_KIND = {"gap": "gaps", "loitering": "loitering", "proximity": "proximity"}

# Editorial palette: muted inks, no neon.
INK, PAPER, MUTED = "#1f2933", "#fbfaf7", "#6b7280"
INK_UI = "#1f2937"  # charcoal for native checkboxes / radios
C = {
    LABEL_GAP: "#a8432f", LABEL_OUTAGE: "#7d8590", LABEL_INSUFF: "#b8a47e",
    LABEL_LOITER: "#2f5f7f", LABEL_PROX: "#6a4c86",
    "LIKELY_STATIONARY_VESSEL": "#2c6e68", "LIKELY_UNLISTED_INFRA": "#7a5a38", "AMBIGUOUS": "#5f6b7a",
    "opl": "#a8432f", "anch": "#4d6f91", "badge": "#9a6200", "lowup": "#b7791f",
}
H3_RAMP = ("#eef2f4", "#c9d8e1", "#93b1c4", "#5c87a3", "#2f5a78")


class MapError(RuntimeError):
    pass


# --------------------------------------------------------------------------- #
# Paths + read-only guards
# --------------------------------------------------------------------------- #
class Inputs:
    def __init__(self, base: Path):
        self.base = Path(base).resolve()
        p3 = self.base / "outputs" / "ais_phase3"
        rq = self.base / "outputs" / "review_queue"
        m = self.base / "masks"
        self.baselines = p3 / "h3_baselines_phase3.parquet"
        self.gaps = p3 / "gaps_phase3.parquet"
        self.loitering = p3 / "loitering_phase3.parquet"
        self.proximity = p3 / "proximity_phase3.parquet"
        self.events_geojson = p3 / "events_phase3.geojson"
        self.summary = p3 / "summary_phase3.json"
        self.anchorages_v0 = m / "anchorages.geojson"
        self.anchorages_p3 = m / "anchorages_phase3.geojson"
        self.manual_mask = m / "manual_infra_mask.geojson"
        self.osm_mask = m / "osm_coast_ports.geojson"
        self.gfw_mask = m / "gfw_offshore_infra.geojson"
        self.review_db = rq / "review_queue.sqlite"
        self.optical_dir = rq / "optical"
        self.evidence_dir = rq / "evidence"
        self.protected_dirs = (self.base / "masks", p3, rq, self.base / "outputs" / "sar", self.base / "data")

    def files(self) -> dict[str, Path]:
        keys = ("baselines", "gaps", "loitering", "proximity", "events_geojson", "summary", "anchorages_v0",
                "anchorages_p3", "manual_mask", "osm_mask", "gfw_mask", "review_db")
        return {k: getattr(self, k) for k in keys}


def safe_output_dir(out_dir: Path, inp: Inputs) -> Path:
    out = Path(out_dir).resolve()
    bad_exact = (inp.base, inp.base / "outputs")
    if out in bad_exact:
        raise MapError(f"refusing to write into {out}: use outputs/map_phase5")
    for d in inp.protected_dirs:
        d = d.resolve()
        if out == d or d in out.parents or out in d.parents:
            raise MapError(f"refusing to write into or above a Phase 0-4 / mask folder: {out}")
    return out


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #
def esc(v) -> str:
    return html.escape("" if v is None else str(v), quote=True)


def fnum(v, nd=1, unit=""):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return "n/a"
    if not math.isfinite(x):
        return "n/a"
    return f"{x:.{nd}f}{unit}"


def isnum(v) -> bool:
    try:
        return v is not None and math.isfinite(float(v))
    except (TypeError, ValueError):
        return False


def to_utc(v) -> pd.Timestamp | None:
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return None
    try:
        t = pd.Timestamp(v)
    except (ValueError, TypeError):
        return None
    if pd.isna(t):
        return None
    return t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")


def iso(v) -> str:
    t = to_utc(v)
    return t.strftime("%Y-%m-%d %H:%M UTC") if t is not None else "n/a"


def parse_caveats(v) -> list[str]:
    if v is None:
        return []
    if isinstance(v, (list, tuple, np.ndarray)):
        return [str(x) for x in v]
    try:
        out = json.loads(v)
        return [str(x) for x in out] if isinstance(out, list) else [str(out)]
    except (TypeError, ValueError):
        return [str(v)]


def day_str(v) -> str | None:
    t = to_utc(v)
    return t.strftime("%Y-%m-%d") if t is not None else None


def span_props(start, end) -> dict:
    return {"t0": day_str(start), "t1": day_str(end if end is not None else start) or day_str(start)}


def in_window(start, end, lo: date | None, hi: date | None) -> bool:
    s, e = to_utc(start), to_utc(end if end is not None else start)
    if s is None:
        return lo is None and hi is None
    e = e or s
    if lo is not None and e.date() < lo:
        return False
    if hi is not None and s.date() > hi:
        return False
    return True


def show_path(p, anonymize: bool) -> str:
    if not p:
        return "n/a"
    return Path(str(p)).name if anonymize else str(p)


def caveat_list(items: list[str]) -> str:
    if not items:
        return ""
    lis = "".join(f"<li>{esc(c)}</li>" for c in items)
    return f'<div class="p5-cav"><div class="p5-k">Caveats</div><ul>{lis}</ul></div>'


def rows_table(rows: list[tuple[str, str]]) -> str:
    return "<table class='p5-t'>" + "".join(f"<tr><th>{esc(k)}</th><td>{v}</td></tr>" for k, v in rows) + "</table>"


# --------------------------------------------------------------------------- #
# Readers (all read-only)
# --------------------------------------------------------------------------- #
def read_parquet(path: Path, key: str, issues: list[str]) -> pd.DataFrame | None:
    if not path.is_file():
        return None
    df = pq.read_table(path).to_pandas()
    if len(df):
        missing = [c for c in REQUIRED[key] if c not in df.columns]
        if missing:
            issues.append(f"{path.name}: missing columns {missing}")
    return df


def read_events_geojson(path: Path) -> dict[str, pd.DataFrame]:
    if not path.is_file():
        return {}
    fc = json.loads(path.read_text(encoding="utf-8"))
    rows: dict[str, list[dict]] = {}
    for f in fc.get("features") or []:
        p = dict(f.get("properties") or {})
        kind = GEOJSON_KIND.get(p.get("event_kind"))
        coords = (f.get("geometry") or {}).get("coordinates") or [None, None]
        if not kind or coords[0] is None:
            continue
        lon, lat = coords[0], coords[1]
        if kind == "gaps":
            p.update(last_lon=lon, last_lat=lat)
        else:
            p.update(lon=lon, lat=lat)
        rows.setdefault(kind, []).append(p)
    return {k: pd.DataFrame(v) for k, v in rows.items()}


def filter_events(df: pd.DataFrame, key: str, lo, hi) -> pd.DataFrame:
    if df is None or not len(df) or (lo is None and hi is None):
        return df
    col = EVENT_TIME_COL[key]
    end_col = "gap_end_utc" if key == "gaps" else "end_utc"
    keep = [in_window(s, e, lo, hi) for s, e in
            zip(df[col], df[end_col] if end_col in df.columns else df[col])]
    return df[np.asarray(keep, bool)].reset_index(drop=True)


def read_baselines(path: Path, lo, hi, issues: list[str]) -> pd.DataFrame | None:
    """Per-cell median hourly pings / unique MMSI and mean collector uptime (DuckDB)."""
    if not path.is_file():
        return None
    cols = set(pq.read_schema(path).names)
    if pq.ParquetFile(path).metadata.num_rows == 0:
        return pd.DataFrame(columns=["h3_r7", "hours", "median_pings", "median_unique_mmsi", "mean_uptime"])
    missing = [c for c in REQUIRED["baselines"] if c not in cols]
    if missing:
        issues.append(f"{path.name}: missing columns {missing}")
        return None
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET TimeZone = 'UTC'")
        where, params = [], [str(path)]
        if lo is not None:
            where.append("CAST(day_utc AS DATE) >= CAST(? AS DATE)")
            params.append(lo.isoformat())
        if hi is not None:
            where.append("CAST(day_utc AS DATE) <= CAST(? AS DATE)")
            params.append(hi.isoformat())
        wsql = ("WHERE " + " AND ".join(where)) if where else ""
        return con.execute(f"""
            SELECT CAST(h3_r7 AS VARCHAR) AS h3_r7, count(*) AS hours,
                   median(pings) AS median_pings, median(unique_mmsi) AS median_unique_mmsi,
                   avg(collector_up_frac) AS mean_uptime
            FROM read_parquet(?) {wsql}
            GROUP BY 1 ORDER BY 1""", params).df()
    finally:
        con.close()


def _ro_connect(db: Path) -> sqlite3.Connection:
    uri = f"{db.resolve().as_uri()}?mode=ro"
    try:
        con = sqlite3.connect(uri, uri=True)
        con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
    except sqlite3.OperationalError:
        con = sqlite3.connect(f"{db.resolve().as_uri()}?immutable=1", uri=True)
    con.row_factory = sqlite3.Row
    return con


def read_review_queue(inp: Inputs, issues: list[str]) -> list[dict] | None:
    if not inp.review_db.is_file():
        return None
    con = _ro_connect(inp.review_db)
    try:
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "review_queue" not in tables:
            issues.append("review_queue.sqlite: table review_queue missing")
            return None
        cols = {r[1] for r in con.execute("PRAGMA table_info(review_queue)")}
        missing = [c for c in REQUIRED["review_queue"] if c not in cols]
        if missing:
            issues.append(f"review_queue.sqlite: review_queue missing columns {missing}")
            return None
        rows = [dict(r) for r in con.execute("SELECT * FROM review_queue ORDER BY first_seen_ts, target_id")]
        meta, sight, optical = {}, {}, {}
        if "target_meta" in tables:
            meta = {r["target_id"]: dict(r) for r in con.execute("SELECT * FROM target_meta")}
        if "target_sightings" in tables:
            for r in con.execute("SELECT * FROM target_sightings ORDER BY target_id, pass_ts_utc"):
                sight.setdefault(r["target_id"], []).append(dict(r))
        if "optical_checks" in tables:
            for r in con.execute("SELECT * FROM optical_checks ORDER BY id"):
                optical[r["target_id"]] = dict(r)  # latest run wins
    finally:
        con.close()
    for r in rows:
        r["_meta"] = meta.get(r["target_id"], {})
        r["_sightings"] = sight.get(r["target_id"], [])
        r["_optical"] = optical.get(r["target_id"], {})
    return rows


def read_geojson(path: Path) -> dict | None:
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def find_chip(inp: Inputs, row: dict) -> Path | None:
    p = row.get("s2_optical_chip_path")
    if not p:
        return None
    cand = [Path(p), inp.optical_dir / Path(p).name]
    if not Path(p).is_absolute():
        cand.insert(1, inp.base / p)
    for c in cand:
        if c.is_file():
            return c
    return None


def find_evidence(inp: Inputs, row: dict) -> dict:
    cand = []
    if row.get("evidence_bundle_path"):
        cand += [Path(row["evidence_bundle_path"]), inp.evidence_dir / Path(row["evidence_bundle_path"]).name]
    cand.append(inp.evidence_dir / f"{row['target_id']}.json")
    for c in cand:
        try:
            if c.is_file():
                return json.loads(c.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
    return {}


# --------------------------------------------------------------------------- #
# Marker icons (inline SVG divIcons: no default Leaflet pins)
# --------------------------------------------------------------------------- #
def svg_icon(shape: str, color: str, size: int = 14, hollow=False, dashed=False, badge: str | None = None) -> str:
    fill = PAPER if hollow else color
    dash = ' stroke-dasharray="2.5 2"' if dashed else ""
    s, h = size, size / 2
    if shape == "square":
        g = f'<rect x="2" y="2" width="{s - 4}" height="{s - 4}" fill="{fill}" stroke="{color}" stroke-width="2"{dash}/>'
    elif shape == "diamond":
        g = f'<polygon points="{h},1 {s - 1},{h} {h},{s - 1} 1,{h}" fill="{fill}" stroke="{color}" stroke-width="2"{dash}/>'
    elif shape == "ring":
        g = f'<circle cx="{h}" cy="{h}" r="{h - 2}" fill="{PAPER}" stroke="{color}" stroke-width="2.5"{dash}/>'
    else:
        g = (f'<circle cx="{h}" cy="{h}" r="{h - 2}" fill="{fill}" fill-opacity="{1 if hollow else 0.9}" '
             f'stroke="{PAPER if not hollow else color}" stroke-width="1.5"{dash}/>')
    out = f'<svg width="{s}" height="{s}" viewBox="0 0 {s} {s}">{g}</svg>'
    if badge:
        out += f'<span class="p5-badge">{esc(badge)}</span>'
    return out


def _json_for_script(obj) -> str:
    return json.dumps(obj, separators=(",", ":"), default=str, ensure_ascii=False).replace("</", "<\\/").replace("<!--", "<\\!--")


class PointLayer(MacroElement):
    """Adds divIcon markers (with popups and props) to an existing Folium FeatureGroup."""
    _template = Template("""
{% macro script(this, kwargs) %}
(function(){
  var fg = {{ this.fg }};
  var pts = {{ this.data }};
  window.P5_LAYERS = window.P5_LAYERS || {};
  var reg = window.P5_LAYERS[{{ this.key|tojson }}] = {fg: fg, markers: []};
  pts.forEach(function(p){
    var icon = L.divIcon({className: 'p5-icon', html: p.icon, iconSize: [p.size, p.size],
                          iconAnchor: [p.size / 2, p.size / 2], popupAnchor: [0, -p.size / 2]});
    var m = L.marker([p.lat, p.lon], {icon: icon, keyboard: false, riseOnHover: true});
    m.bindPopup(p.popup, {maxWidth: 560, minWidth: 280, className: 'p5-popup',
                          autoPanPaddingTopLeft: [20, 120], autoPanPaddingBottomRight: [20, 20]});
    if (p.tip) { m.bindTooltip(p.tip, {direction: 'top', className: 'p5-tip'}); }
    m.p5 = p.props || {};
    m.addTo(fg);
    reg.markers.push(m);
  });
})();
{% endmacro %}
""")

    def __init__(self, fg: folium.FeatureGroup, key: str, points: list[dict]):
        super().__init__()
        self._name = "PointLayer"
        self.fg = fg.get_name()
        self.key = key
        self.data = _json_for_script(points)


class Controls(MacroElement):
    """Page behaviour: default-off layers, control offset under the KPI strip, collapsible panels,
    live date-range + SAR attribute filters."""
    _template = Template("""
{% macro script(this, kwargs) %}
(function(){
  var map = {{ this.map }};
  // Default-OFF overlays: make sure they are off the map and unchecked in the layer control.
  [{{ this.off }}].forEach(function(g){ if (map.hasLayer(g)) { map.removeLayer(g); } });
  // Keep the top Leaflet controls (zoom, layer control) below the KPI strip.
  function offset(){
    var k = document.getElementById('p5-kpi');
    var top = (k && k.offsetParent !== null) ? Math.ceil(k.getBoundingClientRect().bottom) + 4 : 0;
    document.querySelectorAll('.leaflet-top').forEach(function(el){ el.style.top = top ? top + 'px' : ''; });
  }
  offset();
  window.addEventListener('resize', offset);
  // Panels step back while a popup is open (popups live in the map pane, under the panels).
  map.on('popupopen', function(){ document.body.classList.add('p5-pop-open'); });
  map.on('popupclose', function(){ document.body.classList.remove('p5-pop-open'); });
  // Collapsible panels.
  document.querySelectorAll('.p5-panel .p5-ph').forEach(function(h){
    h.addEventListener('click', function(){ h.parentElement.classList.toggle('p5-collapsed'); });
  });
  document.querySelectorAll('.p5-panel').forEach(function(el){
    L.DomEvent.disableClickPropagation(el); L.DomEvent.disableScrollPropagation(el);
  });
  // Filters.
  var lo = document.getElementById('p5-date-lo'), hi = document.getElementById('p5-date-hi');
  function inRange(p, a, b){
    if (!p.t0) { return true; }
    var t1 = p.t1 || p.t0;
    if (a && t1 < a) { return false; }
    if (b && p.t0 > b) { return false; }
    return true;
  }
  function apply(){
    var a = lo ? lo.value : '', b = hi ? hi.value : '', want = {};
    document.querySelectorAll('#p5-filter input[type=checkbox]').forEach(function(cb){
      want[cb.dataset.f] = want[cb.dataset.f] || {};
      want[cb.dataset.f][cb.value] = cb.checked;
    });
    var n = {ev: 0, evAll: 0, sar: 0, sarAll: 0};
    var regs = window.P5_LAYERS || {};
    Object.keys(regs).forEach(function(key){
      var reg = regs[key], isSar = key === 'sar';
      reg.markers.forEach(function(m){
        var p = m.p5, ok = inRange(p, a, b);
        if (isSar) {
          ['optical_status', 'prior', 'disposition'].forEach(function(f){
            if (want[f] && want[f][p[f]] === false) { ok = false; }
          });
        }
        if (ok) { if (!reg.fg.hasLayer(m)) { reg.fg.addLayer(m); } }
        else if (reg.fg.hasLayer(m)) { reg.fg.removeLayer(m); }
        if (isSar) { n.sarAll++; if (ok) { n.sar++; } } else { n.evAll++; if (ok) { n.ev++; } }
      });
    });
    var c = document.getElementById('p5-filter-count');
    if (c) { c.textContent = n.ev + ' / ' + n.evAll + ' AIS events · ' + n.sar + ' / ' + n.sarAll + ' SAR targets'; }
  }
  document.querySelectorAll('#p5-filter input').forEach(function(el){
    el.addEventListener('change', apply); el.addEventListener('input', apply);
  });
  var reset = document.getElementById('p5-date-reset');
  if (reset) {
    reset.addEventListener('click', function(e){
      e.preventDefault(); lo.value = lo.dataset.d; hi.value = hi.dataset.d; apply();
    });
  }
  window.P5_APPLY = apply;
  apply();
})();
{% endmacro %}
""")

    def __init__(self, m: folium.Map, off_groups: list[folium.FeatureGroup]):
        super().__init__()
        self._name = "Controls"
        self.map = m.get_name()
        self.off = ", ".join(g.get_name() for g in off_groups)


# --------------------------------------------------------------------------- #
# Layer builders -> (points or geojson, count)
# --------------------------------------------------------------------------- #
def gap_points(df: pd.DataFrame, label: str) -> list[dict]:
    if df is None or not len(df) or "label" not in df.columns:
        return []
    shape = {LABEL_GAP: "circle", LABEL_OUTAGE: "ring", LABEL_INSUFF: "ring"}[label]
    pts = []
    for r in df[df["label"] == label].to_dict("records"):
        if not (isnum(r.get("last_lat")) and isnum(r.get("last_lon"))):
            continue
        rows = [("Label", f"<b>{esc(r.get('label'))}</b>"),
                ("Reason", esc(r.get("label_reason"))),
                ("MMSI", esc(r.get("mmsi"))),
                ("Gap start", esc(iso(r.get("gap_start_utc")))),
                ("Gap end", esc(iso(r.get("gap_end_utc")))),
                ("Gap length", fnum(r.get("gap_hours"), 1, " h")),
                ("Collector uptime", fnum(100 * float(r["collector_uptime_frac"]), 1, " %")
                 if isnum(r.get("collector_uptime_frac")) else "n/a"),
                ("Neighbour traffic ratio", fnum(r.get("neighbour_traffic_ratio"), 2)),
                ("Length class", esc(r.get("length_class"))),
                ("In OPL zone", esc(r.get("in_opl_zone")))]
        popup = (f"<div class='p5-pop'><div class='p5-h'>AIS gap</div>{rows_table(rows)}"
                 f"{caveat_list(parse_caveats(r.get('caveats_json')))}</div>")
        pts.append({"lat": float(r["last_lat"]), "lon": float(r["last_lon"]), "size": 13,
                    "icon": svg_icon(shape, C[label], 13), "popup": popup,
                    "tip": f"{label} · {fnum(r.get('gap_hours'), 1, ' h')}",
                    "props": span_props(r.get("gap_start_utc"), r.get("gap_end_utc"))})
    return pts


def _badge(delta) -> str | None:
    if not isnum(delta) or abs(float(delta)) < DRAUGHT_BADGE_M - 1e-9:
        return None
    return f"Δ draught {float(delta):+.1f} m"


def loiter_points(df: pd.DataFrame) -> list[dict]:
    if df is None or not len(df):
        return []
    pts = []
    for r in df.to_dict("records"):
        if not (isnum(r.get("lat")) and isnum(r.get("lon"))):
            continue
        badge = _badge(r.get("draught_delta_m"))
        rows = [("Label", f"<b>{esc(r.get('label'))}</b>"), ("MMSI", esc(r.get("mmsi"))),
                ("Start", esc(iso(r.get("start_utc")))), ("End", esc(iso(r.get("end_utc")))),
                ("Duration", fnum(r.get("duration_h"), 1, " h")),
                ("Mean SOG", fnum(r.get("mean_sog_kn"), 2, " kn")),
                ("Extent", fnum(r.get("extent_m"), 0, " m")),
                ("Length class", esc(r.get("length_class"))),
                ("Draught before / after", f"{fnum(r.get('draught_before_m'), 1, ' m')} / "
                                           f"{fnum(r.get('draught_after_m'), 1, ' m')}"),
                ("Draught delta", (f"<span class='p5-pill'>{fnum(r.get('draught_delta_m'), 2, ' m')}</span>"
                                   if badge else fnum(r.get("draught_delta_m"), 2, " m"))),
                ("In OPL zone", esc(r.get("in_opl_zone")))]
        popup = (f"<div class='p5-pop'><div class='p5-h'>Open-water loitering</div>{rows_table(rows)}"
                 f"{caveat_list(parse_caveats(r.get('caveats_json')))}</div>")
        pts.append({"lat": float(r["lat"]), "lon": float(r["lon"]), "size": 13,
                    "icon": svg_icon("circle", C[LABEL_LOITER], 13, badge=badge), "popup": popup,
                    "tip": f"{LABEL_LOITER} · {fnum(r.get('duration_h'), 1, ' h')}",
                    "props": {"draught_badge": bool(badge), **span_props(r.get("start_utc"), r.get("end_utc"))}})
    return pts


def prox_points(df: pd.DataFrame) -> list[dict]:
    if df is None or not len(df):
        return []
    pts = []
    for r in df.to_dict("records"):
        if not (isnum(r.get("lat")) and isnum(r.get("lon"))):
            continue
        deltas = [d for d in (r.get("a_draught_delta_m"), r.get("b_draught_delta_m")) if isnum(d)]
        big = max(deltas, key=lambda d: abs(float(d))) if deltas else None
        badge = _badge(big)
        rows = [("Label", f"<b>{esc(r.get('label'))}</b>"),
                ("MMSI A / B", f"{esc(r.get('mmsi_a'))} / {esc(r.get('mmsi_b'))}"),
                ("Start", esc(iso(r.get("start_utc")))), ("End", esc(iso(r.get("end_utc")))),
                ("Duration", fnum(r.get("duration_h"), 1, " h")),
                ("Min / median distance", f"{fnum(r.get('min_dist_m'), 0, ' m')} / "
                                          f"{fnum(r.get('median_dist_m'), 0, ' m')}"),
                ("Pair length class", esc(r.get("pair_length_class"))),
                ("Draught delta A", fnum(r.get("a_draught_delta_m"), 2, " m")),
                ("Draught delta B", fnum(r.get("b_draught_delta_m"), 2, " m")),
                ("In OPL zone", esc(r.get("in_opl_zone")))]
        popup = (f"<div class='p5-pop'><div class='p5-h'>Open-water proximity (STS)</div>{rows_table(rows)}"
                 f"{caveat_list(parse_caveats(r.get('caveats_json')))}</div>")
        pts.append({"lat": float(r["lat"]), "lon": float(r["lon"]), "size": 14,
                    "icon": svg_icon("diamond", C[LABEL_PROX], 14, badge=badge), "popup": popup,
                    "tip": f"{LABEL_PROX} · {fnum(r.get('min_dist_m'), 0, ' m')}",
                    "props": {"draught_badge": bool(badge), **span_props(r.get("start_utc"), r.get("end_utc"))}})
    return pts


def chip_src(chip: Path, out_dir: Path, standalone: bool, dry_run: bool) -> str:
    if standalone:
        return "data:image/png;base64," + base64.b64encode(chip.read_bytes()).decode("ascii")
    if not dry_run:
        dst = out_dir / CHIP_DIR_NAME / chip.name
        dst.parent.mkdir(parents=True, exist_ok=True)
        if not dst.exists() or dst.stat().st_size != chip.stat().st_size:
            shutil.copyfile(chip, dst)
    return f"{CHIP_DIR_NAME}/{chip.name}"


def sar_points(rows: list[dict], inp: Inputs, out_dir: Path, standalone: bool, anonymize: bool,
               dry_run: bool, stats: dict) -> list[dict]:
    pts = []
    for r in rows:
        if not (isnum(r.get("lat")) and isnum(r.get("lon"))):
            continue
        prior = r.get("classification_prior") or "AMBIGUOUS"
        optical = r.get("optical_status") or "NOT_FOUND"
        disp = r.get("disposition") or "PENDING"
        meta, opt, sight = r["_meta"], r["_optical"], r["_sightings"]
        ev = find_evidence(inp, r)
        chip = find_chip(inp, r)
        chip_meta = {}
        if chip is not None:
            mp = chip.with_name(chip.name[:-4] + ".meta.json") if chip.name.endswith(".png") else None
            if mp is not None and mp.is_file():
                try:
                    chip_meta = json.loads(mp.read_text(encoding="utf-8"))
                except ValueError:
                    chip_meta = {}

        aspect = meta.get("mean_aspect_ratio")
        if not isnum(aspect):
            ratios = [s["est_length_m"] / s["est_width_m"] for s in sight
                      if isnum(s.get("est_length_m")) and isnum(s.get("est_width_m")) and s["est_width_m"] > 0]
            aspect = float(np.mean(ratios)) if ratios else ev.get("mean_aspect_ratio")
        cloud = opt.get("cloud_cover_pct", chip_meta.get("cloud_cover_pct"))
        scene_ts = opt.get("scene_ts_utc") or chip_meta.get("scene_ts_utc")
        first, last = to_utc(r.get("first_seen_ts")), to_utc(r.get("last_seen_ts"))
        span_h = (last - first).total_seconds() / 3600 if first is not None and last is not None else None
        st = to_utc(scene_ts)
        s2_off_d = (st - last).total_seconds() / 86400 if st is not None and last is not None else None
        offs = [(to_utc(s["pass_ts_utc"]) - first).total_seconds() / 3600 for s in sight
                if first is not None and to_utc(s.get("pass_ts_utc")) is not None]

        cav = parse_caveats(ev.get("caveats_json")) if ev.get("caveats_json") else []
        if not cav:
            cav = ["Observable label only: PERSISTENT_UNVERIFIED_TARGET. Not proof of a vessel with AIS off.",
                   "classification_prior is SAR-geometry guidance only. It is not a decision."]
            if optical != "CLEAR":
                cav.append(f"Optical check: {optical}.")
        if chip is None and r.get("s2_optical_chip_path"):
            cav.append("S2 chip listed in the review queue but not found on this machine.")
            stats["chips_missing"] += 1

        if chip is not None:
            stats["chips_found"] += 1
            src = chip_src(chip, out_dir, standalone, dry_run)
            img = (f"<div class='p5-chip'><img src='{esc(src)}' width='{CHIP_PX}' alt='Sentinel-2 chip'>"
                   f"<div class='p5-cap'>Sentinel-2 L2A true colour, 5 km, {esc(iso(scene_ts))}, "
                   f"scene cloud {fnum(cloud, 1, ' %')}</div></div>")
        else:
            img = f"<div class='p5-nochip'>No Sentinel-2 chip ({esc(optical)})</div>"

        rows_ = [("Target", f"<b>{esc(r['target_id'])}</b>"),
                 ("Label", "PERSISTENT_UNVERIFIED_TARGET"),
                 ("Prior", esc(prior)), ("Optical status", esc(optical)), ("Disposition", esc(disp)),
                 ("Confidence", esc(meta.get("confidence") or ev.get("confidence"))),
                 ("First / last seen", f"{esc(iso(first))}<br>{esc(iso(last))}"),
                 ("SAR span", fnum(span_h, 1, " h")),
                 ("Sighting offsets", esc(", ".join(f"+{o:.1f} h" for o in offs)) if offs else "n/a"),
                 ("S2 scene offset vs last SAR", fnum(s2_off_d, 1, " d")),
                 ("Passes / hit rate", f"{esc(r.get('pass_count'))} / {fnum(r.get('pass_hit_rate'), 2)}"),
                 ("Heading variance", fnum(r.get("heading_var_deg"), 1, "°")),
                 ("L/W ratio", fnum(aspect, 2)),
                 ("Centroid spread", fnum(r.get("centroid_spread_m"), 0, " m")),
                 ("Cloud", fnum(cloud, 1, " %")),
                 ("S2 chip", esc(show_path(chip or r.get("s2_optical_chip_path"), anonymize))),
                 ("Evidence", esc(show_path(r.get("evidence_bundle_path"), anonymize)))]
        if r.get("reviewer_notes"):
            rows_.append(("Reviewer notes", esc(r["reviewer_notes"])))
        popup = (f"<div class='p5-pop p5-sar'><div class='p5-h'>SAR dark target</div>{img}"
                 f"{rows_table(rows_)}{caveat_list(cav)}</div>")
        shape = {"LIKELY_STATIONARY_VESSEL": "circle", "LIKELY_UNLISTED_INFRA": "square"}.get(prior, "diamond")
        pts.append({"lat": float(r["lat"]), "lon": float(r["lon"]), "size": 16,
                    "icon": svg_icon(shape, C.get(prior, C["AMBIGUOUS"]), 16,
                                     hollow=optical == "CLOUD_BLOCKED", dashed=optical == "NOT_FOUND"),
                    "popup": popup, "tip": f"{r['target_id']} · {prior} · {optical}",
                    "props": {"optical_status": optical, "prior": prior, "disposition": disp,
                              **span_props(first, last)}})
    return pts


def h3_geojson(cells: pd.DataFrame) -> tuple[dict, list[float]]:
    feats, vals = [], []
    for r in cells.to_dict("records"):
        cell = r["h3_r7"]
        if not cell or not h3.is_valid_cell(cell):
            continue
        ring = [[round(lng, 6), round(lat, 6)] for lat, lng in h3.cell_to_boundary(cell)]
        ring.append(ring[0])
        up = r.get("mean_uptime")
        props = {"h3_r7": cell, "hours": int(r["hours"]),
                 "median_pings": float(r["median_pings"]) if isnum(r["median_pings"]) else None,
                 "median_unique_mmsi": float(r["median_unique_mmsi"]) if isnum(r["median_unique_mmsi"]) else None,
                 "uptime_pct": round(100 * float(up), 1) if isnum(up) else None,
                 "low_uptime": (not isnum(up)) or float(up) < MIN_UPTIME_FRAC}
        if props["median_unique_mmsi"] is not None:
            vals.append(props["median_unique_mmsi"])
        feats.append({"type": "Feature", "properties": props, "geometry": {"type": "Polygon", "coordinates": [ring]}})
    breaks = sorted(set(np.quantile(vals, [0.2, 0.4, 0.6, 0.8]).round(2).tolist())) if vals else []
    for f in feats:
        v = f["properties"]["median_unique_mmsi"] or 0.0
        f["properties"]["cls"] = int(sum(v > b for b in breaks))
        f["properties"]["uptime_txt"] = ("n/a" if f["properties"]["uptime_pct"] is None
                                         else f"{f['properties']['uptime_pct']} %")
    return {"type": "FeatureCollection", "features": feats}, breaks


# --------------------------------------------------------------------------- #
# Page furniture
# --------------------------------------------------------------------------- #
CSS = f"""
<style>
html, body {{ margin: 0; padding: 0; }}
.leaflet-container {{ font-family: 'Helvetica Neue', Helvetica, Arial, sans-serif; background: #e9eef1; }}
input[type=checkbox], input[type=radio] {{ accent-color: {INK_UI}; }}
.p5-icon {{ background: none; border: none; }}
.p5-icon svg {{ display: block; filter: drop-shadow(0 0 1px rgba(0,0,0,.35)); }}
.p5-badge {{ position: absolute; left: 100%; top: -4px; margin-left: 3px; white-space: nowrap;
  font: 600 10px/1.2 'Helvetica Neue', Arial, sans-serif; color: {C['badge']}; background: {PAPER};
  border: 1px solid {C['badge']}; border-radius: 8px; padding: 1px 5px; }}
.p5-pill {{ color: {C['badge']}; border: 1px solid {C['badge']}; border-radius: 8px; padding: 0 5px; font-weight: 600; }}
.p5-popup .leaflet-popup-content-wrapper {{ border-radius: 4px; background: {PAPER}; color: {INK}; }}
.p5-pop {{ font-size: 12px; line-height: 1.35; max-height: min(520px, 62vh); overflow-y: auto; }}
.p5-h {{ font: 600 11px/1.2 'Helvetica Neue', Arial, sans-serif; letter-spacing: .08em; text-transform: uppercase;
  color: {MUTED}; margin-bottom: 6px; }}
.p5-t {{ border-collapse: collapse; width: 100%; }}
.p5-t th {{ text-align: left; font-weight: 500; color: {MUTED}; padding: 2px 10px 2px 0; vertical-align: top; white-space: nowrap; }}
.p5-t td {{ padding: 2px 0; color: {INK}; }}
.p5-cav {{ margin-top: 8px; border-top: 1px solid #e4e1d8; padding-top: 6px; }}
.p5-cav ul {{ margin: 2px 0 0 16px; padding: 0; color: #4b5563; font-size: 11px; }}
.p5-k {{ font-size: 10px; letter-spacing: .08em; text-transform: uppercase; color: {MUTED}; }}
.p5-chip img {{ display: block; width: 100%; max-width: {CHIP_PX}px; height: auto; border: 1px solid #d6d3cb; }}
.p5-cap {{ font-size: 10px; color: {MUTED}; margin: 3px 0 8px; }}
.p5-nochip {{ font-size: 11px; color: {MUTED}; border: 1px dashed #cfcac0; padding: 8px; margin-bottom: 8px; text-align: center; }}
.p5-panel {{ position: absolute; z-index: 1000; background: rgba(251,250,247,.96); color: {INK};
  border: 1px solid #d9d5cc; border-radius: 4px; box-shadow: 0 1px 4px rgba(0,0,0,.12); font-size: 11px; }}
.p5-ph {{ cursor: pointer; user-select: none; font-size: 9.5px; letter-spacing: .08em; text-transform: uppercase;
  color: {INK}; font-weight: 600; display: flex; justify-content: space-between; gap: 10px; }}
.p5-ph::after {{ content: '–'; color: {MUTED}; }}
.p5-collapsed .p5-ph::after {{ content: '+'; }}
.p5-collapsed .p5-pb {{ display: none; }}
#p5-kpi {{ top: 10px; left: 10px; right: 10px; display: flex; flex-wrap: wrap; gap: 0; padding: 0; overflow: hidden; }}
#p5-kpi .k {{ padding: 6px 12px; border-right: 1px solid #e4e1d8; }}
#p5-kpi .k:last-child {{ border-right: none; }}
#p5-kpi .v {{ font: 600 15px/1.1 'Helvetica Neue', Arial, sans-serif; }}
#p5-kpi .l {{ font-size: 9.5px; letter-spacing: .06em; text-transform: uppercase; color: {MUTED}; }}
#p5-kpi .title {{ background: {INK}; color: {PAPER}; padding: 6px 12px; }}
#p5-kpi .title .l {{ color: #c9ccd1; }}
#p5-kpi .demo {{ background: {C['badge']}; }}
#p5-legend {{ bottom: 56px; left: 10px; padding: 8px 10px; max-width: 250px; max-height: calc(100% - 200px); overflow-y: auto; }}
#p5-legend .row {{ display: flex; align-items: center; gap: 6px; margin: 2px 0; }}
#p5-legend .sw {{ width: 14px; height: 14px; display: inline-flex; align-items: center; justify-content: center; flex: 0 0 14px; }}
#p5-legend .sw svg {{ flex: 0 0 auto; min-width: 12px; }}
#p5-legend .sec, #p5-filter .sec {{ margin-top: 6px; font-size: 9.5px; letter-spacing: .08em; text-transform: uppercase; color: {MUTED}; }}
#p5-legend .ramp {{ display: flex; }} #p5-legend .ramp span {{ width: 22px; height: 9px; }}
#p5-filter {{ bottom: 22px; right: 10px; padding: 8px 10px; max-width: 270px; max-height: calc(100% - 200px); overflow-y: auto; }}
#p5-filter label {{ display: block; cursor: pointer; }}
#p5-filter .dates {{ display: flex; gap: 4px; align-items: center; }}
#p5-filter input[type=date] {{ font: 11px 'Helvetica Neue', Arial, sans-serif; color: {INK}; border: 1px solid #cfcac0;
  border-radius: 3px; padding: 1px 3px; background: #fff; accent-color: {INK_UI}; width: 112px; }}
#p5-filter a {{ color: {INK}; }}
#p5-filter-count {{ margin-top: 6px; color: {MUTED}; }}
.leaflet-control-layers {{ border-radius: 4px !important; font-size: 11.5px; }}
body.p5-pop-open #p5-legend, body.p5-pop-open #p5-filter, body.p5-pop-open .leaflet-control-layers {{
  opacity: .15; pointer-events: none; }}
body.p5-embed, body.p5-embed .folium-map {{ width: 100vw !important; height: 100vh !important; overflow: hidden; background: transparent; }}
body.p5-embed .leaflet-control-attribution {{ font-size: 9px; }}
</style>
"""


def kpi_html(k: dict, window: str, title: str, embed: bool, demo: bool) -> str:
    items = [("COVERED_AIS_GAP", k["gaps_covered"]), ("RECEIVER_OUTAGE", k["gaps_outage"]),
             ("INSUFFICIENT_DATA", k["gaps_insufficient"]), ("Loitering", k["loitering"]),
             ("STS proximity", k["proximity"]), ("Draught Δ ≥ 1 m", k["draught_badges"]),
             ("SAR targets", k["sar_targets"]), ("Optical CLEAR", k["sar_clear"]),
             ("Pending review", k["sar_pending"]), ("H3 cells", k["h3_cells"]),
             ("Cells < 95 % uptime", k["h3_low_uptime"])]
    cells = "".join(f"<div class='k'><div class='v'>{esc(v)}</div><div class='l'>{esc(l)}</div></div>"
                    for l, v in items)
    head = ""
    if not embed or demo:
        cls = "k title demo" if demo else "k title"
        head = f"<div class='{cls}'><div class='v'>{esc(title)}</div><div class='l'>{esc(window)}</div></div>"
    return f"<div id='p5-kpi' class='p5-panel'>{head}{cells}</div>"


def legend_html(breaks: list[float], n_cells: int, cell_vals: list[float], collapsed: bool) -> str:
    def row(icon, text):
        return f"<div class='row'><span class='sw'>{icon}</span>{esc(text)}</div>"

    h3_part = ""
    if n_cells:
        if breaks:
            ramp = "".join(f"<span style='background:{c}'></span>" for c in H3_RAMP[:len(breaks) + 1])
            lbl = f"0 → {breaks[-1]:g}+ (quintiles)"
        else:
            ramp = f"<span style='background:{H3_RAMP[0]}'></span>"
            v = cell_vals[0] if cell_vals else None
            lbl = f"all {n_cells} cells ≈ {v:g}" if v is not None else f"{n_cells} cells, no traffic values"
        h3_part = (f"<div class='sec'>H3 r7 median unique MMSI / h</div><div class='ramp'>{ramp}</div>"
                   f"<div style='color:{MUTED}'>{esc(lbl)}</div>"
                   + row(f"<svg width='14' height='10'><rect x='1' y='1' width='12' height='8' fill='none' "
                         f"stroke='{C['lowup']}' stroke-width='1.5' stroke-dasharray='3 2'/></svg>",
                         "collector uptime < 95 %"))
    return (
        f"<div id='p5-legend' class='p5-panel{' p5-collapsed' if collapsed else ''}'>"
        "<div class='p5-ph'>Legend</div><div class='p5-pb'>"
        "<div class='sec'>AIS events (Phase 3)</div>"
        + row(svg_icon("circle", C[LABEL_GAP], 12), "COVERED_AIS_GAP")
        + row(svg_icon("ring", C[LABEL_OUTAGE], 12), "RECEIVER_OUTAGE (off)")
        + row(svg_icon("ring", C[LABEL_INSUFF], 12), "INSUFFICIENT_DATA (off)")
        + row(svg_icon("circle", C[LABEL_LOITER], 12), "OPEN_WATER_LOITERING")
        + row(svg_icon("diamond", C[LABEL_PROX], 12), "OPEN_WATER_PROXIMITY (STS)")
        + row("<span class='p5-pill' style='font-size:9px'>Δ</span>", "draught delta ≥ 1 m")
        + "<div class='sec'>SAR targets (Phase 4)</div>"
        + row(svg_icon("circle", C["LIKELY_STATIONARY_VESSEL"], 12), "prior: vessel")
        + row(svg_icon("square", C["LIKELY_UNLISTED_INFRA"], 12), "prior: infra")
        + row(svg_icon("diamond", C["AMBIGUOUS"], 12), "prior: ambiguous")
        + row(svg_icon("circle", INK, 12), "optical CLEAR (filled)")
        + row(svg_icon("circle", INK, 12, hollow=True), "CLOUD_BLOCKED (hollow)")
        + row(svg_icon("circle", INK, 12, dashed=True, hollow=True), "NOT_FOUND (dashed)")
        + "<div class='sec'>Reference</div>"
        + row(f"<svg width='14' height='10'><rect x='1' y='1' width='12' height='8' fill='{C['opl']}' fill-opacity='.12' "
              f"stroke='{C['opl']}' stroke-dasharray='3 2'/></svg>", "OPL zone (read-only)")
        + row(f"<svg width='14' height='10'><rect x='1' y='1' width='12' height='8' fill='{C['anch']}' fill-opacity='.1' "
              f"stroke='{C['anch']}'/></svg>", "Hybrid anchorage (read-only)")
        + h3_part + "</div></div>")


def filter_html(counts: dict, d_lo: str | None, d_hi: str | None, collapsed: bool) -> str:
    def group(field, title, values):
        boxes = "".join(f"<label><input type='checkbox' data-f='{field}' value='{esc(v)}' checked> "
                        f"{esc(v)} <span style='color:{MUTED}'>({counts[field].get(v, 0)})</span></label>"
                        for v in values)
        return f"<div class='sec'>{esc(title)}</div>{boxes}"

    lo, hi = esc(d_lo or ""), esc(d_hi or "")
    dates = (f"<div class='sec'>Date range (UTC)</div><div class='dates'>"
             f"<input type='date' id='p5-date-lo' value='{lo}' data-d='{lo}' min='{lo}' max='{hi}' aria-label='From'>"
             f"<span>→</span>"
             f"<input type='date' id='p5-date-hi' value='{hi}' data-d='{hi}' min='{lo}' max='{hi}' aria-label='To'>"
             f"</div><a href='#' id='p5-date-reset'>reset</a>")
    return (f"<div id='p5-filter' class='p5-panel{' p5-collapsed' if collapsed else ''}'>"
            "<div class='p5-ph'>Filters</div><div class='p5-pb'>" + dates
            + group("optical_status", "SAR optical status", OPTICAL)
            + group("prior", "SAR prior", PRIORS)
            + group("disposition", "SAR disposition", DISPOSITIONS)
            + "<div id='p5-filter-count'></div></div></div>")


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
def parse_day(s: str | None) -> date | None:
    if not s:
        return None
    try:
        return date.fromisoformat(s)
    except ValueError as e:
        raise MapError(f"bad date {s!r}: use YYYY-MM-DD") from e


def load_all(inp: Inputs, lo, hi) -> tuple[dict, list[str], dict]:
    issues: list[str] = []
    missing: dict[str, str] = {}
    data: dict = {}
    fallback = None
    for key in ("gaps", "loitering", "proximity"):
        path = getattr(inp, key)
        df = read_parquet(path, key, issues)
        if df is None:
            fallback = read_events_geojson(inp.events_geojson) if fallback is None else fallback
            df = fallback.get(key)
            if df is None:
                missing[key] = path.name
        data[key] = filter_events(df, key, lo, hi) if df is not None else None
    data["baselines"] = read_baselines(inp.baselines, lo, hi, issues)
    if data["baselines"] is None and inp.baselines.is_file() is False:
        missing["baselines"] = inp.baselines.name
    rq = read_review_queue(inp, issues)
    if rq is None and not inp.review_db.is_file():
        missing["review_queue"] = inp.review_db.name
    data["sar"] = [r for r in (rq or []) if in_window(r.get("first_seen_ts"), r.get("last_seen_ts"), lo, hi)]
    data["opl"] = read_geojson(inp.anchorages_v0)
    if data["opl"] is None:
        missing["opl_zones"] = inp.anchorages_v0.name
    data["anch"] = read_geojson(inp.anchorages_p3)
    if data["anch"] is None:
        missing["hybrid_anchorages"] = inp.anchorages_p3.name
    return data, issues, missing


def _count_label(df, label) -> int:
    if df is None or not len(df) or "label" not in df.columns:
        return 0
    return int((df["label"] == label).sum())


def _coords(obj):
    if isinstance(obj, (list, tuple)) and len(obj) >= 2 and all(isinstance(v, (int, float)) for v in obj[:2]):
        yield float(obj[0]), float(obj[1])
    elif isinstance(obj, (list, tuple)):
        for o in obj:
            yield from _coords(o)


def fit_extent(features: list[dict], points: list[dict], pad_deg: float = 0.02) -> list[list[float]]:
    """[[south, west], [north, east]] around the loaded zones, cells and points; AOI when empty."""
    lons, lats = [], []
    for f in features:
        for x, y in _coords((f.get("geometry") or {}).get("coordinates") or []):
            lons.append(x)
            lats.append(y)
    for p in points:
        lons.append(p["lon"])
        lats.append(p["lat"])
    if not lons:
        return [list(AOI_SW), list(AOI_NE)]
    s, n, w, e = min(lats), max(lats), min(lons), max(lons)
    return [[round(s - pad_deg, 5), round(w - pad_deg, 5)], [round(n + pad_deg, 5), round(e + pad_deg, 5)]]


def add_basemaps(m: folium.Map, anonymize: bool) -> list[str]:
    """Keyless Esri gray canvases; CARTO only with CARTO_API_KEY and never with --anonymize-paths
    (the key would sit in the tile URLs of a file meant to be shared)."""
    names = []
    for url, name, show in ((ESRI_LIGHT, "Esri Light Gray", True), (ESRI_DARK, "Esri Dark Gray", False)):
        folium.TileLayer(tiles=url, attr=ESRI_ATTR, name=name, show=show, max_native_zoom=16,
                         max_zoom=18).add_to(m)
        names.append(name)
    key = os.environ.get(CARTO_KEY_ENV, "").strip()
    if key and not anonymize:
        for prov, name in ((xyz.CartoDB.Positron, "CartoDB Positron"), (xyz.CartoDB.DarkMatter, "CartoDB DarkMatter")):
            folium.TileLayer(tiles=prov.build_url(fill_subdomain=False, scale_factor="{r}", apikey=key),
                             attr=prov.html_attribution, name=name, show=False,
                             subdomains=prov.get("subdomains", "abcd"), max_zoom=20).add_to(m)
            names.append(name)
    return names


def build(base: Path = SCRIPT_DIR, output_dir: Path | None = None, standalone: bool = False,
          anonymize: bool = False, min_date: str | None = None, max_date: str | None = None,
          dry_run: bool = False, embed: bool = False, html_name: str = HTML_NAME,
          meta_name: str = META_NAME, demo: bool = False) -> dict:
    inp = Inputs(base)
    out_dir = safe_output_dir(Path(output_dir) if output_dir else inp.base / "outputs" / "map_phase5", inp)
    lo, hi = parse_day(min_date), parse_day(max_date)
    if lo and hi and lo > hi:
        raise MapError("--min-date is after --max-date")
    data, issues, missing = load_all(inp, lo, hi)
    if issues:
        raise MapError("schema mismatch:\n  " + "\n  ".join(issues))

    stats = {"chips_found": 0, "chips_missing": 0}
    if not dry_run:
        out_dir.mkdir(parents=True, exist_ok=True)
    gaps = data["gaps"]
    layers = {
        "covered_gap": gap_points(gaps, LABEL_GAP),
        "receiver_outage": gap_points(gaps, LABEL_OUTAGE),
        "insufficient_data": gap_points(gaps, LABEL_INSUFF),
        "loitering": loiter_points(data["loitering"]),
        "proximity": prox_points(data["proximity"]),
        "sar": sar_points(data["sar"], inp, out_dir, standalone, anonymize, dry_run, stats),
    }
    h3fc, breaks = h3_geojson(data["baselines"]) if data["baselines"] is not None else ({"features": []}, [])
    opl_feats = [f for f in (data["opl"] or {}).get("features", [])
                 if (f.get("properties") or {}).get("zone_id") in OPL_ZONE_IDS]
    anch_feats = [f for f in (data["anch"] or {}).get("features", [])
                  if not (f.get("properties") or {}).get("is_opl_zone")
                  and (f.get("properties") or {}).get("zone_id") not in OPL_ZONE_IDS]

    sar_props = [p["props"] for p in layers["sar"]]
    counts = {
        "opl_zones": len(opl_feats), "hybrid_anchorages": len(anch_feats),
        "h3_cells": len(h3fc["features"]),
        "h3_low_uptime": sum(f["properties"]["low_uptime"] for f in h3fc["features"]),
        **{k: len(v) for k, v in layers.items()},
        "draught_badges": sum(p.get("props", {}).get("draught_badge", False)
                              for k in ("loitering", "proximity") for p in layers[k]),
        **stats,
    }
    kpi = {"gaps_covered": _count_label(gaps, LABEL_GAP), "gaps_outage": _count_label(gaps, LABEL_OUTAGE),
           "gaps_insufficient": _count_label(gaps, LABEL_INSUFF), "loitering": counts["loitering"],
           "proximity": counts["proximity"], "draught_badges": counts["draught_badges"],
           "sar_targets": counts["sar"], "sar_clear": sum(p["optical_status"] == "CLEAR" for p in sar_props),
           "sar_pending": sum(p["disposition"] == "PENDING" for p in sar_props),
           "h3_cells": counts["h3_cells"], "h3_low_uptime": counts["h3_low_uptime"]}
    filt = {f: {} for f in ("optical_status", "prior", "disposition")}
    for p in sar_props:
        for f in filt:
            filt[f][p[f]] = filt[f].get(p[f], 0) + 1
    all_points = [p for v in layers.values() for p in v]
    days = sorted(d for p in all_points for d in (p.get("props", {}).get("t0"), p.get("props", {}).get("t1")) if d)
    d_lo = lo.isoformat() if lo else (days[0] if days else None)
    d_hi = hi.isoformat() if hi else (days[-1] if days else None)
    bounds = fit_extent(opl_feats + anch_feats + h3fc["features"], all_points)
    result = {"counts": counts, "kpi": kpi, "missing_layers": missing, "output_dir": out_dir,
              "html": out_dir / html_name, "meta": out_dir / meta_name, "dry_run": dry_run,
              "bounds": bounds, "date_extent": [d_lo, d_hi]}
    if dry_run:
        return result

    # ---- Folium map ----
    m = folium.Map(location=[(bounds[0][0] + bounds[1][0]) / 2, (bounds[0][1] + bounds[1][1]) / 2],
                   zoom_start=10, tiles=None, control_scale=True, zoom_control=True)
    basemaps = add_basemaps(m, anonymize)

    def fg(name, show=True):
        return folium.FeatureGroup(name=name, show=show).add_to(m)

    if h3fc["features"]:
        g = fg(f"H3 r7 baseline ({counts['h3_cells']} cells)")
        ramp = list(H3_RAMP)
        folium.GeoJson(
            h3fc, name="h3",
            style_function=lambda f: {
                "fillColor": ramp[min(f["properties"]["cls"], len(ramp) - 1)], "fillOpacity": 0.55,
                "color": C["lowup"] if f["properties"]["low_uptime"] else "#ffffff",
                "weight": 1.6 if f["properties"]["low_uptime"] else 0.4,
                "dashArray": "4 3" if f["properties"]["low_uptime"] else None},
            highlight_function=lambda f: {"weight": 2, "color": INK},
            tooltip=folium.GeoJsonTooltip(
                fields=["h3_r7", "median_unique_mmsi", "median_pings", "uptime_txt", "hours"],
                aliases=["H3 r7", "Median unique MMSI / h", "Median pings / h", "Collector uptime", "Hours"]),
        ).add_to(g)
    if opl_feats or anch_feats:
        g = fg("OPL zones + hybrid anchorages (read-only reference)")
        if anch_feats:
            folium.GeoJson(
                {"type": "FeatureCollection", "features": anch_feats}, name="anchorages",
                style_function=lambda f: {"color": C["anch"], "weight": 1, "fillColor": C["anch"], "fillOpacity": 0.08},
                tooltip=folium.GeoJsonTooltip(
                    fields=[k for k in ("zone_id", "source", "zone_type") if k in
                            (anch_feats[0].get("properties") or {})] or ["zone_id"],
                    labels=True)).add_to(g)
        if opl_feats:
            folium.GeoJson(
                {"type": "FeatureCollection", "features": opl_feats}, name="opl",
                style_function=lambda f: {"color": C["opl"], "weight": 1.6, "dashArray": "6 4",
                                          "fillColor": C["opl"], "fillOpacity": 0.07},
                tooltip=folium.GeoJsonTooltip(fields=["zone_id", "name"], aliases=["OPL zone", "Name"])).add_to(g)
    spec = [("covered_gap", f"{LABEL_GAP} ({counts['covered_gap']})", True),
            ("loitering", f"{LABEL_LOITER} ({counts['loitering']})", True),
            ("proximity", f"{LABEL_PROX} / STS ({counts['proximity']})", True),
            ("sar", f"SAR dark targets ({counts['sar']})", True),
            ("receiver_outage", f"{LABEL_OUTAGE} ({counts['receiver_outage']})", False),
            ("insufficient_data", f"{LABEL_INSUFF} ({counts['insufficient_data']})", False)]
    off_groups = []
    for key, name, show in spec:
        g = fg(name, show=show)
        m.add_child(PointLayer(g, key, layers[key]))
        if not show:
            off_groups.append(g)
    folium.LayerControl(collapsed=embed, position="topright").add_to(m)
    m.fit_bounds(bounds, padding=(24, 24))

    window = f"{d_lo or 'start'} → {d_hi or 'latest'}"
    title = "DEMO · synthetic data" if demo else "DRK VSSL · Phase 5"
    root = m.get_root()
    root.header.add_child(Element(CSS))
    if embed:
        root.header.add_child(Element("<script>document.addEventListener('DOMContentLoaded',function(){"
                                      "document.body.classList.add('p5-embed');});</script>"))
    root.html.add_child(Element(kpi_html(kpi, window, title, embed, demo)
                                + legend_html(breaks, counts["h3_cells"],
                                              [f["properties"]["median_unique_mmsi"] for f in h3fc["features"]
                                               if f["properties"]["median_unique_mmsi"] is not None], embed)
                                + filter_html(filt, d_lo, d_hi, embed)))
    m.add_child(Controls(m, off_groups))
    root.title = ("DRK VSSL · Phase 5 DEMO map" if demo else "DRK VSSL · Phase 5 OSINT map")

    page = root.render()
    if anonymize:
        page = scrub(page, inp.base, out_dir)

    meta = {
        "script": "build_osint_map_phase5.py", "phase": "5-1",
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "demo": demo,
        "flags": {"standalone": standalone, "anonymize_paths": anonymize, "embed": embed,
                  "min_date": min_date, "max_date": max_date},
        "basemaps": basemaps, "bounds": bounds, "date_extent": [d_lo, d_hi],
        "counts": counts, "kpi": kpi, "missing_layers": missing,
        "default_off_layers": [LABEL_OUTAGE, LABEL_INSUFF],
        "inputs": ({} if demo else
                   {k: {"file": (p.name if anonymize else str(p)), "sha256": sha256(p)}
                    for k, p in inp.files().items() if p.is_file()}),
        "outputs": {"html": html_name, "chips_dir": None if standalone else CHIP_DIR_NAME},
    }
    if not anonymize:
        meta["base_dir"] = str(inp.base)
        meta["host"] = socket.gethostname()
    meta_txt = json.dumps(meta, indent=1, default=str)
    if anonymize:
        meta_txt = scrub(meta_txt, inp.base, out_dir)

    _atomic_write(out_dir / html_name, page)
    _atomic_write(out_dir / meta_name, meta_txt + "\n")
    return result


def scrub(text: str, base: Path, out_dir: Path) -> str:
    """Remove local paths and machine strings."""
    for p in sorted({str(out_dir), str(base), str(Path.home())}, key=len, reverse=True):
        if p and len(p) > 1:
            text = text.replace(p + os.sep, "").replace(p, "<local>")
    text = re.sub(r"(?:/Users|/home|/private/var|/var/folders|/tmp)/[^\s\"'<>]+", "<local>", text)
    text = re.sub(r"[A-Za-z]:\\\\?Users\\\\?[^\s\"'<>]+", "<local>", text)
    host = socket.gethostname()
    for h in {host, host.split(".")[0]}:
        if h and len(h) >= 3:
            text = re.sub(re.escape(h), "<host>", text, flags=re.IGNORECASE)
    return text


def _atomic_write(path: Path, text: str) -> None:
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


# --------------------------------------------------------------------------- #
# --demo: synthetic inputs in a throwaway folder (never touches real Phase 0-4 files)
# --------------------------------------------------------------------------- #
def _png(arr: np.ndarray) -> bytes:
    import struct
    import zlib
    h, w, _ = arr.shape

    def chunk(t, d):
        return struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)
    raw = b"".join(b"\x00" + arr[y].astype(np.uint8).tobytes() for y in range(h))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw, 6)) + chunk(b"IEND", b""))


def placeholder_chip(kind: str, seed: int) -> bytes:
    """500 px placeholder 'S2 chip': sea texture with a bright hull (vessel) or block (infra)."""
    rng = np.random.default_rng(seed)
    y, x = np.mgrid[0:CHIP_PX, 0:CHIP_PX].astype(float)
    sea = 38 + 10 * np.sin(x / 37 + seed) * np.cos(y / 53) + rng.normal(0, 3, (CHIP_PX, CHIP_PX))
    img = np.stack([sea * 0.55, sea * 0.85, sea * 1.05], axis=-1)
    cx, cy = CHIP_PX / 2, CHIP_PX / 2
    if kind == "infra":
        mask = (abs(x - cx) < 9) & (abs(y - cy) < 9)
    else:
        a = np.deg2rad(rng.uniform(0, 180))
        u = (x - cx) * np.cos(a) + (y - cy) * np.sin(a)
        v = -(x - cx) * np.sin(a) + (y - cy) * np.cos(a)
        mask = (u / 14) ** 2 + (v / 3) ** 2 <= 1
    img[mask] = (215, 210, 200)
    return _png(np.clip(img, 0, 255))


def make_demo_inputs(dst: Path, real_base: Path) -> None:
    import pyarrow as pa
    rng = np.random.default_rng(7)
    m_dir = dst / "masks"
    p3 = dst / "outputs" / "ais_phase3"
    qdir = dst / "outputs" / "review_queue"
    for d in (m_dir, p3, qdir / "optical", qdir / "evidence"):
        d.mkdir(parents=True, exist_ok=True)

    # OPL zones: copy the real v0 polygons when present (read-only), else synthetic boxes.
    opl = read_geojson(Inputs(real_base).anchorages_v0) or {}
    feats = [f for f in opl.get("features", []) if (f.get("properties") or {}).get("zone_id") in OPL_ZONE_IDS]
    if len(feats) < 2:
        def box_(lat, lon, d):
            return {"type": "Polygon", "coordinates": [[[lon - d, lat - d], [lon + d, lat - d], [lon + d, lat + d],
                                                        [lon - d, lat + d], [lon - d, lat - d]]]}
        feats = [{"type": "Feature", "geometry": box_(1.55, 104.62, 0.06),
                  "properties": {"zone_id": "opl_east_tg_penyusop", "name": "OPL inner (synthetic)"}},
                 {"type": "Feature", "geometry": box_(1.75, 104.95, 0.12),
                  "properties": {"zone_id": "opl_east_main", "name": "OPL main (synthetic)"}}]
    (m_dir / "anchorages.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": feats}))
    pts = [xy for f in feats for xy in _coords(f["geometry"]["coordinates"])]
    lon0, lat0 = float(np.mean([p[0] for p in pts])), float(np.mean([p[1] for p in pts]))
    w, s = min(p[0] for p in pts), min(p[1] for p in pts)
    e, n = max(p[0] for p in pts), max(p[1] for p in pts)

    def jitter(k):
        return (rng.uniform(s - 0.05, n + 0.05, k), rng.uniform(w - 0.05, e + 0.05, k))

    anch = [{"type": "Feature", "properties": {"zone_id": f"emp_{i:03d}", "source": "ais_dbscan (synthetic)",
                                               "zone_type": "anchorage", "is_opl_zone": False},
             "geometry": {"type": "Polygon", "coordinates": [[[lo - .02, la - .015], [lo + .02, la - .015],
                                                              [lo + .02, la + .015], [lo - .02, la + .015],
                                                              [lo - .02, la - .015]]]}}
            for i, (la, lo) in enumerate([(s - 0.08, w - 0.06), (n + 0.05, w + 0.02)])]
    (m_dir / "anchorages_phase3.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": anch}))

    t0 = pd.Timestamp("2026-11-10", tz="UTC")

    def write(df, name):
        import pyarrow.parquet as pq_
        pq_.write_table(pa.Table.from_pandas(df, preserve_index=False), p3 / name)

    # H3 baselines over a grid of r7 cells around the OPL zones, 10 days hourly.
    cells = sorted({h3.latlng_to_cell(la, lo, 7)
                    for la in np.arange(s - 0.08, n + 0.08, 0.02) for lo in np.arange(w - 0.08, e + 0.08, 0.02)})
    hours = pd.date_range(t0, periods=24 * 10, freq="h")
    low = set(cells[:: max(1, len(cells) // 6)])
    rows = []
    for c in cells:
        la, lo = h3.cell_to_latlng(c)
        lam = 6 * np.exp(-(((la - lat0) / 0.15) ** 2 + ((lo - lon0) / 0.25) ** 2)) + 0.3
        cnt = rng.poisson(lam, len(hours))
        up = 0.9 if c in low else 1.0
        rows.append(pd.DataFrame({"h3_r7": c, "hour_utc": hours, "day_utc": hours.date, "pings": cnt * 12,
                                  "unique_mmsi": cnt, "collector_up_frac": up}))
    write(pd.concat(rows, ignore_index=True), "h3_baselines_phase3.parquet")

    cav_obs = ("Label describes observable AIS telemetry only. It is not, by itself, evidence of any vessel "
               "activity or intent.")
    cav_gap = ("AIS silence can come from terrestrial receiver range, equipment faults or reception conditions, "
               "even when collector uptime and neighbour traffic look normal.")
    cav_dr = ("AIS draught (ais_static.draught_m) is entered manually by the crew and is often stale or wrong; "
              "a draught change cannot alone prove cargo transfer.")
    labels = [LABEL_GAP] * 12 + [LABEL_OUTAGE] * 5 + [LABEL_INSUFF] * 4
    la, lo = jitter(len(labels))
    starts = [t0 + pd.Timedelta(hours=int(h)) for h in rng.integers(0, 24 * 9, len(labels))]
    gh = rng.uniform(12, 40, len(labels)).round(2)
    write(pd.DataFrame({
        "mmsi": 999000100 + np.arange(len(labels)), "gap_start_utc": starts, "last_lat": la, "last_lon": lo,
        "last_sog_kn": rng.uniform(0, 12, len(labels)).round(1),
        "h3_r7": [h3.latlng_to_cell(a, b, 7) for a, b in zip(la, lo)], "in_opl_zone": rng.random(len(labels)) > .4,
        "gap_end_utc": [st + pd.Timedelta(hours=float(g)) for st, g in zip(starts, gh)], "gap_hours": gh,
        "collector_uptime_frac": [0.99 if lb != LABEL_INSUFF else 0.81 for lb in labels],
        "neighbour_traffic_ratio": [0.9 if lb == LABEL_GAP else (0.3 if lb == LABEL_OUTAGE else np.nan)
                                    for lb in labels],
        "label": labels,
        "label_reason": [{"COVERED_AIS_GAP": "uptime_and_neighbour_traffic_ok",
                          "RECEIVER_OUTAGE": "neighbour_traffic_below_50pct_baseline",
                          "INSUFFICIENT_DATA": "collector_uptime_below_95pct"}[lb] for lb in labels],
        "length_m": rng.uniform(120, 330, len(labels)).round(0), "length_class": "ge_min_length",
        "caveats_json": json.dumps([cav_obs, cav_gap])}), "gaps_phase3.parquet")

    k = 8
    la, lo = jitter(k)
    st = [t0 + pd.Timedelta(hours=int(h)) for h in rng.integers(0, 24 * 9, k)]
    dur = rng.uniform(6, 30, k).round(2)
    dd = np.array([3.2, -1.4, 0.0, 0.3, np.nan, 1.1, -0.2, 0.0])
    write(pd.DataFrame({
        "mmsi": 999000200 + np.arange(k), "start_utc": st,
        "end_utc": [a + pd.Timedelta(hours=float(d)) for a, d in zip(st, dur)], "n_pings": rng.integers(40, 300, k),
        "mean_sog_kn": rng.uniform(0.05, 0.9, k).round(2), "in_opl_zone": True, "duration_h": dur,
        "extent_m": rng.uniform(80, 900, k).round(0), "lon": lo, "lat": la, "label": LABEL_LOITER,
        "length_m": rng.uniform(150, 330, k).round(0), "length_class": "ge_min_length",
        "draught_before_m": 9.0, "draught_after_m": 9.0 + dd, "draught_delta_m": dd,
        "draught_delta_flag": np.abs(np.nan_to_num(dd)) >= 1.0, "caveats_json": json.dumps([cav_obs, cav_dr])}),
        "loitering_phase3.parquet")

    k = 5
    la, lo = jitter(k)
    st = [t0 + pd.Timedelta(hours=int(h)) for h in rng.integers(0, 24 * 9, k)]
    dur = rng.uniform(6, 20, k).round(2)
    ad, bd = np.array([0.1, -1.8, 0.0, 0.4, 0.0]), np.array([2.4, 0.2, 0.1, -0.3, 0.0])
    write(pd.DataFrame({
        "mmsi_a": 999000300 + np.arange(k), "mmsi_b": 999000400 + np.arange(k), "n_bins": rng.integers(36, 120, k),
        "min_dist_m": rng.uniform(30, 150, k).round(0), "median_dist_m": rng.uniform(80, 190, k).round(0),
        "in_opl_zone": True, "duration_h": dur, "start_utc": st,
        "end_utc": [a + pd.Timedelta(hours=float(d)) for a, d in zip(st, dur)], "lon": lo, "lat": la,
        "label": LABEL_PROX, "pair_length_class": "ge_min_length",
        "a_draught_delta_m": ad, "b_draught_delta_m": bd,
        "draught_delta_flag": (np.abs(ad) >= 1) | (np.abs(bd) >= 1),
        "caveats_json": json.dumps([cav_obs, cav_dr])}), "proximity_phase3.parquet")

    import review_queue_phase4 as rq_
    import fetch_s2_optical_phase4 as s2_
    con = sqlite3.connect(qdir / "review_queue.sqlite")
    con.executescript(rq_.SCHEMA_SQL)
    con.executescript(s2_.OPTICAL_SQL)
    specs = [("LIKELY_STATIONARY_VESSEL", "CLEAR", "PENDING"), ("LIKELY_STATIONARY_VESSEL", "CLEAR", "PENDING"),
             ("LIKELY_STATIONARY_VESSEL", "CLOUD_BLOCKED", "DEFERRED_CLOUD_COVER"),
             ("LIKELY_STATIONARY_VESSEL", "CLEAR", "STATIONARY_UNMATCHED_VESSEL"),
             ("LIKELY_UNLISTED_INFRA", "CLEAR", "VERIFIED_UNLISTED_INFRA"), ("LIKELY_UNLISTED_INFRA", "CLEAR", "PENDING"),
             ("LIKELY_UNLISTED_INFRA", "NOT_FOUND", "PENDING"), ("AMBIGUOUS", "CLOUD_BLOCKED", "PENDING"),
             ("AMBIGUOUS", "NOT_FOUND", "DEFERRED_CLOUD_COVER")]
    la, lo = jitter(len(specs))
    for i, (prior, opt, disp) in enumerate(specs):
        tid = f"DEMO{i + 1:02d}"
        first = t0 + pd.Timedelta(days=int(i % 3))
        passes = [first + pd.Timedelta(days=6 * j, minutes=int(rng.integers(-20, 20))) for j in range(4)]
        last = passes[-1]
        chip = None
        if opt == "CLEAR":
            scene = last - pd.Timedelta(days=float(rng.uniform(0.3, 4)))
            chip = qdir / "optical" / f"s2_l2a_{tid}_{scene:%Y%m%dT%H%M%SZ}_5km_rgb.png"
            chip.write_bytes(placeholder_chip("infra" if "INFRA" in prior else "vessel", i))
            cc = round(float(rng.uniform(1, 14)), 1)
            con.execute("INSERT INTO optical_checks (target_id, run_utc, ref_ts_utc, optical_status, scene_ts_utc, "
                        "cloud_cover_pct, chip_path) VALUES (?,?,?,?,?,?,?)",
                        (tid, f"{last:%Y-%m-%dT%H:%M:%SZ}", f"{last:%Y-%m-%dT%H:%M:%SZ}", opt,
                         f"{scene:%Y-%m-%dT%H:%M:%SZ}", cc, str(chip)))
        infra = "INFRA" in prior
        con.execute(
            "INSERT INTO review_queue (target_id, lat, lon, centroid_spread_m, heading_var_deg, first_seen_ts, "
            "last_seen_ts, pass_count, pass_hit_rate, s2_optical_chip_path, optical_status, disposition, "
            "reviewer_notes, classification_prior) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (tid, float(la[i]), float(lo[i]), 22.0 if infra else float(rng.uniform(80, 420)),
             2.1 if infra else float(rng.uniform(22, 70)), f"{first:%Y-%m-%dT%H:%M:%SZ}",
             f"{last:%Y-%m-%dT%H:%M:%SZ}", 4, 1.0, str(chip) if chip else None, opt, disp,
             "Synthetic demo target." if disp != "PENDING" else None, prior))
        con.execute("INSERT INTO target_meta (target_id, mean_aspect_ratio, confidence, window_passes) "
                    "VALUES (?,?,?,4)", (tid, 1.1 if infra else round(float(rng.uniform(3.2, 6.5)), 2),
                                         "Medium" if prior != "AMBIGUOUS" else "Low"))
        for p in passes:
            con.execute("INSERT INTO target_sightings (target_id, pass_ts_utc, est_length_m, est_width_m) "
                        "VALUES (?,?,?,?)", (tid, f"{p:%Y-%m-%dT%H:%M:%SZ}", 40.0 if infra else 220.0,
                                             38.0 if infra else 42.0))
        (qdir / "evidence" / f"{tid}.json").write_text(json.dumps({"caveats_json": [
            "DEMO: synthetic target generated by --demo; not a real detection.",
            "Observable label only: an SAR target seen in >= 3 of the last 4 covering passes with no AIS position "
            "within 400 m at pass time. Not proof of a vessel with AIS off.",
            "classification_prior is SAR-geometry guidance only. It is not a decision and never masks anything."]}))
    con.commit()
    con.close()


def build_demo(real_base: Path, output_dir: Path | None, embed: bool, min_date=None, max_date=None) -> dict:
    import tempfile
    inp = Inputs(real_base)
    out_dir = safe_output_dir(Path(output_dir) if output_dir else inp.base / "outputs" / "map_phase5", inp)
    with tempfile.TemporaryDirectory(prefix="p5demo_") as td:
        make_demo_inputs(Path(td), real_base)
        return build(Path(td), out_dir, standalone=True, anonymize=True, min_date=min_date, max_date=max_date,
                     embed=embed, html_name=DEMO_HTML_NAME, meta_name=DEMO_META_NAME, demo=True)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Phase 5 Stage 1: interactive maritime OSINT map (Folium).")
    ap.add_argument("--output-dir", type=Path, default=None, help="default outputs/map_phase5")
    ap.add_argument("--standalone", action="store_true", help="base64-embed S2 PNG chips into one HTML file")
    ap.add_argument("--anonymize-paths", action="store_true",
                    help="strip local paths and machine strings from the HTML and metadata")
    ap.add_argument("--min-date", help="YYYY-MM-DD (UTC, inclusive)")
    ap.add_argument("--max-date", help="YYYY-MM-DD (UTC, inclusive)")
    ap.add_argument("--dry-run", action="store_true", help="validate schemas and print layer counts only")
    ap.add_argument("--demo", action="store_true",
                    help=f"write {DEMO_HTML_NAME} from synthetic fixture data (real inputs are not read)")
    ap.add_argument("--embed", action="store_true",
                    help="no outer chrome: full-viewport map for an iframe, panels collapsed")
    ap.add_argument("--base-dir", type=Path, default=SCRIPT_DIR, help=argparse.SUPPRESS)
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        from dotenv import load_dotenv
        load_dotenv(args.base_dir / ".env", override=False)
    except ImportError:
        pass
    try:
        if args.demo:
            if args.dry_run:
                raise MapError("--demo and --dry-run cannot be combined")
            res = build_demo(args.base_dir, args.output_dir, args.embed, args.min_date, args.max_date)
        else:
            res = build(args.base_dir, args.output_dir, args.standalone, args.anonymize_paths,
                        args.min_date, args.max_date, args.dry_run, embed=args.embed)
    except MapError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 2
    c = res["counts"]
    print(("DEMO (synthetic data) " if args.demo else "") + "schemas: OK"
          + (" (dry run, nothing written)" if res["dry_run"] else ""))
    for k in ("opl_zones", "hybrid_anchorages", "h3_cells", "h3_low_uptime", "covered_gap", "loitering",
              "proximity", "draught_badges", "sar", "chips_found", "chips_missing", "receiver_outage",
              "insufficient_data"):
        print(f"  {k:<20} {c[k]}")
    if not args.demo:
        for k, name in res["missing_layers"].items():
            print(f"  missing: {k} ({name}) - layer skipped")
    if not res["dry_run"]:
        print(f"wrote {res['html']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
