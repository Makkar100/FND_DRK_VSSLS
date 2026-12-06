/* DRK VSSL operational map. Draws every layer from window.DRK_DATA (built by map/build_map.py)
   with plain Leaflet: HUD with filter-aware counts, collapsible filters, bottom dock, docked inspector
   drawer with Sentinel-2 chips. Dense point layers (vessels, gaps, events) are aggregated at wide zoom
   and reveal full symbols as you zoom in. Labels are shown exactly as the pipeline writes them
   (observable telemetry only). Each layer has its own colour family and shape:
     vessels  hull, amber (>=120 m) / steel       AIS gaps  ring, coral family
     loiter / prox  triangle, violet family       SAR  diamond, magenta      watch  dashed circle, magenta */
(function () {
  "use strict";

  // Real colours for Leaflet vectors / canvas (restyled on theme change); CSS vars for HTML/SVG icons.
  var PAL = {
    dark: { steel: "#8b97a4", amber: "#e8b04b", cyan: "#5fb3c8", coral: "#ff5c4d", salmon: "#ff9d8c", violet: "#a78bfa",
      lilac: "#cdbcff", magenta: "#f062c8", hi: "#eef2f6", ink: "#06080b", halo: "#06080b", grid: "#9fb3c8" },
    light: { steel: "#566372", amber: "#b5740c", cyan: "#1a7b93", coral: "#d6352a", salmon: "#c0604f", violet: "#6d48d8",
      lilac: "#8f72e6", magenta: "#b51f8e", hi: "#1b2430", ink: "#eef0f3", halo: "#ffffff", grid: "#334155" }
  };
  var P = PAL.dark;
  var V = {};
  ["steel", "amber", "cyan", "coral", "salmon", "violet", "lilac", "magenta", "ink", "halo"].forEach(function (k) { V[k] = "var(--" + k + ")"; });
  V.hi = "var(--text-hi)";

  // Label -> colour key, used for inspector chips and tooltips.
  var LABEL_C = {
    COVERED_AIS_GAP: "coral", open_water_candidate: "salmon", anchorage_drift: "steel",
    INSUFFICIENT_DATA: "steel", RECEIVER_OUTAGE: "steel",
    OPEN_WATER_PROXIMITY: "violet", OPEN_WATER_LOITERING: "lilac",
    UNMATCHED_SAR_TARGET: "magenta", MATCHED_AIS: "magenta", PERSISTENT_UNVERIFIED_TARGET: "magenta",
    STATIONARY_UNMATCHED_VESSEL: "amber", VERIFIED_UNLISTED_INFRA: "steel"
  };
  function labelColor(label) { return LABEL_C[label] || "steel"; }

  // Zoom thresholds: below CLUSTER_Z everything dense is clustered; up to each layer's detail zoom
  // sparse spots show as dots; at the detail zoom full symbols appear. A layer only switches to full
  // symbols when each item gets about `pxPer` screen px² (≈30 px apart for vessels); denser spots
  // (anchorages) stay clustered, and their isolated items still get symbols.
  var CLUSTER_Z = 10;
  // Curated place names own tile zooms <= PLACES_MAX_TZ. From the next tile zoom Esri's base tiles carry
  // their own labels, so the curated names step aside there and never collide with Esri text.
  var PLACES_MAX_TZ = 12;
  var REF_MIN_Z = 14;

  // ------------------------------------------------------------------ format
  function esc(s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function num(v, d) { return isNum(v) ? v.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }) : null; }
  function short(n) { return n >= 10000 ? Math.round(n / 1000) + "k" : n >= 1000 ? (n / 1000).toFixed(1) + "k" : String(n); }
  function pad(n, w) { n = String(n); while (n.length < w) n = "0" + n; return n; }
  function ts(v) {
    if (!v) return null;
    var d = new Date(v);
    if (isNaN(d)) return String(v);
    return d.getUTCFullYear() + "-" + pad(d.getUTCMonth() + 1, 2) + "-" + pad(d.getUTCDate(), 2) + " " +
      pad(d.getUTCHours(), 2) + ":" + pad(d.getUTCMinutes(), 2) + ":" + pad(d.getUTCSeconds(), 2) + "Z";
  }
  function day(v) {
    if (!v) return null;
    var d = new Date(v);
    return isNaN(d) ? null : d.toISOString().slice(0, 10);
  }
  function dm(v, isLat) {
    var h = isLat ? (v >= 0 ? "N" : "S") : (v >= 0 ? "E" : "W");
    var a = Math.abs(v), deg = Math.floor(a), min = (a - deg) * 60;
    return pad(deg, isLat ? 2 : 3) + "°" + (min < 10 ? "0" : "") + min.toFixed(3) + "'" + h;
  }
  function pos(lat, lon) {
    if (!isNum(lat) || !isNum(lon)) return null;
    return dm(lat, true) + " " + dm(lon, false);
  }
  function dec(lat, lon) {
    return (lat >= 0 ? " " : "") + lat.toFixed(4) + "  " + lon.toFixed(4);
  }
  function hullLabel(c) {
    return { ge_min_length: "≥120 M HULL", below_min_length: "<120 M HULL", unknown_length: "UNKNOWN_LENGTH" }[c] || c;
  }
  // length class key: ge (>=120 m), below (<120 m), unknown
  function lenClass(lengthM, hull) {
    if (isNum(lengthM) && lengthM > 0) return lengthM >= 120 ? "ge" : "below";
    if (hull === "ge_min_length" || hull === "large_hull") return "ge";
    if (hull === "below_min_length") return "below";
    return "unknown";
  }
  function tip(title, meta) {
    return '<div class="t1">' + title + "</div>" + (meta ? '<div class="t2">' + meta + "</div>" : "");
  }

  // unit inference from the pipeline's column suffixes
  function fmtValue(k, v) {
    if (v === null || v === undefined || v === "") return { t: null };
    if (typeof v === "boolean") return { t: v ? "YES" : "NO" };
    if (/(_utc|_ts)$/.test(k) || k === "pass_ts_utc") return { t: ts(v) };
    if (typeof v === "string") return { t: v };
    if (!isNum(v)) return { t: JSON.stringify(v) };
    if (/mmsi|_id$|^gap_id$|imo|ship_type|nav_status|count|passes|n_pings|pixel|hits|window|outages/.test(k)) return { t: String(Math.round(v)) };
    if (/_frac$|_rate$|uptime/.test(k)) return { t: num(v * 100, 1), u: "%" };
    if (/_pct$/.test(k)) return { t: num(v, 1), u: "%" };
    if (/_kn$/.test(k)) return { t: num(v, 1), u: "kn" };
    if (/_nm$/.test(k)) return { t: num(v, 2), u: "nm" };
    if (/_deg$|heading|bearing/.test(k)) return { t: num(v, 0), u: "°" };
    if (/_db$/.test(k)) return { t: num(v, 1), u: "dB" };
    if (/_sec$/.test(k)) return { t: num(v, 0), u: "s" };
    if (/_h$|_hours$/.test(k)) return { t: num(v, 1), u: "h" };
    if (/_minutes$|_min$/.test(k)) return { t: num(v, 1), u: "min" };
    if (/_m$/.test(k)) return { t: num(v, v >= 100 ? 0 : 1), u: "m" };
    if (/_km2$/.test(k)) return { t: num(v, 2), u: "km²" };
    if (/ratio/.test(k)) return { t: num(v, 3) };
    return { t: num(v, Math.abs(v) >= 100 ? 0 : 2) };
  }
  function kvRows(rows) {
    var h = '<dl class="drk-kv">';
    rows.forEach(function (r) {
      var f = r.raw ? { t: r.v } : fmtValue(r.k, r.v);
      h += "<dt title=\"" + esc(r.k) + "\">" + esc(r.label || r.k) + "</dt>";
      h += f.t === null || f.t === undefined ? '<dd class="na">—</dd>'
        : "<dd>" + esc(f.t) + (f.u ? '<span class="u">' + esc(f.u) + "</span>" : "") + "</dd>";
    });
    return h + "</dl>";
  }
  // priority keys first, then every other scalar field (data contract names shown as-is)
  function fieldRows(obj, first, skip) {
    var seen = {}, rows = [];
    (skip || []).forEach(function (k) { seen[k] = 1; });
    (first || []).forEach(function (k) { if (k in obj && !seen[k]) { rows.push({ k: k, v: obj[k] }); seen[k] = 1; } });
    Object.keys(obj).sort().forEach(function (k) {
      var v = obj[k];
      if (seen[k] || /_json$/.test(k) || /^chip_/.test(k) || (v !== null && typeof v === "object")) return;
      rows.push({ k: k, v: v });
    });
    return rows;
  }
  function caveats(list) {
    if (!list || !list.length) return "";
    return '<div class="drk-sec">Caveats</div><ul class="drk-caveats">' +
      list.map(function (c) { return "<li>" + esc(c) + "</li>"; }).join("") + "</ul>";
  }
  function posRows(lat, lon, label) {
    return [{ k: label || "position", v: pos(lat, lon), raw: true }, { k: "lat / lon", v: isNum(lat) ? dec(lat, lon) : null, raw: true }];
  }

  // ------------------------------------------------------------------ symbols (CSS-var colours, follow the theme)
  function hullSvg(color, w, h) {
    return '<svg width="' + w + '" height="' + h + '" viewBox="0 0 20 44">' +
      '<path d="M10 0.8 L16.6 12 L16.6 39.5 L13.6 43.2 L6.4 43.2 L3.4 39.5 L3.4 12 Z" style="fill:' + color +
      ';fill-opacity:.94;stroke:' + V.halo + ';stroke-width:1.4;stroke-linejoin:miter"/>' +
      '<path d="M10 6 L10 36" style="stroke:' + V.halo + ';stroke-opacity:.45;stroke-width:1.2"/>' +
      '<rect x="6.6" y="31" width="6.8" height="5.4" style="fill:' + V.halo + ';fill-opacity:.5"/></svg>';
  }
  function divIcon(html, size, glow, anchor) {
    return L.divIcon({
      className: "drk-icon", iconSize: [size, size], iconAnchor: anchor || [size / 2, size / 2],
      html: '<div style="--glow:' + (glow || V.hi) + '">' + html + "</div>"
    });
  }
  function vesselIcon(v) {
    var big = v.hull_class === "ge_min_length", unk = v.hull_class === "unknown_length";
    var color = big ? V.amber : V.steel;
    if (v.bearing === null || v.bearing === undefined) {
      var r = big ? 6 : unk ? 2.6 : 4;
      var s = r * 2 + 6;
      return divIcon('<svg width="' + s + '" height="' + s + '"><circle cx="' + s / 2 + '" cy="' + s / 2 + '" r="' + r +
        '" style="fill:' + (unk ? color : "none") + ";fill-opacity:" + (unk ? 0.7 : 0) + ";stroke:" + color +
        ';stroke-width:1.4"/></svg>', s, color);
    }
    var w = big ? 11 : unk ? 5 : 7, h = big ? 30 : unk ? 12 : 18, box = h + 4;
    return divIcon('<div style="transform:rotate(' + Math.round(v.bearing) + 'deg);opacity:' + (unk ? 0.7 : 1) + '">' +
      hullSvg(color, w, h) + "</div>", box, color);
  }
  // shape primitives, returned as SVG strings so markers, HUD, dock and key share them
  function svgDiamond(color, size, hollow, withRing) {
    var s = size + (withRing ? 10 : 4), c = s / 2, r = size / 2;
    var p = c + "," + (c - r) + " " + (c + r) + "," + c + " " + c + "," + (c + r) + " " + (c - r) + "," + c;
    return { s: s, html: '<svg width="' + s + '" height="' + s + '">' +
      (withRing ? '<circle cx="' + c + '" cy="' + c + '" r="' + (r + 4) + '" style="fill:none;stroke:' + color + ';stroke-width:1" stroke-dasharray="2 2"/>' : "") +
      '<polygon points="' + p + '" style="fill:' + (hollow ? V.ink : color) + ";fill-opacity:" + (hollow ? 0.6 : 0.92) +
      ";stroke:" + color + ';stroke-width:1.4"/></svg>' };
  }
  function svgRing(color, r, opts) {
    opts = opts || {};
    var s = r * 2 + 6, c = s / 2;
    return { s: s, html: '<svg width="' + s + '" height="' + s + '">' +
      '<circle cx="' + c + '" cy="' + c + '" r="' + r + '" style="fill:' + V.ink + ";fill-opacity:.55;stroke:" + color +
      ";stroke-width:" + (opts.w || 1.5) + '"' + (opts.dash ? ' stroke-dasharray="' + opts.dash + '"' : "") + "/>" +
      (opts.dot ? '<circle cx="' + c + '" cy="' + c + '" r="' + opts.dot + '" style="fill:' + color + '"/>' : "") + "</svg>" };
  }
  function svgTri(color, size, hollow, dash) {
    var s = size + 4, h = size * 0.9, top = (s - h) / 2 - 0.5;
    var p = (s / 2) + "," + top + " " + (s - 2) + "," + (top + h) + " 2," + (top + h);
    return { s: s, html: '<svg width="' + s + '" height="' + s + '"><polygon points="' + p + '" style="fill:' + (hollow ? V.ink : color) +
      ";fill-opacity:" + (hollow ? 0.55 : 0.92) + ";stroke:" + (hollow ? color : V.halo) + ";stroke-width:" + (hollow ? 1.5 : 1) +
      ';stroke-linejoin:round"' + (dash ? ' stroke-dasharray="' + dash + '"' : "") + "/></svg>" };
  }
  function svgSquare(color, size) {
    var s = size + 4;
    return { s: s, html: '<svg width="' + s + '" height="' + s + '"><rect x="2" y="2" width="' + size + '" height="' + size +
      '" style="fill:none;stroke:' + color + ';stroke-width:1.2;stroke-opacity:.8"/></svg>' };
  }
  function icon(sh) { return divIcon(sh.html, sh.s, "currentColor"); }
  function arrowHead(color, bearing) {
    return divIcon('<div style="transform:rotate(' + Math.round(bearing) + 'deg)"><svg width="12" height="12" viewBox="0 0 12 12">' +
      '<path d="M6 0.5 L11 11 L6 8.2 L1 11 Z" style="fill:' + color + ";stroke:" + V.halo + ';stroke-width:.8"/></svg></div>', 14, color);
  }
  function crosshair(color) {
    var s = 26, c = 13;
    return divIcon('<svg width="' + s + '" height="' + s + '" style="stroke:' + color + ';stroke-width:1.2">' +
      '<line x1="' + c + '" y1="1" x2="' + c + '" y2="9"/><line x1="' + c + '" y1="17" x2="' + c + '" y2="25"/>' +
      '<line x1="1" y1="' + c + '" x2="9" y2="' + c + '"/><line x1="17" y1="' + c + '" x2="25" y2="' + c + '"/>' +
      '<circle cx="' + c + '" cy="' + c + '" r="1.6" style="fill:' + color + ';stroke:none"/></svg>', s, color);
  }
  function bearingDeg(a, b) {
    var p1 = a[0] * Math.PI / 180, p2 = b[0] * Math.PI / 180, dl = (b[1] - a[1]) * Math.PI / 180;
    var y = Math.sin(dl) * Math.cos(p2), x = Math.cos(p1) * Math.sin(p2) - Math.sin(p1) * Math.cos(p2) * Math.cos(dl);
    return (Math.atan2(y, x) * 180 / Math.PI + 360) % 360;
  }
  // Small layer swatches for the HUD table, dock pills and key: the same shape as the map marker.
  function swatch(id) {
    switch (id) {
      case "big": return '<span class="sw-rot">' + hullSvg(V.amber, 5, 13) + "</span>";
      case "traffic": return '<span class="sw-rot">' + hullSvg(V.steel, 4.5, 11) + "</span>";
      case "gaps": return svgRing(V.coral, 4, { w: 1.6, dot: 1.4 }).html;
      case "loiter": return svgTri(V.violet, 10, false).html;
      case "sar": return svgDiamond(V.magenta, 9, false, false).html;
      case "scenes": return '<svg width="14" height="14"><rect x="1.5" y="1.5" width="11" height="11" style="fill:' + V.ink +
        ";stroke:" + V.magenta + ';stroke-width:1.1"/><rect x="4" y="5" width="2" height="2" style="fill:' + V.hi +
        '"/><rect x="8.5" y="8" width="1.6" height="1.6" style="fill:' + V.hi + '"/></svg>';
      case "watch": return '<svg width="14" height="14"><circle cx="7" cy="7" r="5.2" style="fill:none;stroke:' + V.magenta +
        ';stroke-width:1.3" stroke-dasharray="2.4 1.8"/><circle cx="7" cy="7" r="1.3" style="fill:' + V.magenta + '"/></svg>';
      case "cover": return '<svg width="14" height="14"><polygon points="7,1.5 12,4.3 12,9.7 7,12.5 2,9.7 2,4.3" style="fill:' + V.cyan +
        ";fill-opacity:.3;stroke:" + V.cyan + ';stroke-width:1"/></svg>';
      case "zones": return '<svg width="14" height="14"><rect x="1.5" y="2.5" width="11" height="9" style="fill:none;stroke:' + V.amber +
        ';stroke-width:1.1" stroke-dasharray="2 1.6"/><line x1="3" y1="10" x2="9" y2="4" style="stroke:' + V.amber + ';stroke-opacity:.6"/></svg>';
      case "places": return '<span class="sw-txt">Aa</span>';
      case "integrity": return '<svg width="14" height="14"><rect x="1.5" y="7" width="2.4" height="5" style="fill:' + V.cyan + '"/><rect x="5.8" y="4" width="2.4" height="8" style="fill:' + V.cyan +
        '"/><rect x="10.1" y="2" width="2.4" height="10" style="fill:' + V.cyan + '"/></svg>';
      case "filter": return '<svg width="14" height="14"><path d="M2 3 H12 L8.2 7.6 V11.5 L5.8 12.5 V7.6 Z" style="fill:none;stroke:' + V.hi + ';stroke-width:1.2;stroke-linejoin:round"/></svg>';
    }
    return "";
  }

  // ------------------------------------------------------------------ boot
  // ------------------------------------------------------------------ gap list CSV (pure, testable)
  // The public map's download keeps only coarse, non-identifying columns: no vessel IDs (not even the
  // hashed ones), no names, no end points, positions rounded to 0.1° (~11 km).
  var CSV_LOCAL = ["source", "label", "mmsi", "vessel_name", "length_m", "length_class", "start_utc", "end_utc",
    "duration_h", "lat", "lon", "end_lat", "end_lon", "start_zone", "label_reason"];
  var CSV_PUBLIC = ["source", "label", "length_class", "start_utc", "end_utc", "duration_h", "lat_approx", "lon_approx"];
  function gapRow(it, isPublic) {
    var r = it.rec || {}, p1 = it.src === "phase1";
    var h = p1 ? (isNum(r.effective_gap_minutes) ? r.effective_gap_minutes / 60 : isNum(r.gap_minutes) ? r.gap_minutes / 60 : null)
      : (isNum(r.gap_hours) ? r.gap_hours : null);
    var row = { source: p1 ? "phase1_dark_gap" : "phase3_gap_event", label: it.glab,
      length_class: { ge: "ge_120m", below: "lt_120m", unknown: "unknown" }[it.len] || "unknown",
      start_utc: r.gap_start_utc || r.start_utc || "", end_utc: r.gap_end_utc || r.end_utc || "",
      duration_h: h === null ? "" : h.toFixed(2) };
    if (isPublic) {
      row.lat_approx = isNum(it.lat) ? it.lat.toFixed(1) : "";
      row.lon_approx = isNum(it.lon) ? it.lon.toFixed(1) : "";
    } else {
      row.mmsi = r.mmsi; row.vessel_name = r.vessel_name; row.length_m = r.length_m;
      row.lat = it.lat; row.lon = it.lon; row.end_lat = r.end_lat; row.end_lon = r.end_lon;
      row.start_zone = r.start_zone; row.label_reason = r.label_reason || r.category_reason;
    }
    return row;
  }
  function csvCell(v) {
    if (v === null || v === undefined) return "";
    v = String(v);
    if (/^[=+\-@\t\r]/.test(v)) v = "'" + v;            // no formula injection when opened in a spreadsheet
    return /[",\n\r]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v;
  }
  // items: gap items ({src, rec, glab, len, lat, lon}). Returns { n, text }. Rows sorted by start time.
  function gapCsvText(items, isPublic) {
    var cols = isPublic ? CSV_PUBLIC : CSV_LOCAL;
    var rows = items.map(function (it) { return gapRow(it, isPublic); }).sort(function (a, b) {
      return String(a.start_utc).localeCompare(String(b.start_utc));
    });
    return { n: rows.length, text: [cols.join(",")].concat(rows.map(function (r) {
      return cols.map(function (c) { return csvCell(r[c]); }).join(",");
    })).join("\r\n") + "\r\n" };
  }
  window.DRK_gapCsvText = gapCsvText;

  function boot() {
    var D = window.DRK_DATA, map = window[window.DRK_MAP_NAME];
    if (!D || !map || !window.L) return setTimeout(boot, 25);

    var $ = function (id) { return document.getElementById(id); };
    var aoi = L.latLngBounds(D.aoi.sw, D.aoi.ne);
    var UI = D.ui || {};
    if (UI.embed) document.body.classList.add("drk-embed");
    // Pin zoom limits: otherwise Leaflet derives them from tile layers' min/max zoom and would snap
    // the map while base maps or label layers are swapped.
    map.setMinZoom(5);
    map.setMaxZoom(18);

    // panes, bottom to top
    [["grid", 330], ["scenes", 335], ["cover", 340], ["zones", 350], ["labels", 360], ["aoi", 370], ["watch", 420],
     ["tracks", 430], ["places", 450], ["events", 640], ["sar", 650], ["vessels", 660], ["dots", 665], ["clusters", 680]]
      .forEach(function (p) {
        var el = map.createPane("drk-" + p[0]);
        el.style.zIndex = p[1];
        if (p[0] === "grid" || p[0] === "labels" || p[0] === "aoi" || p[0] === "places") el.style.pointerEvents = "none";
      });
    function svgR(pane) { var r = L.svg({ pane: "drk-" + pane, padding: 0.4 }); map.addLayer(r); return r; }
    var R = { grid: svgR("grid"), cover: svgR("cover"), zones: svgR("zones"), aoi: svgR("aoi"), watch: svgR("watch"), tracks: svgR("tracks") };
    var CV = L.canvas({ pane: "drk-dots", padding: 0.3, tolerance: 3 });
    map.addLayer(CV);

    // Vector layers whose colours follow the theme: [layer, fn returning style from P].
    var themed = [];
    function th(layer, fn) { themed.push([layer, fn]); return layer; }

    // hatch patterns for anchorage polygons
    function hatchDefs() {
      return '<defs id="drk-hatch">' +
        '<pattern id="drk-hatch-opl" patternUnits="userSpaceOnUse" width="7" height="7" patternTransform="rotate(45)">' +
        '<line x1="0" y1="0" x2="0" y2="7" stroke="' + P.amber + '" stroke-width="1" stroke-opacity="0.32"/></pattern>' +
        '<pattern id="drk-hatch-anch" patternUnits="userSpaceOnUse" width="9" height="9" patternTransform="rotate(-45)">' +
        '<line x1="0" y1="0" x2="0" y2="9" stroke="' + P.steel + '" stroke-width="0.8" stroke-opacity="0.22"/></pattern></defs>';
    }
    R.zones._container.insertAdjacentHTML("afterbegin", hatchDefs());

    var on = {};

    // --------------------------------------------------------------- base maps + label policy
    // Esri basemaps: no API key, and they load from a local file:// page (CARTO refuses those).
    // Esri's gray base tiles print their own island/place names from tile zoom 11. While PLACES is on,
    // the base is drawn from label-free zoom-10 tiles up to PLACES_MAX_TZ (slightly soft when zoomed),
    // then native tiles take over and the curated names hide; Esri's reference label tiles only from
    // REF_MIN_Z. With PLACES off, native tiles and Esri reference labels show at every zoom.
    var esri = "https://server.arcgisonline.com/ArcGIS/rest/services/";
    var esriAttr = "Tiles &copy; Esri, HERE, Garmin &copy; OpenStreetMap contributors";
    function tiles(path, o) { return L.tileLayer(esri + path + "/MapServer/tile/{z}/{y}/{x}", o); }
    function grayBase(name, cls) {
      var path = "Canvas/" + name;
      return {
        full: tiles(path, { maxNativeZoom: 16, maxZoom: 19, attribution: esriAttr, className: cls }),
        lo: tiles(path, { maxNativeZoom: 10, maxZoom: PLACES_MAX_TZ, attribution: esriAttr, className: cls }),
        hi: tiles(path, { minZoom: PLACES_MAX_TZ + 1, maxNativeZoom: 16, maxZoom: 19, attribution: esriAttr, className: cls })
      };
    }
    function refPair(name) {
      var o = { maxNativeZoom: 16, maxZoom: 19, pane: "drk-labels", opacity: 0.75, className: "drk-tiles-labels" };
      return { all: tiles("Canvas/" + name, o), late: tiles("Canvas/" + name, L.extend({ minZoom: REF_MIN_Z }, o)) };
    }
    var imagery = tiles("World_Imagery", { maxZoom: 19, attribution: "Imagery &copy; Esri, Maxar, Earthstar Geographics", className: "drk-tiles-imagery" });
    var bases = [
      { id: "DARK", theme: "dark", base: grayBase("World_Dark_Gray_Base", "drk-tiles-dark"), ref: refPair("World_Dark_Gray_Reference") },
      { id: "LIGHT", theme: "light", base: grayBase("World_Light_Gray_Base", "drk-tiles-light"), ref: refPair("World_Light_Gray_Reference") },
      { id: "SAT", theme: "dark", base: { full: imagery, lo: imagery, hi: null }, ref: refPair("World_Dark_Gray_Reference") }
    ];
    var baseIx = 0, baseOn = [];
    function applyBase() {
      baseOn.forEach(function (l) { map.removeLayer(l); });
      var b = bases[baseIx];
      baseOn = (on.places ? [b.base.lo, b.base.hi, b.ref.late] : [b.base.full, b.ref.all]).filter(Boolean);
      baseOn.forEach(function (l) { l.addTo(map); });
    }
    function setBase(i) {
      baseIx = i;
      applyBase();
      setTheme(bases[baseIx].theme);
    }
    map.attributionControl.setPrefix(false);
    L.control.scale({ position: "bottomleft", imperial: false, maxWidth: 110 }).addTo(map);

    // --------------------------------------------------------------- graticule
    var grid = L.layerGroup().addTo(map);
    function drawGrid() {
      grid.clearLayers();
      var z = map.getZoom(), step = z <= 8 ? 0.5 : z <= 10 ? 0.1 : z <= 12 ? 0.05 : 0.01;
      var b = map.getBounds().pad(0.3);
      var s = Math.floor(b.getSouth() / step) * step, n = Math.ceil(b.getNorth() / step) * step;
      var w = Math.floor(b.getWest() / step) * step, e = Math.ceil(b.getEast() / step) * step;
      if ((n - s) / step > 400 || (e - w) / step > 400) return;
      function major(v) { return Math.abs(v * 2 - Math.round(v * 2)) < 1e-6; }
      for (var la = s; la <= n + 1e-9; la += step)
        L.polyline([[la, w], [la, e]], { renderer: R.grid, color: P.grid, weight: major(la) ? 0.8 : 0.5,
          opacity: major(la) ? 0.13 : 0.06, interactive: false }).addTo(grid);
      for (var lo = w; lo <= e + 1e-9; lo += step)
        L.polyline([[s, lo], [n, lo]], { renderer: R.grid, color: P.grid, weight: major(lo) ? 0.8 : 0.5,
          opacity: major(lo) ? 0.13 : 0.06, interactive: false }).addTo(grid);
    }

    // --------------------------------------------------------------- AOI box + reticle ticks
    var aoiG = L.layerGroup().addTo(map);
    th(L.rectangle(aoi, { renderer: R.aoi, color: P.amber, weight: 1, opacity: 0.55, dashArray: "6 7", fill: false, interactive: false }),
      function () { return { color: P.amber }; }).addTo(aoiG);
    var t = 0.08, S = D.aoi.sw[0], W = D.aoi.sw[1], N = D.aoi.ne[0], E = D.aoi.ne[1];
    [[[S + t, W], [S, W], [S, W + t]], [[N - t, W], [N, W], [N, W + t]], [[N - t, E], [N, E], [N, E - t]], [[S + t, E], [S, E], [S, E - t]]]
      .forEach(function (pts) {
        th(L.polyline(pts, { renderer: R.aoi, color: P.hi, weight: 1.8, opacity: 0.85, interactive: false }),
          function () { return { color: P.hi }; }).addTo(aoiG);
      });
    L.marker([N, W], { pane: "drk-aoi", interactive: false, keyboard: false,
      icon: L.divIcon({ className: "drk-icon", iconSize: [220, 14], iconAnchor: [-6, 18],
        html: '<span class="drk-aoi-tag">AOI // EASTERN OPL ' + N.toFixed(1) + "N " + W.toFixed(1) + "E</span>" }) }).addTo(aoiG);

    // --------------------------------------------------------------- drawer, selection, lightbox
    var drawer = $("drk-drawer"), selected = null;
    function selEl(layer) { return layer && (layer._icon || (layer.getElement && layer.getElement())); }
    function select(layer) {
      var el = selEl(selected);
      if (el) el.classList.remove("drk-sel");
      selected = layer;
      el = selEl(layer);
      if (el) el.classList.add("drk-sel");
    }
    function reselect() { var el = selEl(selected); if (el) el.classList.add("drk-sel"); }
    function openDrawer(kicker, chip, title, body) {
      $("drk-drawer-kicker").textContent = kicker;
      $("drk-drawer-chip").innerHTML = chip ? '<span class="drk-chip c-' + labelColor(chip) + '">' + esc(chip) + "</span>" : "";
      $("drk-drawer-title").textContent = title;
      $("drk-drawer-body").innerHTML = body;
      $("drk-drawer-body").scrollTop = 0;
      drawer.classList.add("is-open");
      drawer.setAttribute("aria-hidden", "false");
      document.body.classList.add("drk-drawer-open");
    }
    function closeDrawer() {
      drawer.classList.remove("is-open");
      drawer.setAttribute("aria-hidden", "true");
      document.body.classList.remove("drk-drawer-open");
      select(null);
    }
    var lb = $("drk-lightbox");
    function openLightbox(src, cap) {
      $("drk-lightbox-img").src = src;
      $("drk-lightbox-cap").textContent = cap || "";
      lb.hidden = false;
      $("drk-lightbox-close").focus();
    }
    function closeLightbox() { lb.hidden = true; $("drk-lightbox-img").removeAttribute("src"); }
    lb.addEventListener("click", function (e) { if (e.target === lb || e.target.id === "drk-lightbox-close") closeLightbox(); });
    $("drk-drawer-body").addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest(".drk-thumb");
      if (b) openLightbox(b.getAttribute("data-src"), b.getAttribute("data-cap"));
    });
    $("drk-drawer-close").addEventListener("click", closeDrawer);
    document.addEventListener("keydown", function (e) {
      if (e.key !== "Escape") return;
      if (!lb.hidden) closeLightbox(); else closeDrawer();
    });
    map.on("click", closeDrawer);
    var TIP = { className: "drk-tip", direction: "top", offset: [0, -8], opacity: 1 };
    function bind(layer, tipHtml, open, selectTarget) {
      if (tipHtml) layer.bindTooltip(tipHtml, TIP);
      layer.on("click", function (e) {
        L.DomEvent.stopPropagation(e);
        open();
        select(selectTarget || layer);
      });
      return layer;
    }
    function idOf(m) { return m === null || m === undefined ? "—" : String(m); }
    function vname(o) { return o.vessel_name || o.ais_vessel_name || null; }

    // Sentinel-2 chip block for the inspector: compact thumbnail, click for the full chip.
    function chipBlock(tg) {
      if (!tg) return "";
      var cap = "Sentinel-2 L2A true colour · 5 km · " + (ts(tg.chip_scene_ts_utc) || "scene time n/a") +
        (isNum(tg.chip_cloud_pct) ? " · scene cloud " + num(tg.chip_cloud_pct, 1) + " %" : "");
      if (tg.chip_src) {
        return '<figure class="drk-chipfig"><button type="button" class="drk-thumb" data-src="' + esc(tg.chip_src) + '" data-cap="' +
          esc(tg.target_id + " · " + cap) + '" title="Open full chip"><img src="' + esc(tg.chip_src) + '" alt="Sentinel-2 chip for ' +
          esc(tg.target_id) + '" loading="lazy"><span class="drk-thumb-zoom">⤢</span></button><figcaption>' + esc(cap) + "</figcaption></figure>";
      }
      var why = tg.chip_missing ? "listed in the review queue but not found on this machine"
        : D.public ? "not included in the public map" : (tg.optical_status || "NOT_FOUND");
      return '<div class="drk-nochip">No Sentinel-2 chip · ' + esc(why) + "</div>";
    }

    var groups = {};
    function group(key) { return (groups[key] = groups[key] || L.featureGroup()); }

    // --------------------------------------------------------------- H3 coverage
    var cov = D.coverage || [];
    if (cov.length) {
      var lp = cov.map(function (c) { return Math.log10(Math.max(c.pings || 1, 1)); });
      var lo = Math.min.apply(null, lp), hi = Math.max.apply(null, lp), span = hi - lo || 1;
      cov.forEach(function (c, i) {
        var k = (lp[i] - lo) / span;
        var poly = th(L.polygon(c.ring, { renderer: R.cover, color: P.cyan, weight: 0.5, opacity: 0.22 + 0.25 * k,
          fillColor: P.cyan, fillOpacity: 0.03 + 0.24 * k }), function () { return { color: P.cyan, fillColor: P.cyan }; });
        poly._drkCenter = poly.getBounds().getCenter();
        poly.on("mouseover", function () { poly.setStyle({ opacity: 0.9, weight: 1 }); });
        poly.on("mouseout", function () { poly.setStyle({ opacity: 0.22 + 0.25 * k, weight: 0.5 }); });
        bind(poly, tip("H3 " + esc(c.h3_r7), "<b>" + num(c.pings, 0) + "</b> pings · <b>" + (num(c.unique_mmsi, 0) || "—") + "</b> vessels"),
          function () {
            openDrawer("H3 r7 AIS coverage", null, c.h3_r7, kvRows([
              { k: "pings", v: c.pings }, { k: "unique_mmsi", v: c.unique_mmsi }, { k: "active_hours", v: c.active_hours, raw: true }
            ]) + '<div class="drk-empty">Coverage = AIS pings received in this cell over the Phase 1 window. Low or no coverage means AIS silence here says little.</div>');
          }).addTo(group("cover"));
      });
    }

    // --------------------------------------------------------------- zones
    var zf = (D.zones && D.zones.features) || [];
    function zoneStyle(f) {
      var r = f.properties.zone_role;
      if (r === "opl") return { color: P.amber, weight: 1.1, opacity: 0.8, dashArray: "4 4", fillColor: "url(#drk-hatch-opl)", fillOpacity: 1 };
      if (r === "infra") return { color: P.hi, weight: 1, opacity: 0.6, fillColor: P.hi, fillOpacity: 0.1 };
      return { color: P.steel, weight: 0.8, opacity: 0.55, fillColor: "url(#drk-hatch-anch)", fillOpacity: 1 };
    }
    var zonesLayer = null;
    if (zf.length) {
      zonesLayer = L.geoJSON(D.zones, {
        renderer: R.zones,
        style: zoneStyle,
        onEachFeature: function (f, layer) {
          var p = f.properties, role = p.zone_role;
          var kind = role === "opl" ? "EASTERN OPL WAITING ZONE" : role === "infra" ? "VERIFIED INFRASTRUCTURE" : "COASTAL ANCHORAGE";
          layer.on("mouseover", function () { layer.setStyle({ weight: 2, opacity: 1 }); });
          layer.on("mouseout", function () { if (selected !== layer) layer.setStyle({ weight: role === "opl" ? 1.1 : 0.8, opacity: role === "opl" ? 0.8 : 0.55 }); });
          bind(layer, tip(esc(p.name || p.zone_id || "zone"), kind), function () {
            var note = role === "opl"
              ? "is_opl_zone = true: loitering here is never suppressed as harbour parking."
              : role === "infra" ? "Human-verified infrastructure, used as a SAR exclusion mask."
              : "Coastal anchorage: used only to suppress AIS loitering / proximity alerts, never as a SAR mask.";
            openDrawer("Anchorage / OPL zone", null, p.name || p.zone_id || "zone",
              kvRows(fieldRows(p, ["zone_id", "zone_type", "source", "is_opl_zone", "suppress_open_water_alerts", "counts_as_drift", "approximate"], ["name", "zone_role"])) +
              '<div class="drk-empty">' + esc(note) + "</div>");
          }).addTo(group("zones"));
        }
      });
    }

    // Sentinel-1 quicklook for the inspector: the crop the detection came from, with the detection(s) marked.
    var sceneByStem = {};
    (D.scenes || []).forEach(function (sc) { if (sc.stem) sceneByStem[sc.stem] = sc; });
    function sceneCap(sc) {
      return "Sentinel-1 " + (sc.platform ? sc.platform.toUpperCase().replace("SENTINEL-", "S") + " " : "") + "GRD " + (sc.band || "VV") +
        " σ0 · " + (isNum(sc.crop_size_m) ? num(sc.crop_size_m / 1000, 0) + " km · " : "") + (ts(sc.acquisition_utc || sc.pass_ts_utc) || "") +
        (sc.orbit_direction ? " · " + sc.orbit_direction : "") + (sc.db_range ? " · " + sc.db_range[0] + " to " + sc.db_range[1] + " dB" : "");
    }
    function scenePins(sc, only) {
      var b = sc.bounds, h = "";
      (D.sar || []).forEach(function (s) {
        if (s.stem !== sc.stem || !isNum(s.lat) || !isNum(s.lon)) return;
        var x = (s.lon - b[0][1]) / (b[1][1] - b[0][1]) * 100, y = (b[1][0] - s.lat) / (b[1][0] - b[0][0]) * 100;
        if (x < 0 || x > 100 || y < 0 || y > 100) return;
        h += '<span class="drk-pin' + (only && s !== only ? " is-dim" : "") + '" style="left:' + x.toFixed(2) + "%;top:" + y.toFixed(2) + '%"></span>';
      });
      return h;
    }
    function sceneBlock(sc, only) {
      if (!sc) return "";
      if (!sc.src) {
        var why = D.public ? "not included in the public map" : "crop GeoTIFF not found under data/sar on this machine";
        return '<div class="drk-nochip">No Sentinel-1 image · ' + esc(why) + "</div>";
      }
      var cap = sceneCap(sc);
      return '<figure class="drk-chipfig"><button type="button" class="drk-thumb drk-thumb-sar" data-src="' + esc(sc.src) + '" data-cap="' +
        esc(cap) + '" title="Open full scene crop"><img src="' + esc(sc.src) + '" alt="Sentinel-1 crop" loading="lazy">' + scenePins(sc, only) +
        '<span class="drk-thumb-zoom">⤢</span></button><figcaption>' + esc(cap) + "</figcaption></figure>";
    }

    // --------------------------------------------------------------- Phase 2 SAR scenes (image overlays)
    // Crops of the same spot overlap: newest on top; inspecting a detection brings its own crop to the front.
    var sceneItems = [], sceneImg = {};
    (D.scenes || []).slice().sort(function (a, b) {
      return String(a.acquisition_utc || a.pass_ts_utc).localeCompare(String(b.acquisition_utc || b.pass_ts_utc));
    }).forEach(function (sc) {
      if (!sc.src || !sc.bounds) return;
      var open = function () {
        openDrawer("SAR scene · Sentinel-1 " + (sc.orbit_direction || ""), "S1 GRD", ts(sc.acquisition_utc || sc.pass_ts_utc) || "Scene",
          sceneBlock(sc) + kvRows([{ k: "detections", v: sc.n_det }, { k: "acquisition_utc", v: sc.acquisition_utc || sc.pass_ts_utc },
            { k: "orbit_direction", v: sc.orbit_direction }, { k: "platform", v: sc.platform }, { k: "band", v: sc.band },
            { k: "bounds", v: sc.bounds.map(function (c) { return c[0].toFixed(4) + ", " + c[1].toFixed(4); }).join(" → ") }]) +
          '<div class="drk-empty">Display render of the Phase 2 crop (VV σ0, contrast-stretched). Detections come from the CFAR step, not from this image.</div>');
      };
      var img = L.imageOverlay(sc.src, sc.bounds, { pane: "drk-scenes", opacity: 0.92, interactive: true, alt: "Sentinel-1 crop" });
      var frame = th(L.rectangle(sc.bounds, { renderer: R.aoi, interactive: false, fill: false, weight: 1, dashArray: "3 3",
        color: P.magenta, opacity: 0.8 }), function () { return { color: P.magenta }; });
      var tp = tip("Sentinel-1 " + esc(sc.orbit_direction || ""), esc(ts(sc.acquisition_utc || sc.pass_ts_utc) || "") + " · " + num(sc.n_det, 0) + " detections");
      bind(img, tp, open);
      sceneImg[sc.stem] = img;
      sceneItems.push({ layers: [img, frame], day: day(sc.acquisition_utc || sc.pass_ts_utc),
        lat: (sc.bounds[0][0] + sc.bounds[1][0]) / 2, lon: (sc.bounds[0][1] + sc.bounds[1][1]) / 2 });
    });

    // --------------------------------------------------------------- Phase 4 targets (looked up by SAR too)
    var targetById = {};
    (D.targets || []).forEach(function (tg) { targetById[tg.target_id] = tg; });

    // --------------------------------------------------------------- SAR detections (few: always full symbols)
    var sarItems = [];
    (D.sar || []).forEach(function (s) {
      if (!isNum(s.lat) || !isNum(s.lon)) return;
      var un = s.label === "UNMATCHED_SAR_TARGET", sts = !!s.possible_unmatched_sts_partner;
      var sh = un ? svgDiamond(V.magenta, 11, false, false) : svgDiamond(V.magenta, 8, true, sts);
      var len = isNum(s.est_length_m) ? num(s.est_length_m, 0) + " m" : "";
      var who = un ? esc(s.detection_id || "SAR target") : esc(vname(s) || "MMSI " + idOf(s.matched_mmsi));
      var tg = s.target_id ? targetById[s.target_id] : null;
      var m = L.marker([s.lat, s.lon], { pane: "drk-sar", icon: icon(sh), zIndexOffset: un ? 500 : 0 });
      if (sceneImg[s.stem]) m.on("click", function () { if (map.hasLayer(sceneImg[s.stem])) sceneImg[s.stem].bringToFront(); });
      bind(m, tip(who, esc(s.label) + (len ? " · <b>" + len + "</b>" : "") + (s.pass_ts_utc ? " · " + esc(ts(s.pass_ts_utc)) : "")), function () {
        openDrawer("SAR detection · Sentinel-1 " + (s.orbit_direction || ""), s.label,
          un ? (s.detection_id || "SAR target") : (vname(s) || "MMSI " + idOf(s.matched_mmsi)),
          (sceneByStem[s.stem] ? '<div class="drk-sec">Sentinel-1 crop · this detection</div>' + sceneBlock(sceneByStem[s.stem], s) : "") +
          (tg ? '<div class="drk-sec">Optical check · ' + esc(tg.target_id) + "</div>" + chipBlock(tg) : "") +
          kvRows([{ k: "pass_ts_utc", v: s.pass_ts_utc }].concat(posRows(s.lat, s.lon)).concat(
            fieldRows(s, ["detection_id", "target_id", "est_length_m", "est_width_m", "est_heading_deg", "cfar_ratio_db", "vh_peak_db",
              "matched_mmsi", "match_distance_m", "ais_time_offset_sec", "ais_position_method", "ais_length_m", "ais_beam_m",
              "possible_merged_pair", "possible_unmatched_sts_partner", "coverage_verified", "touches_edge"],
              ["lat", "lon", "label", "pass_ts_utc", "caveats", "orbit_direction"]))) + caveats(s.caveats));
      });
      sarItems.push({ layers: [m], day: day(s.pass_ts_utc), lat: s.lat, lon: s.lon });
    });

    // --------------------------------------------------------------- Phase 4 watch circles
    var watchItems = [];
    (D.targets || []).forEach(function (tg) {
      if (!isNum(tg.lat) || !isNum(tg.lon)) return;
      var disp = tg.disposition || "PENDING";
      var ck = disp === "VERIFIED_UNLISTED_INFRA" ? "steel" : disp === "STATIONARY_UNMATCHED_VESSEL" ? "amber" : "magenta";
      var cls = " " + ck;
      var hits = isNum(tg.hits_in_last_window) ? tg.hits_in_last_window : null, win = isNum(tg.window_passes) ? tg.window_passes : null;
      var badge = hits !== null && win !== null ? hits + "/" + win + " PASSES" : (isNum(tg.pass_count) ? tg.pass_count + " PASSES" : "");
      var tp = tip(esc(tg.target_id), esc(tg.label) + (badge ? " · <b>" + badge + "</b>" : "") + " · " + esc(disp) +
        (tg.chip_src ? " · S2 chip" : ""));
      var circle = th(L.circle([tg.lat, tg.lon], { renderer: R.watch, radius: (D.constants && D.constants.WATCH_CIRCLE_M) || 500,
        color: P[ck], weight: 1.3, opacity: 0.9, dashArray: "5 5", fillColor: P[ck], fillOpacity: 0.04 }),
        function () { return { color: P[ck], fillColor: P[ck] }; });
      var open = function () {
        openDrawer("Phase 4 review queue · 500 m watch circle", tg.label, tg.target_id,
          '<div class="drk-chiprow"><span class="drk-chip c-' + labelColor(disp) + '">DISPOSITION ' + esc(disp) + "</span>" +
          (badge ? '<span class="drk-chip c-steel">' + esc(badge) + "</span>" : "") + "</div>" + chipBlock(tg) +
          kvRows(posRows(tg.lat, tg.lon, "circle centre").concat(
            fieldRows(tg, ["classification_prior", "confidence", "optical_status", "pass_count", "pass_hit_rate", "covering_passes",
              "first_seen_ts", "last_seen_ts", "trigger_pass_ts", "centroid_spread_m", "centroid_std_m", "heading_var_deg",
              "mean_aspect_ratio", "coverage_verified", "reviewer_notes", "evidence_bundle_path"],
              ["lat", "lon", "label", "target_id", "disposition", "hits_in_last_window", "window_passes", "chip_missing", "s2_optical_chip_path"]))) +
          '<div class="drk-empty">Only a human sets the disposition (review_queue_phase4.py --dispose). This map is read-only.</div>');
      };
      var layers = [bind(circle, tp, open), bind(L.marker([tg.lat, tg.lon], { pane: "drk-sar", icon: crosshair(V[ck]) }), tp, open, circle)];
      if (badge) layers.push(L.marker([tg.lat, tg.lon], { pane: "drk-sar", interactive: false, keyboard: false,
        icon: L.divIcon({ className: "drk-icon", iconSize: [80, 14], iconAnchor: [-14, 22],
          html: '<span class="drk-badge' + cls + '">' + badge + "</span>" }) }));
      watchItems.push({ layers: layers, day: day(tg.last_seen_ts), lat: tg.lat, lon: tg.lon });
    });

    // =============================================================== dense point layers
    // Each item: { lat, lon, cat, day, len, glab, tip, open, mk (builds the full-detail layer once), sel }.

    // vessels -------------------------------------------------------------
    var vItems = [];
    (D.vessels || []).slice().sort(function (a, b) {
      var o = { unknown_length: 0, below_min_length: 1, ge_min_length: 2 };
      return o[a.hull_class] - o[b.hull_class];
    }).forEach(function (v) {
      if (!isNum(v.lat) || !isNum(v.lon)) return;
      var big = v.hull_class === "ge_min_length";
      var title = v.vessel_name || "MMSI " + idOf(v.mmsi);
      var it = { lat: v.lat, lon: v.lon, cat: big ? "big" : "traffic", day: day(v.ts_utc), len: lenClass(v.length_m, v.hull_class),
        rec: v, title: title };
      it.tip = tip(esc(title), "<b>" + (isNum(v.length_m) ? num(v.length_m, 0) + " m" : "unknown_length") + "</b> · " +
        (num(v.sog_kn, 1) || "—") + " kn" + (v.ship_type_label ? " · " + esc(v.ship_type_label) : "") + " · " + esc(ts(v.ts_utc) || ""));
      it.open = function () {
        openDrawer("Vessel · last AIS position", hullLabel(v.hull_class), title, kvRows([
          { k: "mmsi", v: v.mmsi }, { k: "imo", v: v.imo }, { k: "vessel_name", v: v.vessel_name },
          { k: "ship_type", v: v.ship_type_label, raw: true }, { k: "length_m", v: v.length_m }, { k: "beam_m", v: v.beam_m },
          { k: "bearing", label: "heading (" + (v.bearing_source || "n/a") + ")", v: v.bearing },
          { k: "cog_deg", v: v.cog_deg }, { k: "sog_kn", v: v.sog_kn }, { k: "nav_status", v: v.nav_status },
          { k: "ts_utc", label: "last ping", v: v.ts_utc }].concat(posRows(v.lat, v.lon))));
      };
      it.mk = function () {
        var m = L.marker([v.lat, v.lon], { pane: "drk-vessels", icon: vesselIcon(v), zIndexOffset: big ? 1000 : 0, keyboard: false });
        it.sel = m;
        return bind(m, it.tip, it.open);
      };
      vItems.push(it);
    });

    // AIS gaps: Phase 1 dark gaps + Phase 3 gap events (ring family, coral) ---
    var gItems = [];
    (D.gaps1 || []).forEach(function (g) {
      if (!isNum(g.start_lat) || !isNum(g.start_lon)) return;
      var cand = g.gap_category === "open_water_candidate";
      var ck = cand ? "salmon" : "steel";
      var a = [g.start_lat, g.start_lon], hasEnd = isNum(g.end_lat) && isNum(g.end_lon), b = hasEnd ? [g.end_lat, g.end_lon] : null;
      var who = vname(g) || "MMSI " + idOf(g.mmsi);
      var it = { lat: a[0], lon: a[1], cat: cand ? "cand" : "drift", day: day(g.gap_start_utc), len: lenClass(g.length_m, g.hull_class),
        glab: g.gap_category || "uncategorised", src: "phase1", rec: g };
      it.tip = tip(esc(who), "Phase 1 gap · <b>" + (num(g.effective_gap_minutes, 0) || "—") + " min</b> · " + esc(g.gap_category || "") +
        " · " + esc(ts(g.gap_start_utc) || ""));
      it.open = function () {
        var rows = [{ k: "mmsi", v: g.mmsi }, { k: "vessel_name", v: g.vessel_name }, { k: "length_m", v: g.length_m },
          { k: "hull_class", v: g.hull_class }, { k: "gap_start_utc", v: g.gap_start_utc }, { k: "gap_end_utc", v: g.gap_end_utc },
          { k: "gap_minutes", v: g.gap_minutes }, { k: "outage_overlap_minutes", v: g.outage_overlap_minutes },
          { k: "effective_gap_minutes", v: g.effective_gap_minutes }, { k: "distance_nm", v: g.distance_nm },
          { k: "implied_speed_kn", v: g.implied_speed_kn }, { k: "sog_before_kn", v: g.sog_before_kn }, { k: "sog_after_kn", v: g.sog_after_kn }]
          .concat(posRows(g.start_lat, g.start_lon, "start position"))
          .concat(hasEnd ? posRows(g.end_lat, g.end_lon, "end position") : [])
          .concat([{ k: "start_zone", v: g.start_zone || "open water" }, { k: "end_zone", v: g.end_zone || "open water" },
            { k: "category_reason", v: g.category_reason }]);
        openDrawer("Phase 1 dark gap", g.gap_category, "GAP " + idOf(g.gap_id) + " · " + who, kvRows(rows));
      };
      it.mk = function () {
        var fg = L.featureGroup(), line = null;
        if (b) {
          var lineOp = cand ? 0.8 : 0.35;
          line = th(L.polyline([a, b], { renderer: R.tracks, color: P[ck], weight: cand ? 1.6 : 1.1, opacity: lineOp,
            dashArray: cand ? "7 5" : "2 5", lineCap: "butt" }), function () { return { color: P[ck] }; });
          line.on("mouseover", function () { line.setStyle({ opacity: 1, weight: cand ? 2.4 : 1.8 }); });
          line.on("mouseout", function () { line.setStyle({ opacity: lineOp, weight: cand ? 1.6 : 1.1 }); });
          bind(line, it.tip, it.open).addTo(fg);
          bind(L.marker(b, { pane: "drk-events", icon: arrowHead(V[ck], bearingDeg(a, b)) }), it.tip, it.open, line).addTo(fg);
        }
        var start = L.marker(a, { pane: "drk-events", icon: icon(svgRing(V[ck], cand ? 4.5 : 3.5, { w: 1.4 })) });
        bind(start, it.tip, it.open, line || undefined).addTo(fg);
        it.sel = line || start;
        return fg;
      };
      gItems.push(it);
    });

    // Phase 3 events: gap kind joins the gap layer, the rest is LOITER / PROX (triangle family, violet)
    var lItems = [];
    (D.events3 || []).forEach(function (ev) {
      if (!isNum(ev.lat) || !isNum(ev.lon)) return;
      var lab = ev.label, isGap = ev.event_kind === "gap", sh, title, cat;
      if (lab === "COVERED_AIS_GAP") { sh = function () { return svgRing(V.coral, 5.5, { dot: 1.8, w: 1.6 }); }; cat = "covered"; }
      else if (isGap) { sh = function () { return svgSquare(V.steel, 7); }; cat = "nodata"; } // INSUFFICIENT_DATA / RECEIVER_OUTAGE: not anomalies
      else if (lab === "OPEN_WATER_PROXIMITY") { sh = function () { return svgTri(V.violet, 12, false); }; cat = "prox"; }
      else if (lab === "OPEN_WATER_LOITERING") { sh = function () { return svgTri(V.lilac, 12, true, "2.5 1.6"); }; cat = "loiter"; }
      else { sh = function () { return svgSquare(V.steel, 7); }; cat = "other"; }
      if (ev.event_kind === "proximity") title = idOf(ev.mmsi_a) + " ↔ " + idOf(ev.mmsi_b);
      else title = vname(ev) || "MMSI " + idOf(ev.mmsi);
      var it = { lat: ev.lat, lon: ev.lon, cat: cat, day: day(ev.gap_start_utc || ev.start_utc), len: lenClass(ev.length_m, null),
        glab: isGap ? (lab || "unlabelled") : null, src: "phase3", rec: ev };
      it.tip = tip(esc(title), "Phase 3 · " + esc(lab) + (isNum(ev.gap_hours) ? " · <b>" + num(ev.gap_hours, 1) + " h</b>" :
        isNum(ev.duration_h) ? " · <b>" + num(ev.duration_h, 1) + " h</b>" : "") + " · " + esc(ts(ev.gap_start_utc || ev.start_utc) || ""));
      it.open = function () {
        openDrawer("Phase 3 AIS event · " + (ev.event_kind || ""), lab, title,
          kvRows(posRows(ev.lat, ev.lon, isGap ? "last position" : "position").concat(
            fieldRows(ev, ["mmsi", "mmsi_a", "mmsi_b", "vessel_name", "length_m", "length_class", "pair_length_class",
              "gap_start_utc", "gap_end_utc", "gap_hours", "start_utc", "end_utc", "duration_h", "label_reason",
              "collector_uptime_frac", "neighbour_traffic_ratio", "min_dist_m", "median_dist_m", "mean_sog_kn", "in_opl_zone"],
              ["lat", "lon", "label", "event_kind", "caveats"]))) + caveats(ev.caveats));
      };
      it.mk = function () {
        var m = L.marker([ev.lat, ev.lon], { pane: "drk-events", icon: icon(sh()) });
        it.sel = m;
        return bind(m, it.tip, it.open);
      };
      (isGap ? gItems : lItems).push(it);
    });

    // --------------------------------------------------------------- filters
    var allDays = [];
    vItems.concat(gItems, lItems, sarItems, watchItems).forEach(function (it) { if (it.day) allDays.push(it.day); });
    allDays.sort();
    var DMIN = allDays[0] || null, DMAX = allDays[allDays.length - 1] || null;
    var LAB_DEFAULT_OFF = { INSUFFICIENT_DATA: 1, RECEIVER_OUTAGE: 1 };
    var LAB_ORDER = ["COVERED_AIS_GAP", "open_water_candidate", "anchorage_drift", "INSUFFICIENT_DATA", "RECEIVER_OUTAGE"];
    var labCount = {};
    gItems.forEach(function (it) { labCount[it.glab] = (labCount[it.glab] || 0) + 1; });
    ["COVERED_AIS_GAP", "INSUFFICIENT_DATA", "RECEIVER_OUTAGE"].forEach(function (k) { labCount[k] = labCount[k] || 0; });
    var labs = Object.keys(labCount).sort(function (a, b) {
      var ia = LAB_ORDER.indexOf(a), ib = LAB_ORDER.indexOf(b);
      return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib) || a.localeCompare(b);
    });
    function defaults() {
      var f = { from: DMIN, to: DMAX, len: { ge: true, below: true, unknown: true }, lab: {} };
      labs.forEach(function (k) { f.lab[k] = !LAB_DEFAULT_OFF[k]; });
      return f;
    }
    var F = defaults();
    function passes(it) {
      if (it.day && ((F.from && it.day < F.from) || (F.to && it.day > F.to))) return false;
      if (it.len && !F.len[it.len]) return false;
      if (it.glab && !F.lab[it.glab]) return false;
      return true;
    }
    function nActiveFilters() {
      var d = defaults(), n = 0;
      if (F.from !== d.from || F.to !== d.to) n++;
      if (["ge", "below", "unknown"].some(function (k) { return F.len[k] !== d.len[k]; })) n++;
      if (labs.some(function (k) { return F.lab[k] !== d.lab[k]; })) n++;
      return n;
    }
    function applyStatic() {
      [["sar", sarItems], ["watch", watchItems], ["scenes", sceneItems]].forEach(function (x) {
        var g = group(x[0]);
        g.clearLayers();
        x[1].forEach(function (it) { if (passes(it)) it.layers.forEach(function (l) { g.addLayer(l); }); });
      });
    }

    var CAT_C = { big: "amber", traffic: "steel", cand: "salmon", drift: "steel", covered: "coral", nodata: "steel",
      prox: "violet", loiter: "lilac", other: "steel" };
    var CAT_L = { big: "≥120 m", traffic: "other traffic", cand: "open_water_candidate", drift: "anchorage_drift",
      covered: "COVERED_AIS_GAP", nodata: "INSUFFICIENT_DATA / RECEIVER_OUTAGE", prox: "OPEN_WATER_PROXIMITY",
      loiter: "OPEN_WATER_LOITERING", other: "other labels" };
    var PT = [
      { key: "vessels", items: vItems, detailZoom: 12, pxPer: 900, one: "vessel", many: "vessels",
        active: function (it) { return on[it.cat]; },
        dot: function (it, z) { var big = it.cat === "big"; return { r: (big ? 2.8 : 1.9) + (z >= CLUSTER_Z ? 0.6 : 0), c: big ? "amber" : "steel", hollow: false }; } },
      { key: "gaps", items: gItems, detailZoom: 11, pxPer: 2500, one: "AIS gap", many: "AIS gaps",
        active: function () { return on.gaps; },
        dot: function (it) { return { r: 2.8, c: CAT_C[it.cat], hollow: true }; } },
      { key: "loiter", items: lItems, detailZoom: 10, pxPer: 900, one: "event", many: "loiter / prox events",
        active: function () { return on.loiter; },
        dot: function (it) { return { tri: true, c: CAT_C[it.cat] }; } }
    ];

    var ptG = L.layerGroup().addTo(map);
    function dotFor(Ly, it, z) {
      var d = Ly.dot(it, z), m;
      if (d.tri) {
        m = L.marker([it.lat, it.lon], { pane: "drk-events", keyboard: false, icon: icon(svgTri(V[d.c], 8, it.cat === "loiter")) });
      } else {
        m = L.circleMarker([it.lat, it.lon], d.hollow
          ? { renderer: CV, radius: d.r, color: P[d.c], weight: 1.4, opacity: 0.95, fillColor: P.ink, fillOpacity: 0.55 }
          : { renderer: CV, radius: d.r, color: P.halo, weight: 0.7, opacity: 0.85, fillColor: P[d.c], fillOpacity: 0.95 });
      }
      return bind(m, it.tip, it.open);
    }
    function catCounts(m) {
      var c = {};
      m.forEach(function (it) { c[it.cat] = (c[it.cat] || 0) + 1; });
      return c;
    }
    // Category order inside a donut ring (routine first, anomaly last).
    var RING_ORDER = { vessels: ["traffic", "big"], gaps: ["drift", "nodata", "cand", "covered"], loiter: ["other", "loiter", "prox"] };
    function donut(Ly, m, rMax) {
      var n = m.length, R0 = Math.min(9 + 3 * Math.log2(n), rMax), s = Math.ceil(R0 * 2 + 2), c = s / 2, rr = R0 - 2.2;
      var circ = 2 * Math.PI * rr, off = 0, counts = catCounts(m), segs = "";
      RING_ORDER[Ly.key].forEach(function (k) {
        if (!counts[k]) return;
        var len = circ * counts[k] / n;
        segs += '<circle cx="' + c + '" cy="' + c + '" r="' + rr + '" style="fill:none;stroke:' + V[CAT_C[k]] +
          ';stroke-width:3.2" stroke-dasharray="' + len.toFixed(2) + " " + (circ - len).toFixed(2) +
          '" stroke-dashoffset="' + (-off).toFixed(2) + '" transform="rotate(-90 ' + c + " " + c + ')"/>';
        off += len;
      });
      return { s: s, html: '<svg width="' + s + '" height="' + s + '"><circle cx="' + c + '" cy="' + c + '" r="' + (R0 - 0.5) +
        '" style="fill:var(--panel-solid);fill-opacity:.8;stroke:' + V.halo + ';stroke-width:1"/>' + segs + "</svg>" +
        '<b class="drk-cl-n">' + short(n) + "</b>" };
    }
    function badgeColor(Ly, m) {
      var c = catCounts(m);
      if (Ly.key === "loiter") return c.prox ? "violet" : c.loiter ? "lilac" : "steel";
      return c.covered ? "coral" : c.cand ? "salmon" : "steel";
    }
    // One marker per cluster: a donut for the first aggregated layer (vessels, else gaps, else events)
    // and corner badges for the other layers (top-right round = AIS gaps, bottom-right square = loiter / prox).
    function clusterMarker(agg, z, rMax) {
      var all = [], la = 0, lo = 0;
      agg.forEach(function (a) { all = all.concat(a[1]); });
      all.forEach(function (it) { la += it.lat; lo += it.lon; });
      var d = donut(agg[0][0], agg[0][1], rMax);
      var html = '<div class="drk-cl">' + d.html + agg.slice(1).map(function (a) {
        return '<span class="drk-cl-badge b-' + a[0].key + " c-" + badgeColor(a[0], a[1]) + '">' + short(a[1].length) + "</span>";
      }).join("") + "</div>";
      var mk = L.marker([la / all.length, lo / all.length], { pane: "drk-clusters", keyboard: false,
        icon: L.divIcon({ className: "drk-icon drk-cl-icon", iconSize: [d.s, d.s], iconAnchor: [d.s / 2, d.s / 2], html: html }) });
      var tp = "";
      agg.forEach(function (a) {
        var cc = catCounts(a[1]);
        tp += '<div class="row"><span><b>' + num(a[1].length, 0) + "</b> " + (a[1].length === 1 ? a[0].one : a[0].many) + "</span></div>";
        RING_ORDER[a[0].key].slice().reverse().forEach(function (k) {
          if (cc[k]) tp += '<div class="row t2"><span><i class="sq" style="background:' + V[CAT_C[k]] + '"></i>' + esc(CAT_L[k] || k) +
            "</span><span>" + num(cc[k], 0) + "</span></div>";
        });
      });
      var dz = Math.min.apply(null, agg.map(function (a) { return a[0].detailZoom; }));
      mk.bindTooltip(tp + '<div class="hint">CLICK TO ZOOM IN</div>', TIP);
      mk.on("click", function (e) {
        L.DomEvent.stopPropagation(e);
        var bb = L.latLngBounds(all.map(function (it) { return [it.lat, it.lon]; }));
        var target = Math.max(dz, Math.ceil(z) + 1);
        if (bb.getNorthEast().distanceTo(bb.getSouthWest()) < 50) map.flyTo(bb.getCenter(), target, { duration: 0.5 });
        else map.flyToBounds(bb, { padding: [90, 90], maxZoom: target, duration: 0.5 });
      });
      return mk;
    }

    // Greedy screen-space clustering: dense spots seed first, each seed takes every free point within
    // `rad` px, so cluster markers never sit on top of each other (marker diameter < rad).
    var modeOf = {};
    function drawPoints() {
      ptG.clearLayers();
      var z = map.getZoom(), b = map.getBounds().pad(0.15);
      var coarse = z < CLUSTER_Z, rad = coarse ? 64 : 40, rMax = coarse ? 21 : 15, maxDots = coarse ? 1 : 3;
      var pts = [], sz = map.getSize(), area = sz.x * sz.y, full = {};
      PT.forEach(function (Ly, li) {
        var vis = Ly.items.filter(function (it) { return Ly.active(it) && passes(it) && b.contains([it.lat, it.lon]); });
        full[li] = z >= Ly.detailZoom;
        if (full[li] && vis.length <= area / Ly.pxPer) {
          modeOf[Ly.key] = "symbols";
          vis.forEach(function (it) { ptG.addLayer(it.layer || (it.layer = it.mk())); });
          return;
        }
        modeOf[Ly.key] = vis.length ? "dots" : "none";
        vis.forEach(function (it) { var p = map.project([it.lat, it.lon], z); pts.push({ it: it, li: li, x: p.x, y: p.y, k: null }); });
      });
      if (!pts.length) { reselect(); return; }
      var gridIx = {};
      function key(x, y) { return Math.floor(x / rad) + ":" + Math.floor(y / rad); }
      pts.forEach(function (p) { var k = key(p.x, p.y); (gridIx[k] = gridIx[k] || []).push(p); });
      pts.sort(function (a, b2) { return gridIx[key(b2.x, b2.y)].length - gridIx[key(a.x, a.y)].length; });
      var r2 = rad * rad;
      pts.forEach(function (seed) {
        if (seed.k) return;
        var gx = Math.floor(seed.x / rad), gy = Math.floor(seed.y / rad), members = [];
        for (var dx = -1; dx <= 1; dx++) for (var dy = -1; dy <= 1; dy++) {
          (gridIx[(gx + dx) + ":" + (gy + dy)] || []).forEach(function (p) {
            if (!p.k && (p.x - seed.x) * (p.x - seed.x) + (p.y - seed.y) * (p.y - seed.y) <= r2) { p.k = 1; members.push(p); }
          });
        }
        var by = PT.map(function () { return []; });
        members.forEach(function (p) { by[p.li].push(p.it); });
        var agg = [];
        by.forEach(function (m, li) {
          if (!m.length) return;
          if (m.length <= maxDots) m.forEach(function (it) { ptG.addLayer(full[li] ? (it.layer || (it.layer = it.mk())) : dotFor(PT[li], it, z)); });
          else { agg.push([PT[li], m]); modeOf[PT[li].key] = "clusters"; }
        });
        if (agg.length) ptG.addLayer(clusterMarker(agg, z, rMax));
      });
      reselect();
    }

    // --------------------------------------------------------------- place names
    var placesG = L.layerGroup().addTo(map);
    var KIND_RANK = { sea: 0, strait: 1, city: 2, island: 3, region: 4, town: 5, port: 6, light: 7, cape: 8 };
    var FS = { sea: 12, strait: 10.5, region: 9.5, city: 11.5, town: 10.5, island: 10.5, port: 9.5, light: 9.5, cape: 9.5 };
    var LS = { sea: 0.34, strait: 0.28, region: 0.3 };
    var DOT = { city: 1, town: 1, port: 1, light: 1, cape: 1 };
    var places = (D.places || []).slice().sort(function (a, b) {
      return a.tier - b.tier || (KIND_RANK[a.kind] || 9) - (KIND_RANK[b.kind] || 9);
    });
    function drawPlaces() {
      placesG.clearLayers();
      var z = map.getZoom();
      if (!on.places || Math.round(z) > PLACES_MAX_TZ) return;
      var size = map.getSize(), boxes = [];
      places.forEach(function (p) {
        if (z < (p.tier === 1 ? 0 : p.tier === 2 ? 9 : 11)) return;
        var pt = map.latLngToContainerPoint([p.lat, p.lon]);
        var fs = FS[p.kind] || 10.5, dot = !!DOT[p.kind];
        var w = p.name.length * fs * (0.6 + (LS[p.kind] || 0.02)) + (dot ? 10 : 0), h = fs + 6;
        var box = dot ? [pt.x - 5, pt.y - h / 2, pt.x + w, pt.y + h / 2] : [pt.x - w / 2, pt.y - h / 2, pt.x + w / 2, pt.y + h / 2];
        if (box[2] < 0 || box[0] > size.x || box[3] < 0 || box[1] > size.y) return;
        for (var i = 0; i < boxes.length; i++) {
          var o = boxes[i];
          if (box[0] < o[2] + 8 && box[2] > o[0] - 8 && box[1] < o[3] + 4 && box[3] > o[1] - 4) return;
        }
        boxes.push(box);
        L.marker([p.lat, p.lon], { pane: "drk-places", interactive: false, keyboard: false,
          icon: L.divIcon({ className: "drk-place-icon", iconSize: [0, 0], iconAnchor: [0, 0],
            html: '<span class="drk-place k-' + esc(p.kind) + (dot ? " has-dot" : "") + '">' + (dot ? "<i></i>" : "") + esc(p.name) + "</span>" }) })
          .addTo(placesG);
      });
    }

    // --------------------------------------------------------------- theme
    function setTheme(name) {
      P = PAL[name] || PAL.dark;
      document.body.classList.toggle("drk-light", name === "light");
      themed.forEach(function (x) { x[0].setStyle(x[1]()); });
      if (zonesLayer) zonesLayer.setStyle(zoneStyle);
      var old = document.getElementById("drk-hatch");
      if (old) old.parentNode.removeChild(old);
      R.zones._container.insertAdjacentHTML("afterbegin", hatchDefs());
      drawGrid();
      drawPoints();
    }

    // --------------------------------------------------------------- Data Integrity
    function openIntegrity() {
      var h = D.health;
      if (!h) {
        openDrawer("Data Integrity", null, "Collector health",
          '<div class="drk-empty">No collector_health data under data/ais/parquet/. Sync the Azure collector output (run_daily.sh) and rebuild the map.</div>');
        return;
      }
      var up = h.uptime_frac, bar = (h.hourly || []).map(function (x) {
        var c = x.uptime >= 0.95 ? "ok" : x.uptime >= 0.5 ? "warn" : x.uptime > 0 ? "bad" : "";
        return '<i class="' + c + '" title="' + esc(ts(x.hour_utc)) + "  " + num(x.uptime * 100, 0) + '%"></i>';
      }).join("");
      var body = '<div class="drk-big">' +
        "<div><b>" + (isNum(up) ? num(up * 100, 1) + "%" : "—") + "</b><span>UPTIME</span></div>" +
        "<div><b>" + (num(h.pings_per_min_median, 0) || "—") + "</b><span>PINGS/MIN MED</span></div>" +
        "<div><b>" + esc(String(h.latest_state || "—").toUpperCase()) + "</b><span>STATE</span></div></div>" +
        '<div class="drk-sec">Hourly uptime · last ' + (h.hourly || []).length + " h</div>" +
        '<div class="drk-bar">' + bar + "</div>" +
        '<div class="drk-bar-axis"><span>' + esc(ts(h.window_start_utc) || "") + "</span><span>" + esc(ts(h.window_end_utc) || "") + "</span></div>" +
        kvRows([{ k: "latest_heartbeat_utc", v: h.latest_heartbeat_utc }, { k: "pings_per_min_last", v: h.pings_per_min_last },
          { k: "uptime_frac", v: h.uptime_frac }]);
      if (h.disconnects) {
        body += '<div class="drk-sec">Disconnect log</div>';
        body += h.disconnects.length ? '<table class="drk-log">' + h.disconnects.map(function (d) {
          return "<tr><td>" + esc(ts(d.ts_utc)) + "</td><td>" + esc(d.state || "") + (d.reason ? " · " + esc(d.reason) : "") + "</td></tr>";
        }).join("") + "</table>" : '<div class="drk-empty">No disconnects in this window.</div>';
      }
      body += '<div class="drk-empty">Hours below 95 % uptime are gated out of Phase 3 baselines and gap labels.</div>';
      openDrawer("Data Integrity", null, "Azure collector health", body);
    }

    // --------------------------------------------------------------- dock: base, layers, tools
    var LAYERS = [
      { id: "big", label: "VESSELS ≥120 M", short: "≥120 M", pt: "vessels" },
      { id: "traffic", label: "OTHER TRAFFIC", short: "TRAFFIC", pt: "vessels" },
      { id: "gaps", label: "AIS GAPS", short: "GAPS", pt: "gaps" },
      { id: "loiter", label: "LOITER / PROX", short: "LOITER / PROX", pt: "loiter" },
      { id: "sar", label: "SAR DETECTIONS", short: "SAR" },
      { id: "watch", label: "WATCH CIRCLES", short: "WATCH" },
      { id: "scenes", label: "SAR SCENES (S1)", short: "S1 SCENES" },
      { id: "cover", label: "H3 COVERAGE", short: "H3" },
      { id: "zones", label: "ANCHORAGES / OPL", short: "ZONES" }
    ];
    var RAW = {
      big: vItems.filter(function (it) { return it.cat === "big"; }).length,
      traffic: vItems.filter(function (it) { return it.cat !== "big"; }).length,
      gaps: gItems.length, loiter: lItems.length, sar: sarItems.length, watch: watchItems.length, scenes: sceneItems.length, cover: cov.length, zones: zf.length
    };
    // Totals after filters (independent of the view and of which pills are on).
    function totals() {
      var n = { big: 0, traffic: 0 };
      vItems.forEach(function (it) { if (passes(it)) n[it.cat]++; });
      n.gaps = gItems.filter(passes).length;
      n.loiter = lItems.filter(passes).length;
      n.sar = sarItems.filter(passes).length;
      n.watch = watchItems.filter(passes).length;
      n.scenes = sceneItems.filter(passes).length;
      n.cover = cov.length;
      n.zones = zf.length;
      return n;
    }
    function inView() {
      var b = map.getBounds(), n = { big: 0, traffic: 0 };
      function inb(it) { return passes(it) && b.contains([it.lat, it.lon]); }
      vItems.forEach(function (it) { if (inb(it)) n[it.cat]++; });
      n.gaps = gItems.filter(inb).length;
      n.loiter = lItems.filter(inb).length;
      n.sar = sarItems.filter(inb).length;
      n.watch = watchItems.filter(inb).length;
      n.scenes = sceneItems.filter(inb).length;
      n.cover = group("cover").getLayers().filter(function (l) { return b.contains(l._drkCenter); }).length;
      n.zones = zonesLayer ? zonesLayer.getLayers().filter(function (l) { return b.intersects(l.getBounds()); }).length : 0;
      return n;
    }

    var baseEl = $("drk-base");
    bases.forEach(function (bs, i) {
      var b = document.createElement("button");
      b.type = "button";
      b.textContent = bs.id;
      b.title = { DARK: "Dark base map", LIGHT: "Light base map", SAT: "Satellite imagery" }[bs.id];
      b.addEventListener("click", function () { setBase(i); renderDock(); });
      baseEl.appendChild(b);
      bs.el = b;
    });

    var nav = $("drk-pills");
    LAYERS.forEach(function (p) {
      var b = document.createElement("button");
      b.type = "button";
      b.className = "drk-pill";
      b.dataset.layer = p.id;
      nav.appendChild(b);
      p.el = b;
      on[p.id] = RAW[p.id] > 0;
      if (!RAW[p.id]) b.classList.add("is-empty");
      b.addEventListener("click", function () {
        on[p.id] = !on[p.id];
        if (p.pt) drawPoints(); else apply(p.id);
        renderDock();
        updateHud();
      });
    });
    var TOOLS = [
      { id: "places", label: "PLACES", toggle: true, title: "Curated place names (Esri's own labels stay off while this is on)" },
      { id: "filter", label: "FILTER", title: "Date range, length class and gap labels" },
      { id: "integrity", label: "INTEGRITY", title: "Collector health: uptime, pings/min, disconnects" },
      { id: "csv", label: "GAPS CSV", title: D.public
        ? "Download the AIS gap list that passes the current filters (no vessel IDs, positions rounded to 0.1°)"
        : "Download the AIS gap list that passes the current filters (local: MMSIs and exact positions)" },
      { id: "link", label: "LINK", title: "Copy a link to this view: position, zoom, base map, layers and filters" }
    ];
    on.places = (D.places || []).length > 0;
    var toolsEl = $("drk-tools");
    TOOLS.forEach(function (p) {
      var b = document.createElement("button");
      b.type = "button";
      b.className = "drk-pill" + (p.toggle ? "" : " is-action");
      b.title = p.title;
      toolsEl.appendChild(b);
      p.el = b;
      b.addEventListener("click", function () {
        if (p.id === "integrity") { select(null); openIntegrity(); return; }
        if (p.id === "filter") { toggleFilters(); return; }
        if (p.id === "csv") { downloadGaps(); return; }
        if (p.id === "link") { copyLink(p.el); return; }
        on.places = !on.places;
        applyBase();
        drawPlaces();
        renderDock();
      });
    });
    function apply(id) {
      var g = groups[id];
      if (!g) return;
      if (on[id]) { if (!map.hasLayer(g)) g.addTo(map); } else if (map.hasLayer(g)) map.removeLayer(g);
    }
    function renderDock() {
      var tot = totals(), nf = nActiveFilters();
      bases.forEach(function (bs, i) { bs.el.setAttribute("aria-pressed", i === baseIx ? "true" : "false"); });
      LAYERS.forEach(function (p) {
        p.el.classList.toggle("is-on", !!on[p.id]);
        p.el.setAttribute("aria-pressed", on[p.id] ? "true" : "false");
        p.el.title = p.label + " · " + num(tot[p.id], 0) + (tot[p.id] !== RAW[p.id] ? " of " + num(RAW[p.id], 0) + " after filters" : "");
        p.el.innerHTML = '<span class="sw">' + swatch(p.id) + "</span>" + p.short + ' <span class="n">' + num(tot[p.id], 0) + "</span>";
      });
      TOOLS.forEach(function (p) {
        if (p.id === "places") {
          p.el.innerHTML = '<span class="sw">' + swatch("places") + "</span>PLACES";
          p.el.classList.toggle("is-on", !!on.places);
          p.el.setAttribute("aria-pressed", on.places ? "true" : "false");
          if (!(D.places || []).length) p.el.classList.add("is-empty");
        } else if (p.id === "filter") {
          p.el.innerHTML = '<span class="sw">' + swatch("filter") + "</span>FILTER" + (nf ? ' <span class="drk-nf">' + nf + "</span>" : "");
          p.el.classList.toggle("is-on", !filtersEl.hidden);
          p.el.setAttribute("aria-expanded", filtersEl.hidden ? "false" : "true");
        } else if (p.id === "csv") {
          var ng = gItems.filter(passes).length;
          p.el.innerHTML = "⤓ GAPS CSV" + ' <span class="n">' + num(ng, 0) + "</span>";
          p.el.classList.toggle("is-empty", !ng);
        } else if (p.id === "link") {
          if (!p.el.dataset.flash) p.el.innerHTML = "⧉ LINK";
        } else {
          p.el.innerHTML = '<span class="sw">' + swatch("integrity") + "</span>INTEGRITY" +
            (D.health && isNum(D.health.uptime_frac) ? ' <span class="n">' + num(D.health.uptime_frac * 100, 0) + "%</span>" : "");
          p.el.classList.toggle("is-on", !!D.health);
        }
      });
      syncHash();
    }

    // --------------------------------------------------------------- filter panel (collapsible, in the HUD)
    var filtersEl = $("drk-filters");
    function chipBtn(group, key, label, onState, count) {
      return '<button type="button" class="drk-fchip' + (onState ? " is-on" : "") + '" data-g="' + group + '" data-k="' + esc(key) + '"' +
        ' aria-pressed="' + (onState ? "true" : "false") + '">' + esc(label) + (count !== undefined ? ' <span class="n">' + num(count, 0) + "</span>" : "") + "</button>";
    }
    function renderFilters() {
      var lenCount = { ge: 0, below: 0, unknown: 0 };
      vItems.forEach(function (it) { lenCount[it.len]++; });
      var h = '<div class="drk-frow"><span class="drk-flab">UTC DATE</span><span class="drk-fdates">' +
        '<input type="date" id="drk-f-from" value="' + (F.from || "") + '" min="' + (DMIN || "") + '" max="' + (DMAX || "") + '"' + (DMIN ? "" : " disabled") + ">" +
        '<span class="m">→</span><input type="date" id="drk-f-to" value="' + (F.to || "") + '" min="' + (DMIN || "") + '" max="' + (DMAX || "") + '"' + (DMIN ? "" : " disabled") + "></span></div>" +
        '<div class="drk-frow"><span class="drk-flab">LENGTH</span><span class="drk-fchips">' +
        chipBtn("len", "ge", "≥120 m", F.len.ge, lenCount.ge) + chipBtn("len", "below", "<120 m", F.len.below, lenCount.below) +
        chipBtn("len", "unknown", "unknown", F.len.unknown, lenCount.unknown) + "</span></div>" +
        '<div class="drk-frow"><span class="drk-flab">GAP LABEL</span><span class="drk-fchips">' +
        labs.map(function (k) { return chipBtn("lab", k, k, F.lab[k], labCount[k]); }).join("") + "</span></div>" +
        '<div class="drk-fnote">Date: last ping, gap / event start, SAR pass, target last seen. Length: vessels, gaps, loiter / prox ' +
        '(SAR and watch circles have no AIS length). Gap labels cover Phase 1 categories and Phase 3 labels.</div>' +
        '<div class="drk-factions"><button type="button" class="drk-link" id="drk-f-reset">RESET FILTERS</button></div>';
      filtersEl.innerHTML = h;
    }
    function filtersChanged() {
      applyStatic();
      if (srch) runSearch();
      drawPoints();
      renderDock();
      updateHud();
    }
    filtersEl.addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest("button");
      if (!b) return;
      if (b.id === "drk-f-reset") { F = defaults(); renderFilters(); filtersChanged(); return; }
      var g = b.getAttribute("data-g"), k = b.getAttribute("data-k");
      if (!g) return;
      F[g][k] = !F[g][k];
      renderFilters();
      filtersChanged();
    });
    filtersEl.addEventListener("change", function (e) {
      if (e.target.id === "drk-f-from") F.from = e.target.value || DMIN;
      if (e.target.id === "drk-f-to") F.to = e.target.value || DMAX;
      if (F.from && F.to && F.from > F.to) { var x = F.from; F.from = F.to; F.to = x; renderFilters(); }
      filtersChanged();
    });
    function toggleFilters(force) {
      filtersEl.hidden = force === undefined ? !filtersEl.hidden : !force;
      $("drk-filter-toggle").textContent = filtersEl.hidden ? "FILTERS ▸" : "FILTERS ▾";
      $("drk-filter-toggle").setAttribute("aria-expanded", filtersEl.hidden ? "false" : "true");
      if (!filtersEl.hidden) $("drk-hud").classList.remove("is-collapsed");
      renderDock();
    }
    $("drk-filter-toggle").addEventListener("click", function () { toggleFilters(); });

    // --------------------------------------------------------------- gap list download (CSV)
    // Every AIS gap (Phase 1 dark gaps + Phase 3 gap events) that passes the current filters, whether or
    // not it is in view. The public map's download keeps only coarse, non-identifying columns: no vessel
    // IDs (not even the hashed ones), no names, no end points, positions rounded to 0.1° (~11 km).
    function gapCsv() { return gapCsvText(gItems.filter(passes), !!D.public); }
    function downloadGaps() {
      var out = gapCsv();
      var stamp = String(D.generated_utc || "").slice(0, 10).replace(/-/g, "");
      var a = document.createElement("a");
      a.href = URL.createObjectURL(new Blob([out.text], { type: "text/csv;charset=utf-8" }));
      a.download = "drk_vssl_gaps_" + (D.public ? "public_" : "local_") + (stamp || "map") + ".csv";
      document.body.appendChild(a);
      a.click();
      setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 0);
    }
    window.DRK_GAP_CSV = gapCsv;   // for the console

    // --------------------------------------------------------------- vessel search (local map only)
    // Searches the latest AIS position of every vessel by MMSI, IMO, name or call sign. The public map
    // has no vessel layer and no IDs, so the box is never shown there.
    var srch = !D.public && vItems.length ? $("drk-search") : null;
    var srchIn = srch && $("drk-search-in"), srchRes = srch && $("drk-search-res"), srchHits = [], srchIx = -1;
    var pulse = null;
    function norm(s) { return String(s === null || s === undefined ? "" : s).toLowerCase().replace(/\s+/g, " ").trim(); }
    function runSearch() {
      if (!srch) return;
      var q = norm(srchIn.value);
      srchHits = [];
      srchIx = -1;
      if (q.length >= 2) {
        var digits = /^\d+$/.test(q);
        vItems.forEach(function (it) {
          var v = it.rec, score = -1;
          var m = String(v.mmsi || ""), imo = String(v.imo || ""), nm = norm(v.vessel_name), cs = norm(v.callsign || v.call_sign);
          if (digits) {
            if (m === q || imo === q) score = 0;
            else if (m.indexOf(q) === 0 || imo.indexOf(q) === 0) score = 1;
            else if (m.indexOf(q) >= 0) score = 3;
          } else {
            if (nm === q || cs === q) score = 0;
            else if (nm.indexOf(q) === 0) score = 1;
            else if (nm.indexOf(" " + q) >= 0) score = 2;
            else if (nm.indexOf(q) >= 0 || (cs && cs.indexOf(q) === 0)) score = 3;
          }
          if (score >= 0) srchHits.push({ it: it, s: score });
        });
        srchHits.sort(function (a, b) {
          return a.s - b.s || (b.it.cat === "big") - (a.it.cat === "big") || String(a.it.title).localeCompare(String(b.it.title));
        });
      }
      var total = srchHits.length;
      srchHits = srchHits.slice(0, 8);
      if (q.length < 2) { srchRes.innerHTML = ""; srchRes.hidden = true; return; }
      srchRes.hidden = false;
      srchRes.innerHTML = total ? srchHits.map(function (h, i) {
        var v = h.it.rec, hidden = !passes(h.it) ? ' <span class="drk-s-flag">FILTERED</span>' : "";
        return '<button type="button" class="drk-s-hit" role="option" data-i="' + i + '"><b>' + esc(v.vessel_name || "MMSI " + idOf(v.mmsi)) + "</b>" + hidden +
          '<span class="m">MMSI ' + esc(idOf(v.mmsi)) + (isNum(v.length_m) ? " · " + num(v.length_m, 0) + " m" : "") +
          (v.ship_type_label ? " · " + esc(v.ship_type_label) : "") + " · " + esc(ts(v.ts_utc) || "") + "</span></button>";
      }).join("") + (total > srchHits.length ? '<div class="drk-s-more">+' + num(total - srchHits.length, 0) + " more · keep typing</div>" : "")
        : '<div class="drk-s-more">No vessel matches “' + esc(srchIn.value.trim()) + "”</div>";
    }
    function pickVessel(it) {
      if (!it) return;
      if (!on[it.cat]) { on[it.cat] = true; renderDock(); }     // make sure its layer is on
      srchRes.hidden = true;
      srchIn.blur();
      if (pulse) map.removeLayer(pulse);
      pulse = L.marker([it.lat, it.lon], { pane: "drk-clusters", interactive: false, keyboard: false,
        icon: L.divIcon({ className: "drk-pulse-icon", iconSize: [0, 0], html: '<span class="drk-pulse"></span>' }) }).addTo(map);
      var pl = pulse;
      setTimeout(function () { if (pulse === pl) { map.removeLayer(pl); pulse = null; } }, 6000);
      map.flyTo([it.lat, it.lon], Math.max(map.getZoom(), 13), { duration: 0.8 });
      map.once("moveend", function () { if (it.sel && map.hasLayer(it.sel)) select(it.sel); });
      it.open();
    }
    if (srch) {
      srch.hidden = false;
      srchIn.addEventListener("input", runSearch);
      srchIn.addEventListener("focus", function () { if (srchIn.value.trim().length >= 2) runSearch(); });
      srchIn.addEventListener("keydown", function (e) {
        var btns = srchRes.querySelectorAll(".drk-s-hit");
        if (e.key === "ArrowDown" || e.key === "ArrowUp") {
          if (!btns.length) return;
          e.preventDefault();
          srchIx = (srchIx + (e.key === "ArrowDown" ? 1 : -1) + btns.length) % btns.length;
          btns.forEach(function (b, i) { b.classList.toggle("is-act", i === srchIx); });
        } else if (e.key === "Enter") {
          e.preventDefault();
          var h = srchHits[srchIx >= 0 ? srchIx : 0];
          if (h) pickVessel(h.it);
        } else if (e.key === "Escape") {
          e.stopPropagation();
          srchIn.value = "";
          runSearch();
          srchIn.blur();
        }
      });
      srchRes.addEventListener("click", function (e) {
        var b = e.target.closest && e.target.closest(".drk-s-hit");
        if (b) pickVessel(srchHits[+b.getAttribute("data-i")].it);
      });
      document.addEventListener("click", function (e) { if (!srch.contains(e.target)) srchRes.hidden = true; });
    }

    // --------------------------------------------------------------- shareable view link (URL hash)
    // #v=ZOOM/LAT/LON&b=BASE&l=layer,layer&p=0|1 plus d=FROM~TO, len=..., lab=... when a filter differs from
    // its default. The hash holds only the viewer's own view state (map centre, toggles), never data.
    // It is kept current with history.replaceState, so the address bar is always a shareable link.
    var hashReady = false, lastHash = "";
    function stateHash() {
      var c = map.getCenter(), z = map.getZoom(), d = defaults();
      var parts = ["v=" + (Math.round(z * 100) / 100) + "/" + c.lat.toFixed(4) + "/" + c.lng.toFixed(4),
        "b=" + bases[baseIx].id,
        "l=" + LAYERS.filter(function (p) { return on[p.id]; }).map(function (p) { return p.id; }).join(","),
        "p=" + (on.places ? 1 : 0)];
      if (F.from !== d.from || F.to !== d.to) parts.push("d=" + (F.from || "") + "~" + (F.to || ""));
      if (["ge", "below", "unknown"].some(function (k) { return F.len[k] !== d.len[k]; }))
        parts.push("len=" + ["ge", "below", "unknown"].filter(function (k) { return F.len[k]; }).join(","));
      if (labs.some(function (k) { return F.lab[k] !== d.lab[k]; }))
        parts.push("lab=" + labs.filter(function (k) { return F.lab[k]; }).map(encodeURIComponent).join(","));
      return "#" + parts.join("&");
    }
    function syncHash() {
      if (!hashReady) return;
      var h = stateHash();
      if (h === lastHash) return;
      lastHash = h;
      try { history.replaceState(null, "", h); } catch (e) { /* sandboxed iframe: no history access */ }
    }
    // Apply a hash. Returns the [lat, lon, zoom] view it named, or null. Unknown keys and values are ignored.
    function readHash(h) {
      var q = {};
      String(h || "").replace(/^#/, "").split("&").forEach(function (kv) {
        var i = kv.indexOf("=");
        if (i > 0) q[kv.slice(0, i)] = kv.slice(i + 1);
      });
      var view = null, DATE = /^\d{4}-\d{2}-\d{2}$/;
      if (q.v) {
        var v = q.v.split("/").map(Number);
        if (v.length === 3 && v.every(isFinite) && Math.abs(v[1]) <= 90 && Math.abs(v[2]) <= 180)
          view = [v[1], v[2], Math.min(18, Math.max(5, v[0]))];
      }
      if (q.b) bases.forEach(function (bs, i) { if (bs.id === q.b.toUpperCase()) baseIx = i; });
      if (q.l !== undefined) {
        var want = {};
        q.l.split(",").forEach(function (k) { want[k] = 1; });
        LAYERS.forEach(function (p) { on[p.id] = !!want[p.id] && RAW[p.id] > 0; });
      }
      if (q.p !== undefined) on.places = q.p === "1" && (D.places || []).length > 0;
      F = defaults();
      if (q.d) {
        var dd = q.d.split("~");
        if (DATE.test(dd[0])) F.from = dd[0] < DMIN ? DMIN : dd[0];
        if (DATE.test(dd[1])) F.to = dd[1] > DMAX ? DMAX : dd[1];
        if (F.from && F.to && F.from > F.to) { var x = F.from; F.from = F.to; F.to = x; }
      }
      if (q.len !== undefined) {
        var lw = {};
        q.len.split(",").forEach(function (k) { lw[k] = 1; });
        ["ge", "below", "unknown"].forEach(function (k) { F.len[k] = !!lw[k]; });
      }
      if (q.lab !== undefined) {
        var bw = {};
        q.lab.split(",").forEach(function (k) { bw[decodeURIComponent(k)] = 1; });
        labs.forEach(function (k) { F.lab[k] = !!bw[k]; });
      }
      return view;
    }
    function copyLink(el) {
      hashReady = true;
      syncHash();
      var url = location.href, done = function (ok) {
        el.dataset.flash = "1";
        el.innerHTML = ok ? "✓ COPIED" : "⧉ COPY FROM ADDRESS BAR";
        setTimeout(function () { delete el.dataset.flash; renderDock(); }, 1600);
      };
      if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(url).then(function () { done(true); }, function () { done(false); });
      else done(false);
    }
    window.addEventListener("hashchange", function () {
      if (location.hash === lastHash) return;
      var view = readHash(location.hash);
      renderFilters();
      setBase(baseIx);
      applyBase();
      applyStatic();
      LAYERS.forEach(function (p) { if (!p.pt) apply(p.id); });
      if (view) map.setView([view[0], view[1]], view[2]);
      drawPoints();
      drawPlaces();
      renderDock();
      updateHud();
    });

    // --------------------------------------------------------------- HUD
    function updateHud() {
      var n = inView(), tot = totals(), rows = "", nOn = 0, nView = 0, nf = nActiveFilters();
      LAYERS.forEach(function (p) {
        if (!on[p.id]) return;
        nOn++;
        nView += n[p.id] || 0;
        rows += '<tr><td><span class="sw">' + swatch(p.id) + "</span>" + p.label + '</td><td class="v">' +
          num(n[p.id] || 0, 0) + '</td><td class="t">' + num(tot[p.id], 0) + "</td></tr>";
      });
      $("drk-counts").tBodies[0].innerHTML = rows || '<tr class="none"><td colspan="3">No layers on. Pick layers in the dock below.</td></tr>';
      $("drk-lyr").innerHTML = nOn + "/" + LAYERS.length + " ON · " + num(nView, 0) + " IN VIEW" +
        (nf ? ' <span class="drk-filtered">FILTERED · ' + nf + "</span>" : "");
      $("drk-hud-mini").textContent = num(nView, 0) + " in view · " + nOn + " layers" + (nf ? " · filtered" : "");
      $("drk-filter-toggle").innerHTML = (filtersEl.hidden ? "FILTERS ▸" : "FILTERS ▾") + (nf ? ' <span class="drk-nf">' + nf + "</span>" : "");
      var z = map.getZoom(), vm = modeOf.vessels;
      var hint = vm === "symbols" ? "full symbols" : vm === "clusters" ? (z >= 12 ? "dense spots clustered" : "clustered · symbols Z12+")
        : vm === "dots" ? "dots · symbols Z12+" : "";
      $("drk-view").innerHTML = "Z " + z.toFixed(1) + (hint ? ' <span class="m">· ' + hint + "</span>" : "");
    }
    $("drk-run").textContent = "BUILT " + ts(D.generated_utc);
    function tick() { $("drk-utc").textContent = ts(new Date().toISOString()); }
    tick();
    setInterval(tick, 1000);
    map.on("mousemove", function (e) { $("drk-cur").textContent = pos(e.latlng.lat, e.latlng.lng); });
    map.getContainer().addEventListener("mouseleave", function () { $("drk-cur").textContent = "--"; });
    if (D.public) {
      $("drk-mode").textContent = "PUBLIC DEMO";
      $("drk-mode").classList.add("is-public");
      $("drk-banner").hidden = false;
    }
    // HUD collapse (starts collapsed in --embed builds)
    var hud = $("drk-hud");
    function setHudCollapsed(c) {
      hud.classList.toggle("is-collapsed", c);
      $("drk-hud-toggle").textContent = c ? "+" : "−";
      $("drk-hud-toggle").setAttribute("aria-expanded", c ? "false" : "true");
      $("drk-hud-toggle").title = c ? "Expand panel" : "Collapse panel";
    }
    $("drk-hud-toggle").addEventListener("click", function () { setHudCollapsed(!hud.classList.contains("is-collapsed")); });
    // Dock collapse: only offered in --embed builds
    var dock = $("drk-dock");
    function setDockCollapsed(c) {
      dock.classList.toggle("is-collapsed", c);
      $("drk-dock-toggle").textContent = c ? "LAYERS ▴" : "▾";
      $("drk-dock-toggle").setAttribute("aria-expanded", c ? "false" : "true");
      syncDock();
    }
    $("drk-dock-toggle").addEventListener("click", function () { setDockCollapsed(!dock.classList.contains("is-collapsed")); });

    // key / legend
    var keyEl = $("drk-key"), keyBtn = $("drk-key-toggle");
    function sw(html) { return '<span class="sw">' + html + "</span>"; }
    var sv = function (inner, w, h) { return '<svg width="' + (w || 18) + '" height="' + (h || 12) + '">' + inner + "</svg>"; };
    var cl = '<svg width="20" height="20"><circle cx="10" cy="10" r="8.5" style="fill:var(--panel-solid);stroke:' + V.halo + '"/>' +
      '<circle cx="10" cy="10" r="7" style="fill:none;stroke:' + V.steel + ';stroke-width:2.6" stroke-dasharray="30 14" transform="rotate(-90 10 10)"/>' +
      '<circle cx="10" cy="10" r="7" style="fill:none;stroke:' + V.amber + ';stroke-width:2.6" stroke-dasharray="14 30" stroke-dashoffset="-30" transform="rotate(-90 10 10)"/></svg>';
    keyEl.innerHTML =
      '<span class="kh">VESSELS · hull</span>' +
      sw('<div style="transform:rotate(90deg)">' + hullSvg(V.amber, 6, 16) + "</div>") + "<span>Vessel ≥120 m (true_heading, else cog_deg)</span>" +
      sw('<div style="transform:rotate(90deg)">' + hullSvg(V.steel, 4.5, 11) + "</div>") + "<span>Vessel &lt;120 m / unknown_length</span>" +
      sw(cl) + "<span>Cluster: count in centre, ring = category share (amber = ≥120 m). Click to zoom in.</span>" +
      sw('<span class="drk-cl-badge b-gaps c-coral" style="position:static">9</span>') + "<span>Round badge: AIS gaps in that cluster</span>" +
      sw('<span class="drk-cl-badge b-loiter c-violet" style="position:static">3</span>') + "<span>Square badge: loiter / prox events in that cluster</span>" +
      '<span class="kh">AIS GAPS · ring, coral</span>' +
      sw(svgRing(V.coral, 4.5, { w: 1.6, dot: 1.5 }).html) + "<span>COVERED_AIS_GAP (last position)</span>" +
      sw(sv('<line x1="1" y1="6" x2="17" y2="6" style="stroke:' + V.salmon + ';stroke-width:1.6" stroke-dasharray="5 3"/>')) + "<span>Phase 1 gap · open_water_candidate</span>" +
      sw(sv('<line x1="1" y1="6" x2="17" y2="6" style="stroke:' + V.steel + ';stroke-width:1.2" stroke-dasharray="2 3"/>')) + "<span>Phase 1 gap · anchorage_drift</span>" +
      sw(svgSquare(V.steel, 7).html) + "<span>INSUFFICIENT_DATA / RECEIVER_OUTAGE (not anomalies; off by default)</span>" +
      '<span class="kh">LOITER / PROX · triangle, violet</span>' +
      sw(svgTri(V.violet, 11, false).html) + "<span>OPEN_WATER_PROXIMITY</span>" +
      sw(svgTri(V.lilac, 11, true, "2.5 1.6").html) + "<span>OPEN_WATER_LOITERING</span>" +
      '<span class="kh">SAR · diamond, magenta</span>' +
      sw(svgDiamond(V.magenta, 10, false, false).html) + "<span>UNMATCHED_SAR_TARGET</span>" +
      sw(svgDiamond(V.magenta, 8, true, false).html) + "<span>SAR · MATCHED_AIS</span>" +
      sw(swatch("watch")) + "<span>PERSISTENT_UNVERIFIED_TARGET · 500 m watch circle</span>" +
      sw(swatch("scenes")) + "<span>Sentinel-1 crop (VV σ0 render) the detections came from</span>" +
      '<span class="kh">CONTEXT</span>' +
      sw(swatch("zones")) + "<span>Eastern OPL zone (is_opl_zone) / anchorage</span>" +
      sw(swatch("cover")) + "<span>H3 r7 AIS coverage (log pings)</span>" +
      '<span class="note">Below Z' + CLUSTER_Z + " dense layers are clustered; sparse spots show as dots. Full vessel symbols from Z12, gap tracks from Z11. " +
      "Labels describe observable telemetry only; none implies intent. Click any object for the inspector.</span>";
    keyBtn.addEventListener("click", function () {
      keyEl.hidden = !keyEl.hidden;
      keyBtn.textContent = keyEl.hidden ? "KEY ▸" : "KEY ▾";
      keyBtn.setAttribute("aria-expanded", keyEl.hidden ? "false" : "true");
    });

    // zoom buttons
    document.querySelectorAll("#drk-zoom button").forEach(function (b) {
      b.addEventListener("click", function () {
        var z = b.dataset.zoom;
        if (z === "in") map.zoomIn(); else if (z === "out") map.zoomOut(); else map.flyToBounds(aoi, { duration: 0.6 });
      });
    });
    // keep HUD/dock/drawer clicks from reaching the map
    ["drk-hud", "drk-dock", "drk-zoom", "drk-drawer", "drk-lightbox"].forEach(function (id) {
      L.DomEvent.disableClickPropagation($(id));
      L.DomEvent.disableScrollPropagation($(id));
    });

    // dock height drives the bottom offsets of zoom/scale on narrow screens
    function syncDock() { document.body.style.setProperty("--dock-h", dock.offsetHeight + "px"); }
    if (window.ResizeObserver) new ResizeObserver(syncDock).observe(dock);
    window.addEventListener("resize", syncDock);

    function zoomClass() { map.getContainer().classList.toggle("drk-z-lo", map.getZoom() < 11); }
    map.on("zoomend", zoomClass);
    map.on("moveend", function () { drawGrid(); drawPoints(); drawPlaces(); updateHud(); syncHash(); });

    var startView = location.hash.length > 1 ? readHash(location.hash) : null;
    renderFilters();
    applyStatic();
    LAYERS.forEach(function (p) { if (!p.pt) apply(p.id); });
    setBase(baseIx);
    setHudCollapsed(!!UI.embed);
    setDockCollapsed(!!UI.embed);
    renderDock();
    map.invalidateSize();
    if (startView) map.setView([startView[0], startView[1]], startView[2]);
    else map.fitBounds(aoi, { padding: [24, 24] });
    zoomClass();
    drawGrid();
    drawPoints();
    drawPlaces();
    updateHud();
    syncDock();
    hashReady = true;
    if (startView || location.hash.length > 1) syncHash();   // normalise a pasted link
    window.DRK_READY = true;
  }

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot);
  else boot();
})();
