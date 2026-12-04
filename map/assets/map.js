/* DRK VSSL operational map. Draws every layer from window.DRK_DATA (built by map/build_map.py)
   with plain Leaflet: HUD, layer pills, docked inspector drawer. Labels are shown exactly as the
   pipeline writes them (observable telemetry only). */
(function () {
  "use strict";

  var C = { steel: "#8b97a4", amber: "#e8b04b", cyan: "#5fb3c8", coral: "#ff5c4d", white: "#eef2f6", ink: "#06080b" };
  var ANOMALY = { UNMATCHED_SAR_TARGET: 1, COVERED_AIS_GAP: 1, OPEN_WATER_PROXIMITY: 1, PERSISTENT_UNVERIFIED_TARGET: 1 };

  // ------------------------------------------------------------------ format
  function esc(s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function num(v, d) { return isNum(v) ? v.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }) : null; }
  function pad(n, w) { n = String(n); while (n.length < w) n = "0" + n; return n; }
  function ts(v) {
    if (!v) return null;
    var d = new Date(v);
    if (isNaN(d)) return String(v);
    return d.getUTCFullYear() + "-" + pad(d.getUTCMonth() + 1, 2) + "-" + pad(d.getUTCDate(), 2) + " " +
      pad(d.getUTCHours(), 2) + ":" + pad(d.getUTCMinutes(), 2) + ":" + pad(d.getUTCSeconds(), 2) + "Z";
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
  function labelColor(label) {
    if (ANOMALY[label]) return "coral";
    if (label === "OPEN_WATER_LOITERING" || label === "open_water_candidate" || label === "STATIONARY_UNMATCHED_VESSEL") return "amber";
    if (label === "MATCHED_AIS") return "cyan";
    return "steel";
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
      if (seen[k] || /_json$/.test(k) || (v !== null && typeof v === "object")) return;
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

  // ------------------------------------------------------------------ symbols
  function hullSvg(color, w, h, stroke) {
    return '<svg width="' + w + '" height="' + h + '" viewBox="0 0 20 44">' +
      '<path d="M10 0.8 L16.6 12 L16.6 39.5 L13.6 43.2 L6.4 43.2 L3.4 39.5 L3.4 12 Z" fill="' + color +
      '" fill-opacity="0.94" stroke="' + (stroke || C.ink) + '" stroke-width="1.4" stroke-linejoin="miter"/>' +
      '<path d="M10 6 L10 36" stroke="' + C.ink + '" stroke-opacity="0.45" stroke-width="1.2"/>' +
      '<rect x="6.6" y="31" width="6.8" height="5.4" fill="' + C.ink + '" fill-opacity="0.5"/></svg>';
  }
  function divIcon(html, size, glow, anchor) {
    return L.divIcon({
      className: "drk-icon", iconSize: [size, size], iconAnchor: anchor || [size / 2, size / 2],
      html: '<div style="--glow:' + (glow || C.white) + '">' + html + "</div>"
    });
  }
  function vesselIcon(v) {
    var big = v.hull_class === "ge_min_length", unk = v.hull_class === "unknown_length";
    var color = big ? C.amber : C.steel;
    if (v.bearing === null || v.bearing === undefined) {
      var r = big ? 6 : unk ? 2.6 : 4;
      var s = r * 2 + 6;
      return divIcon('<svg width="' + s + '" height="' + s + '"><circle cx="' + s / 2 + '" cy="' + s / 2 + '" r="' + r +
        '" fill="' + (unk ? color : "none") + '" fill-opacity="' + (unk ? 0.7 : 0) + '" stroke="' + color +
        '" stroke-width="1.4"/></svg>', s, color);
    }
    var w = big ? 11 : unk ? 5 : 7, h = big ? 30 : unk ? 12 : 18, box = h + 4;
    return divIcon('<div style="transform:rotate(' + Math.round(v.bearing) + 'deg);opacity:' + (unk ? 0.7 : 1) + '">' +
      hullSvg(color, w, h) + "</div>", box, color);
  }
  function diamond(color, size, hollow, ring) {
    var s = size + (ring ? 10 : 4), c = s / 2, r = size / 2;
    var p = c + "," + (c - r) + " " + (c + r) + "," + c + " " + c + "," + (c + r) + " " + (c - r) + "," + c;
    return divIcon('<svg width="' + s + '" height="' + s + '">' +
      (ring ? '<circle cx="' + c + '" cy="' + c + '" r="' + (r + 4) + '" fill="none" stroke="' + color + '" stroke-width="1" stroke-dasharray="2 2"/>' : "") +
      '<polygon points="' + p + '" fill="' + (hollow ? C.ink : color) + '" fill-opacity="' + (hollow ? 0.6 : 0.92) +
      '" stroke="' + color + '" stroke-width="1.4"/></svg>', s, color);
  }
  function ring(color, r, opts) {
    opts = opts || {};
    var s = r * 2 + 8, c = s / 2;
    return divIcon('<svg width="' + s + '" height="' + s + '">' +
      '<circle cx="' + c + '" cy="' + c + '" r="' + r + '" fill="' + C.ink + '" fill-opacity="0.55" stroke="' + color +
      '" stroke-width="' + (opts.w || 1.5) + '"' + (opts.dash ? ' stroke-dasharray="' + opts.dash + '"' : "") + "/>" +
      (opts.dot ? '<circle cx="' + c + '" cy="' + c + '" r="' + opts.dot + '" fill="' + color + '"/>' : "") +
      (opts.twin ? '<circle cx="' + (c + r * 0.75) + '" cy="' + c + '" r="' + r + '" fill="none" stroke="' + color + '" stroke-width="1.2"/>' : "") +
      "</svg>", s + (opts.twin ? r : 0), color);
  }
  function square(color, size) {
    var s = size + 4;
    return divIcon('<svg width="' + s + '" height="' + s + '"><rect x="2" y="2" width="' + size + '" height="' + size +
      '" fill="none" stroke="' + color + '" stroke-width="1.2" stroke-opacity="0.8"/></svg>', s, color);
  }
  function arrowHead(color, bearing) {
    return divIcon('<div style="transform:rotate(' + Math.round(bearing) + 'deg)"><svg width="12" height="12" viewBox="0 0 12 12">' +
      '<path d="M6 0.5 L11 11 L6 8.2 L1 11 Z" fill="' + color + '" stroke="' + C.ink + '" stroke-width="0.8"/></svg></div>', 14, color);
  }
  function crosshair(color) {
    var s = 26, c = 13;
    return divIcon('<svg width="' + s + '" height="' + s + '" stroke="' + color + '" stroke-width="1.2">' +
      '<line x1="' + c + '" y1="1" x2="' + c + '" y2="9"/><line x1="' + c + '" y1="17" x2="' + c + '" y2="25"/>' +
      '<line x1="1" y1="' + c + '" x2="9" y2="' + c + '"/><line x1="17" y1="' + c + '" x2="25" y2="' + c + '"/>' +
      '<circle cx="' + c + '" cy="' + c + '" r="1.6" fill="' + color + '" stroke="none"/></svg>', s, color);
  }
  function bearingDeg(a, b) {
    var p1 = a[0] * Math.PI / 180, p2 = b[0] * Math.PI / 180, dl = (b[1] - a[1]) * Math.PI / 180;
    var y = Math.sin(dl) * Math.cos(p2), x = Math.cos(p1) * Math.sin(p2) - Math.sin(p1) * Math.cos(p2) * Math.cos(dl);
    return (Math.atan2(y, x) * 180 / Math.PI + 360) % 360;
  }

  // ------------------------------------------------------------------ boot
  function boot() {
    var D = window.DRK_DATA, map = window[window.DRK_MAP_NAME];
    if (!D || !map || !window.L) return setTimeout(boot, 25);

    var $ = function (id) { return document.getElementById(id); };
    var aoi = L.latLngBounds(D.aoi.sw, D.aoi.ne);

    // panes, bottom to top
    [["grid", 330], ["cover", 340], ["zones", 350], ["labels", 360], ["aoi", 370], ["watch", 420],
     ["tracks", 430], ["events", 640], ["sar", 650], ["vessels", 660]].forEach(function (p) {
      var el = map.createPane("drk-" + p[0]);
      el.style.zIndex = p[1];
      if (p[0] === "grid" || p[0] === "labels" || p[0] === "aoi") el.style.pointerEvents = "none";
    });
    function svgR(pane) { var r = L.svg({ pane: "drk-" + pane, padding: 0.4 }); map.addLayer(r); return r; }
    var R = { grid: svgR("grid"), cover: svgR("cover"), zones: svgR("zones"), aoi: svgR("aoi"), watch: svgR("watch"), tracks: svgR("tracks") };

    // hatch patterns for anchorage polygons
    var defs = '<defs>' +
      '<pattern id="drk-hatch-opl" patternUnits="userSpaceOnUse" width="7" height="7" patternTransform="rotate(45)">' +
      '<line x1="0" y1="0" x2="0" y2="7" stroke="' + C.amber + '" stroke-width="1" stroke-opacity="0.32"/></pattern>' +
      '<pattern id="drk-hatch-anch" patternUnits="userSpaceOnUse" width="9" height="9" patternTransform="rotate(-45)">' +
      '<line x1="0" y1="0" x2="0" y2="9" stroke="' + C.steel + '" stroke-width="0.8" stroke-opacity="0.18"/></pattern></defs>';
    R.zones._container.insertAdjacentHTML("afterbegin", defs);

    // --------------------------------------------------------------- base maps
    // Esri basemaps: no API key, and they load from a local file:// page (CARTO now refuses those).
    var esri = "https://server.arcgisonline.com/ArcGIS/rest/services/";
    var esriAttr = "Tiles &copy; Esri, HERE, Garmin &copy; OpenStreetMap contributors";
    function grayRef() {
      return L.tileLayer(esri + "Canvas/World_Dark_Gray_Reference/MapServer/tile/{z}/{y}/{x}",
        { maxNativeZoom: 16, maxZoom: 19, pane: "drk-labels", opacity: 0.55, className: "drk-tiles-labels" });
    }
    var bases = [
      { id: "DARK", layers: [
        L.tileLayer(esri + "Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}",
          { maxNativeZoom: 16, maxZoom: 19, attribution: esriAttr, className: "drk-tiles-dark" }), grayRef()] },
      { id: "IMAGERY", layers: [
        L.tileLayer(esri + "World_Imagery/MapServer/tile/{z}/{y}/{x}",
          { maxZoom: 19, attribution: "Imagery &copy; Esri, Maxar, Earthstar Geographics", className: "drk-tiles-imagery" }), grayRef()] },
      { id: "BLANK", layers: [] }
    ];
    var baseIx = 0;
    function setBase(i) {
      bases[baseIx].layers.forEach(function (l) { map.removeLayer(l); });
      baseIx = i;
      bases[baseIx].layers.forEach(function (l) { l.addTo(map); });
    }
    setBase(0);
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
        L.polyline([[la, w], [la, e]], { renderer: R.grid, color: "#9fb3c8", weight: major(la) ? 0.8 : 0.5,
          opacity: major(la) ? 0.13 : 0.06, interactive: false }).addTo(grid);
      for (var lo = w; lo <= e + 1e-9; lo += step)
        L.polyline([[s, lo], [n, lo]], { renderer: R.grid, color: "#9fb3c8", weight: major(lo) ? 0.8 : 0.5,
          opacity: major(lo) ? 0.13 : 0.06, interactive: false }).addTo(grid);
    }
    map.on("moveend", drawGrid);

    // --------------------------------------------------------------- AOI box + reticle ticks
    var aoiG = L.layerGroup().addTo(map);
    L.rectangle(aoi, { renderer: R.aoi, color: C.amber, weight: 1, opacity: 0.55, dashArray: "6 7", fill: false, interactive: false }).addTo(aoiG);
    var t = 0.08, S = D.aoi.sw[0], W = D.aoi.sw[1], N = D.aoi.ne[0], E = D.aoi.ne[1];
    [[[S + t, W], [S, W], [S, W + t]], [[N - t, W], [N, W], [N, W + t]], [[N - t, E], [N, E], [N, E - t]], [[S + t, E], [S, E], [S, E - t]]]
      .forEach(function (pts) { L.polyline(pts, { renderer: R.aoi, color: C.white, weight: 1.8, opacity: 0.85, interactive: false }).addTo(aoiG); });
    L.marker([N, W], { pane: "drk-aoi", interactive: false, keyboard: false,
      icon: L.divIcon({ className: "drk-icon", iconSize: [220, 14], iconAnchor: [-6, 18],
        html: '<span class="drk-aoi-tag">AOI // EASTERN OPL ' + N.toFixed(1) + "N " + W.toFixed(1) + "E</span>" }) }).addTo(aoiG);

    // --------------------------------------------------------------- drawer + selection
    var drawer = $("drk-drawer"), selected = null;
    function selEl(layer) { return layer && (layer._icon || (layer.getElement && layer.getElement())); }
    function select(layer) {
      var el = selEl(selected);
      if (el) el.classList.remove("drk-sel");
      selected = layer;
      el = selEl(layer);
      if (el) el.classList.add("drk-sel");
    }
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
    $("drk-drawer-close").addEventListener("click", closeDrawer);
    document.addEventListener("keydown", function (e) { if (e.key === "Escape") closeDrawer(); });
    map.on("click", closeDrawer);
    function bind(layer, tip, open, selectTarget) {
      if (tip) layer.bindTooltip(tip, { className: "drk-tip", direction: "top", offset: [0, -8], opacity: 1 });
      layer.on("click", function (e) {
        L.DomEvent.stopPropagation(e);
        open();
        select(selectTarget || layer);
      });
      return layer;
    }
    function idOf(m) { return m === null || m === undefined ? "—" : String(m); }
    function vname(o) { return o.vessel_name || o.ais_vessel_name || null; }

    var groups = {};
    function group(key) { return (groups[key] = groups[key] || L.featureGroup()); }

    // --------------------------------------------------------------- H3 coverage
    var cov = D.coverage || [];
    if (cov.length) {
      var lp = cov.map(function (c) { return Math.log10(Math.max(c.pings || 1, 1)); });
      var lo = Math.min.apply(null, lp), hi = Math.max.apply(null, lp), span = hi - lo || 1;
      cov.forEach(function (c, i) {
        var k = (lp[i] - lo) / span;
        var poly = L.polygon(c.ring, { renderer: R.cover, color: C.cyan, weight: 0.5, opacity: 0.22 + 0.25 * k,
          fillColor: C.cyan, fillOpacity: 0.03 + 0.24 * k });
        poly.on("mouseover", function () { poly.setStyle({ opacity: 0.9, weight: 1 }); });
        poly.on("mouseout", function () { poly.setStyle({ opacity: 0.22 + 0.25 * k, weight: 0.5 }); });
        bind(poly, '<span class="m">H3</span> ' + c.h3_r7 + ' <span class="m">·</span> ' + num(c.pings, 0) + ' <span class="m">pings</span>',
          function () {
            openDrawer("H3 r7 AIS coverage", null, c.h3_r7, kvRows([
              { k: "pings", v: c.pings }, { k: "unique_mmsi", v: c.unique_mmsi }, { k: "active_hours", v: c.active_hours, raw: true }
            ]) + '<div class="drk-empty">Coverage = AIS pings received in this cell over the Phase 1 window. Low or no coverage means AIS silence here says little.</div>');
          }).addTo(group("cover"));
      });
    }

    // --------------------------------------------------------------- zones
    var zf = (D.zones && D.zones.features) || [];
    if (zf.length) {
      L.geoJSON(D.zones, {
        renderer: R.zones,
        style: function (f) {
          var r = f.properties.zone_role;
          if (r === "opl") return { color: C.amber, weight: 1.1, opacity: 0.8, dashArray: "4 4", fillColor: "url(#drk-hatch-opl)", fillOpacity: 1 };
          if (r === "infra") return { color: C.white, weight: 1, opacity: 0.6, fillColor: C.white, fillOpacity: 0.1 };
          return { color: C.steel, weight: 0.8, opacity: 0.55, fillColor: "url(#drk-hatch-anch)", fillOpacity: 1 };
        },
        onEachFeature: function (f, layer) {
          var p = f.properties, role = p.zone_role;
          var kind = role === "opl" ? "EASTERN OPL WAITING ZONE" : role === "infra" ? "VERIFIED INFRASTRUCTURE" : "COASTAL ANCHORAGE";
          layer.on("mouseover", function () { layer.setStyle({ weight: 2, opacity: 1 }); });
          layer.on("mouseout", function () { if (selected !== layer) layer.setStyle({ weight: role === "opl" ? 1.1 : 0.8, opacity: role === "opl" ? 0.8 : 0.55 }); });
          bind(layer, '<span class="m">' + kind + "</span> " + esc(p.zone_id || p.name || ""), function () {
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

    // --------------------------------------------------------------- Phase 1 gaps (tracks)
    (D.gaps1 || []).forEach(function (g) {
      var cand = g.gap_category === "open_water_candidate";
      var color = cand ? C.amber : C.steel;
      var a = [g.start_lat, g.start_lon], hasEnd = isNum(g.end_lat) && isNum(g.end_lon), b = hasEnd ? [g.end_lat, g.end_lon] : null;
      var tip = "<span class=\"m\">GAP</span> " + idOf(g.mmsi) + ' <span class="m">·</span> ' + (num(g.effective_gap_minutes, 0) || "—") + ' <span class="m">min · ' + esc(g.gap_category) + "</span>";
      var open = function () {
        var rows = [{ k: "mmsi", v: g.mmsi }, { k: "vessel_name", v: g.vessel_name }, { k: "length_m", v: g.length_m },
          { k: "hull_class", v: g.hull_class }, { k: "gap_start_utc", v: g.gap_start_utc }, { k: "gap_end_utc", v: g.gap_end_utc },
          { k: "gap_minutes", v: g.gap_minutes }, { k: "outage_overlap_minutes", v: g.outage_overlap_minutes },
          { k: "effective_gap_minutes", v: g.effective_gap_minutes }, { k: "distance_nm", v: g.distance_nm },
          { k: "implied_speed_kn", v: g.implied_speed_kn }, { k: "sog_before_kn", v: g.sog_before_kn }, { k: "sog_after_kn", v: g.sog_after_kn }]
          .concat(posRows(g.start_lat, g.start_lon, "start position"))
          .concat(hasEnd ? posRows(g.end_lat, g.end_lon, "end position") : [])
          .concat([{ k: "start_zone", v: g.start_zone || "open water" }, { k: "end_zone", v: g.end_zone || "open water" },
            { k: "category_reason", v: g.category_reason }]);
        openDrawer("Phase 1 dark gap", g.gap_category, "GAP " + idOf(g.gap_id) + " · " + (vname(g) || "MMSI " + idOf(g.mmsi)), kvRows(rows));
      };
      var line = null;
      if (b) {
        line = L.polyline([a, b], { renderer: R.tracks, color: color, weight: cand ? 1.8 : 1.2, opacity: cand ? 0.95 : 0.6,
          dashArray: cand ? "7 5" : "2 5", lineCap: "butt" });
        bind(line, tip, open).addTo(group("gaps"));
        bind(L.marker(b, { pane: "drk-events", icon: arrowHead(color, bearingDeg(a, b)) }), tip, open, line).addTo(group("gaps"));
      }
      bind(L.marker(a, { pane: "drk-events", icon: ring(color, cand ? 4.5 : 3.5, { w: 1.4 }) }), tip, open, line || undefined).addTo(group("gaps"));
    });

    // --------------------------------------------------------------- Phase 3 events
    (D.events3 || []).forEach(function (ev) {
      var lab = ev.label, key = ev.event_kind === "gap" ? "gaps" : "loiter", icon, title;
      if (lab === "COVERED_AIS_GAP") icon = ring(C.coral, 5.5, { dot: 1.8, w: 1.6 });
      else if (lab === "OPEN_WATER_PROXIMITY") icon = ring(C.coral, 5, { twin: true, w: 1.3 });
      else if (lab === "OPEN_WATER_LOITERING") icon = ring(C.amber, 5.5, { dash: "2 2", dot: 1.4 });
      else icon = square(C.steel, 7); // INSUFFICIENT_DATA / RECEIVER_OUTAGE: not anomalies
      if (ev.event_kind === "proximity") title = idOf(ev.mmsi_a) + " ↔ " + idOf(ev.mmsi_b);
      else title = vname(ev) || "MMSI " + idOf(ev.mmsi);
      var tip = '<span class="m">' + esc(lab) + "</span> " + esc(title);
      var m = L.marker([ev.lat, ev.lon], { pane: "drk-events", icon: icon });
      bind(m, tip, function () {
        openDrawer("Phase 3 AIS event · " + (ev.event_kind || ""), lab, title,
          kvRows(posRows(ev.lat, ev.lon, ev.event_kind === "gap" ? "last position" : "position").concat(
            fieldRows(ev, ["mmsi", "mmsi_a", "mmsi_b", "vessel_name", "length_m", "length_class", "pair_length_class",
              "gap_start_utc", "gap_end_utc", "gap_hours", "start_utc", "end_utc", "duration_h", "label_reason",
              "collector_uptime_frac", "neighbour_traffic_ratio", "min_dist_m", "median_dist_m", "mean_sog_kn", "in_opl_zone"],
              ["lat", "lon", "label", "event_kind", "caveats"]))) + caveats(ev.caveats));
      }).addTo(group(key));
    });

    // --------------------------------------------------------------- SAR detections
    (D.sar || []).forEach(function (s) {
      var un = s.label === "UNMATCHED_SAR_TARGET", sts = !!s.possible_unmatched_sts_partner;
      var icon = un ? diamond(C.coral, 11, false, false) : diamond(sts ? C.coral : C.cyan, 8, true, sts);
      var len = isNum(s.est_length_m) ? num(s.est_length_m, 0) + " m" : "";
      var tip = '<span class="m">' + esc(s.label) + "</span> " + (un ? esc(s.detection_id || "") : esc(vname(s) || "MMSI " + idOf(s.matched_mmsi))) + (len ? ' <span class="m">·</span> ' + len : "");
      bind(L.marker([s.lat, s.lon], { pane: "drk-sar", icon: icon, zIndexOffset: un ? 500 : 0 }), tip, function () {
        openDrawer("SAR detection · Sentinel-1 " + (s.orbit_direction || ""), s.label,
          un ? (s.detection_id || "SAR target") : (vname(s) || "MMSI " + idOf(s.matched_mmsi)),
          kvRows([{ k: "pass_ts_utc", v: s.pass_ts_utc }].concat(posRows(s.lat, s.lon)).concat(
            fieldRows(s, ["detection_id", "est_length_m", "est_width_m", "est_heading_deg", "cfar_ratio_db", "vh_peak_db",
              "matched_mmsi", "match_distance_m", "ais_time_offset_sec", "ais_position_method", "ais_length_m", "ais_beam_m",
              "possible_merged_pair", "possible_unmatched_sts_partner", "coverage_verified", "touches_edge"],
              ["lat", "lon", "label", "pass_ts_utc", "caveats", "orbit_direction"]))) + caveats(s.caveats));
      }).addTo(group("sar"));
    });

    // --------------------------------------------------------------- Phase 4 watch circles
    (D.targets || []).forEach(function (tg) {
      var disp = tg.disposition || "PENDING";
      var color = disp === "VERIFIED_UNLISTED_INFRA" ? C.steel : disp === "STATIONARY_UNMATCHED_VESSEL" ? C.amber : C.coral;
      var cls = color === C.coral ? "" : color === C.amber ? " amber" : " steel";
      var hits = isNum(tg.hits_in_last_window) ? tg.hits_in_last_window : null, win = isNum(tg.window_passes) ? tg.window_passes : null;
      var badge = hits !== null && win !== null ? hits + "/" + win + " PASSES" : (isNum(tg.pass_count) ? tg.pass_count + " PASSES" : "");
      var tip = '<span class="m">' + esc(tg.label) + "</span> " + esc(tg.target_id) + (badge ? ' <span class="m">·</span> ' + badge : "");
      var circle = L.circle([tg.lat, tg.lon], { renderer: R.watch, radius: (D.constants && D.constants.WATCH_CIRCLE_M) || 500,
        color: color, weight: 1.2, opacity: 0.9, dashArray: "5 5", fillColor: color, fillOpacity: 0.035 });
      var open = function () {
        openDrawer("Phase 4 review queue · 500 m watch circle", tg.label, tg.target_id,
          '<div class="drk-chip c-' + labelColor(disp) + '" style="margin-top:12px">DISPOSITION ' + esc(disp) + "</div>" +
          kvRows([{ k: "window", v: badge || null, raw: true }].concat(posRows(tg.lat, tg.lon, "circle centre")).concat(
            fieldRows(tg, ["classification_prior", "confidence", "pass_count", "pass_hit_rate", "covering_passes",
              "first_seen_ts", "last_seen_ts", "trigger_pass_ts", "centroid_spread_m", "centroid_std_m", "heading_var_deg",
              "mean_aspect_ratio", "coverage_verified", "optical_status", "s2_optical_chip_path", "reviewer_notes", "evidence_bundle_path"],
              ["lat", "lon", "label", "target_id", "disposition", "hits_in_last_window", "window_passes"]))) +
          '<div class="drk-empty">Only a human sets the disposition (review_queue_phase4.py --dispose). This map is read-only.</div>');
      };
      bind(circle, tip, open).addTo(group("watch"));
      bind(L.marker([tg.lat, tg.lon], { pane: "drk-sar", icon: crosshair(color) }), tip, open, circle).addTo(group("watch"));
      if (badge) L.marker([tg.lat, tg.lon], { pane: "drk-sar", interactive: false, keyboard: false,
        icon: L.divIcon({ className: "drk-icon", iconSize: [80, 14], iconAnchor: [-14, 22],
          html: '<span class="drk-badge' + cls + '">' + badge + "</span>" }) }).addTo(group("watch"));
    });

    // --------------------------------------------------------------- vessels
    var shipTypes = (D.vessels || []).slice().sort(function (a, b) {
      var o = { unknown_length: 0, below_min_length: 1, ge_min_length: 2 };
      return o[a.hull_class] - o[b.hull_class];
    });
    shipTypes.forEach(function (v) {
      var big = v.hull_class === "ge_min_length";
      var title = v.vessel_name || "MMSI " + idOf(v.mmsi);
      var tip = esc(title) + ' <span class="m">· ' + (isNum(v.length_m) ? num(v.length_m, 0) + " m" : "unknown_length") +
        " · " + (num(v.sog_kn, 1) || "—") + " kn</span>";
      bind(L.marker([v.lat, v.lon], { pane: "drk-vessels", icon: vesselIcon(v), zIndexOffset: big ? 1000 : 0, keyboard: false }), tip, function () {
        openDrawer("Vessel · last AIS position", hullLabel(v.hull_class), title, kvRows([
          { k: "mmsi", v: v.mmsi }, { k: "imo", v: v.imo }, { k: "vessel_name", v: v.vessel_name },
          { k: "ship_type", v: v.ship_type_label, raw: true }, { k: "length_m", v: v.length_m }, { k: "beam_m", v: v.beam_m },
          { k: "bearing", label: "heading (" + (v.bearing_source || "n/a") + ")", v: v.bearing },
          { k: "cog_deg", v: v.cog_deg }, { k: "sog_kn", v: v.sog_kn }, { k: "nav_status", v: v.nav_status },
          { k: "ts_utc", label: "last ping", v: v.ts_utc }].concat(posRows(v.lat, v.lon))));
      }).addTo(group(big ? "big" : "traffic"));
    });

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

    // --------------------------------------------------------------- pills
    var PILLS = [
      { id: "base", label: "BASE", action: true, c: C.white },
      { id: "big", label: "VESSELS ≥120 M", c: C.amber },
      { id: "traffic", label: "OTHER TRAFFIC", c: C.steel },
      { id: "cover", label: "H3 COVERAGE", c: C.cyan },
      { id: "zones", label: "ANCHORAGES / OPL", c: C.amber },
      { id: "gaps", label: "AIS GAPS", c: C.coral },
      { id: "loiter", label: "LOITER / PROX", c: C.coral },
      { id: "sar", label: "SAR DETECTIONS", c: C.coral },
      { id: "watch", label: "WATCH CIRCLES", c: C.coral },
      { id: "integrity", label: "INTEGRITY", action: true, c: C.cyan }
    ];
    var COUNT = {
      big: shipTypes.filter(function (v) { return v.hull_class === "ge_min_length"; }).length,
      traffic: shipTypes.filter(function (v) { return v.hull_class !== "ge_min_length"; }).length,
      cover: cov.length, zones: zf.length,
      gaps: (D.gaps1 || []).length + (D.events3 || []).filter(function (e) { return e.event_kind === "gap"; }).length,
      loiter: (D.events3 || []).filter(function (e) { return e.event_kind !== "gap"; }).length,
      sar: (D.sar || []).length, watch: (D.targets || []).length
    };
    var on = {};
    var nav = $("drk-pills");
    PILLS.forEach(function (p) {
      var b = document.createElement("button");
      b.type = "button";
      b.className = "drk-pill" + (p.action ? " is-action" : "");
      b.style.setProperty("--c", p.c);
      b.dataset.layer = p.id;
      nav.appendChild(b);
      p.el = b;
      if (!p.action) {
        on[p.id] = COUNT[p.id] > 0;
        if (!COUNT[p.id]) b.classList.add("is-empty");
      }
      b.addEventListener("click", function () {
        if (p.id === "base") { setBase((baseIx + 1) % bases.length); render(); return; }
        if (p.id === "integrity") { select(null); openIntegrity(); return; }
        on[p.id] = !on[p.id];
        apply(p.id);
        render();
      });
    });
    function apply(id) {
      var g = groups[id];
      if (!g) return;
      if (on[id]) { if (!map.hasLayer(g)) g.addTo(map); } else if (map.hasLayer(g)) map.removeLayer(g);
    }
    function render() {
      var nOn = 0, nObj = 0, nLayers = 0;
      PILLS.forEach(function (p) {
        if (p.id === "base") { p.el.innerHTML = '<span class="dot"></span>BASE · ' + bases[baseIx].id; p.el.classList.add("is-on"); return; }
        if (p.id === "integrity") {
          p.el.innerHTML = '<span class="dot"></span>INTEGRITY' + (D.health && isNum(D.health.uptime_frac) ? ' <span class="n">' + num(D.health.uptime_frac * 100, 0) + "%</span>" : "");
          if (D.health) p.el.classList.add("is-on");
          return;
        }
        nLayers++;
        if (on[p.id]) { nOn++; nObj += COUNT[p.id]; }
        p.el.classList.toggle("is-on", !!on[p.id]);
        p.el.setAttribute("aria-pressed", on[p.id] ? "true" : "false");
        p.el.innerHTML = '<span class="dot"></span>' + p.label + ' <span class="n">' + num(COUNT[p.id], 0) + "</span>";
      });
      $("drk-lyr").textContent = nOn + "/" + nLayers + " ON · " + num(nObj, 0) + " OBJ";
    }
    Object.keys(on).forEach(apply);
    render();

    // --------------------------------------------------------------- HUD
    $("drk-aoi").textContent = dm(S, true).replace(/\.\d+'/, "'") + " " + dm(W, false).replace(/\.\d+'/, "'") + " → " +
      dm(N, true).replace(/\.\d+'/, "'") + " " + dm(E, false).replace(/\.\d+'/, "'");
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

    // key / legend
    var keyEl = $("drk-key"), keyBtn = $("drk-key-toggle");
    function sw(html) { return '<span class="sw">' + html + "</span>"; }
    var sv = function (inner, w, h) { return '<svg width="' + (w || 18) + '" height="' + (h || 12) + '">' + inner + "</svg>"; };
    keyEl.innerHTML =
      sw('<div style="transform:rotate(90deg)">' + hullSvg(C.amber, 6, 16) + "</div>") + "<span>Vessel ≥120 m (true_heading, else cog_deg)</span>" +
      sw('<div style="transform:rotate(90deg)">' + hullSvg(C.steel, 4.5, 11) + "</div>") + "<span>Vessel &lt;120 m / unknown_length</span>" +
      sw(sv('<line x1="1" y1="6" x2="17" y2="6" stroke="' + C.amber + '" stroke-width="1.6" stroke-dasharray="5 3"/>')) + "<span>Phase 1 gap · open_water_candidate</span>" +
      sw(sv('<line x1="1" y1="6" x2="17" y2="6" stroke="' + C.steel + '" stroke-width="1.2" stroke-dasharray="2 3"/>')) + "<span>Phase 1 gap · anchorage_drift</span>" +
      sw(sv('<circle cx="9" cy="6" r="4.5" fill="none" stroke="' + C.coral + '" stroke-width="1.5"/><circle cx="9" cy="6" r="1.5" fill="' + C.coral + '"/>')) + "<span>COVERED_AIS_GAP (last position)</span>" +
      sw(sv('<circle cx="7" cy="6" r="4" fill="none" stroke="' + C.coral + '" stroke-width="1.3"/><circle cx="11" cy="6" r="4" fill="none" stroke="' + C.coral + '" stroke-width="1.3"/>')) + "<span>OPEN_WATER_PROXIMITY</span>" +
      sw(sv('<circle cx="9" cy="6" r="4.5" fill="none" stroke="' + C.amber + '" stroke-width="1.4" stroke-dasharray="2 2"/>')) + "<span>OPEN_WATER_LOITERING</span>" +
      sw(sv('<polygon points="9,1 14,6 9,11 4,6" fill="' + C.coral + '"/>')) + "<span>UNMATCHED_SAR_TARGET</span>" +
      sw(sv('<polygon points="9,2 13,6 9,10 5,6" fill="none" stroke="' + C.cyan + '" stroke-width="1.3"/>')) + "<span>SAR · MATCHED_AIS</span>" +
      sw(sv('<circle cx="9" cy="6" r="5" fill="none" stroke="' + C.coral + '" stroke-width="1.1" stroke-dasharray="3 2"/><circle cx="9" cy="6" r="1.2" fill="' + C.coral + '"/>')) + "<span>PERSISTENT_UNVERIFIED_TARGET · 500 m</span>" +
      sw(sv('<rect x="2" y="2" width="14" height="8" fill="url(#k-h)" stroke="' + C.amber + '" stroke-dasharray="2 2"/><defs><pattern id="k-h" width="4" height="4" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><line x1="0" y1="0" x2="0" y2="4" stroke="' + C.amber + '" stroke-opacity=".6"/></pattern></defs>')) + "<span>Eastern OPL zone (is_opl_zone)</span>" +
      sw(sv('<rect x="2" y="2" width="14" height="8" fill="none" stroke="' + C.steel + '" stroke-opacity=".7"/>')) + "<span>Coastal anchorage</span>" +
      sw(sv('<rect x="2" y="2" width="14" height="8" fill="' + C.cyan + '" fill-opacity=".25" stroke="' + C.cyan + '" stroke-opacity=".6"/>')) + "<span>H3 r7 AIS coverage (log pings)</span>" +
      '<span class="note">Coral is reserved for active anomaly labels. Labels describe observable telemetry only; none implies intent. Click any object for the inspector.</span>';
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
    // keep HUD/pill/drawer clicks from reaching the map
    ["drk-hud", "drk-pills", "drk-zoom", "drk-drawer"].forEach(function (id) {
      L.DomEvent.disableClickPropagation($(id));
      L.DomEvent.disableScrollPropagation($(id));
    });

    function zoomClass() { map.getContainer().classList.toggle("drk-z-lo", map.getZoom() < 11); }
    map.on("zoomend", zoomClass);
    map.fitBounds(aoi, { padding: [24, 24] });
    zoomClass();
    drawGrid();
    window.DRK_READY = true;
  }

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot);
  else boot();
})();
