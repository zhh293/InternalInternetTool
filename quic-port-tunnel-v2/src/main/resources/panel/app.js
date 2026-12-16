(function () {
  'use strict';

  var $ = function (id) { return document.getElementById(id); };
  var REDUCED = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  var PARAMS = new URLSearchParams(window.location.search);
  var TOKEN = PARAMS.get('token') || '';
  var FORCE_POLL = PARAMS.get('mode') === 'poll';
  var WINDOW_MS = 60000;
  var MAX_SAMPLES = 120;

  var COLORS = {};
  function readColors() {
    var css = getComputedStyle(document.documentElement);
    COLORS = {
      surface: css.getPropertyValue('--surface').trim() || '#0d141c',
      line: css.getPropertyValue('--line').trim() || '#1b2a37',
      text: css.getPropertyValue('--text').trim() || '#e8f2f6',
      muted: css.getPropertyValue('--muted').trim() || '#8aa0b2',
      faint: css.getPropertyValue('--faint').trim() || '#5b7182',
      blue: css.getPropertyValue('--blue').trim() || '#338ced',
      orange: css.getPropertyValue('--orange').trim() || '#e76624',
      accent: css.getPropertyValue('--accent').trim() || '#35e0c8'
    };
  }

  var state = {
    snapshot: null,
    samples: [],
    lastTotals: null,
    lastSampleAt: 0,
    rates: { tcp: 0, udp: 0 },
    mode: 'boot',
    es: null,
    failures: 0,
    retryTimer: null,
    pollTimer: null,
    pollFailures: 0,
    hover: -1,
    drawing: false,
    reduced: REDUCED
  };

  /* ---------------- format ---------------- */

  function esc(value) {
    return String(value == null ? '' : value).replace(/[&<>"']/g, function (c) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
    });
  }

  function num(value) {
    var n = Number(value);
    return isFinite(n) ? n : 0;
  }

  function fmtBytes(value) {
    var n = Math.max(0, num(value));
    if (n < 1024) return Math.round(n) + ' B';
    var units = ['KB', 'MB', 'GB', 'TB'];
    var index = -1;
    do { n /= 1024; index++; } while (n >= 1024 && index < units.length - 1);
    var digits = n >= 100 ? 0 : n >= 10 ? 1 : 2;
    return n.toFixed(digits) + ' ' + units[index];
  }

  function fmtRate(value) { return fmtBytes(value) + '/s'; }

  function fmtCount(value) {
    return Math.round(num(value)).toLocaleString('en-US');
  }

  function fmtDuration(ms) {
    var seconds = Math.max(0, Math.floor(num(ms) / 1000));
    if (seconds < 60) return seconds + 's';
    var minutes = Math.floor(seconds / 60);
    if (minutes < 60) return minutes + 'm ' + String(seconds % 60).padStart(2, '0') + 's';
    var hours = Math.floor(minutes / 60);
    if (hours < 24) return hours + 'h ' + String(minutes % 60).padStart(2, '0') + 'm';
    return Math.floor(hours / 24) + 'd ' + (hours % 24) + 'h';
  }

  function clock(ms) {
    var date = new Date(ms || Date.now());
    return [date.getHours(), date.getMinutes(), date.getSeconds()]
      .map(function (part) { return String(part).padStart(2, '0'); }).join(':');
  }

  function setText(el, value, flash) {
    if (!el) return;
    var text = String(value);
    if (el.textContent === text) return;
    el.textContent = text;
    if (flash && !state.reduced) {
      el.classList.remove('tick');
      void el.offsetWidth;
      el.classList.add('tick');
    }
  }

  function setHTML(el, html) {
    if (!el) return;
    if (el.__html === html) return;
    el.__html = html;
    el.innerHTML = html;
  }

  function severity(value) {
    var text = String(value == null ? '' : value).toUpperCase();
    if (/^(READY|ACTIVE|ONLINE|PUBLISHED|LIVE|CONNECTED)$/.test(text)) return 'ok';
    if (/(FAIL|STOP|ERROR|OFFLINE|CLOSED|LOCKED)/.test(text)) return 'bad';
    if (/(BACKOFF|CONNECT|AUTH|REGISTER|PENDING|DRAIN|SYNC|RETRY|POLL|OPENING)/.test(text)) return 'warn';
    return 'idle';
  }

  function proto(protocol) {
    var text = String(protocol || '').toUpperCase();
    var kind = text === 'UDP' ? 'udp' : 'tcp';
    return '<span class="proto proto-' + kind + '">' + esc(text || '—') + '</span>';
  }

  function tag(label) {
    return '<span class="tag tag-' + severity(label) + '">' + esc(label) + '</span>';
  }

  function meterPercent(value, limit) {
    var max = num(limit);
    if (max <= 0) return 0;
    return Math.max(0, Math.min(100, (num(value) / max) * 100));
  }

  /* ---------------- transport ---------------- */

  function setMode(mode) {
    state.mode = mode;
    document.body.dataset.mode = mode;
    var labels = {
      boot: 'CONNECTING', stream: 'LIVE', poll: 'POLLING',
      retry: 'RECONNECTING', locked: 'LOCKED', offline: 'OFFLINE'
    };
    setText($('live-text'), labels[mode] || mode.toUpperCase());
  }

  function modeLabel() {
    return state.mode === 'stream' ? 'SSE' : state.mode === 'poll' ? 'POLL' : state.mode.toUpperCase();
  }

  function connectStream() {
    if (state.mode === 'locked') return;
    if (state.es) { state.es.close(); state.es = null; }
    var url = '/api/events' + (TOKEN ? '?token=' + encodeURIComponent(TOKEN) : '');
    var source;
    try { source = new EventSource(url); } catch (error) { startPolling(); return; }
    state.es = source;

    source.addEventListener('hello', function () {
      state.failures = 0;
      stopPolling();
      setMode('stream');
    });

    source.addEventListener('snapshot', function (event) {
      try { apply(JSON.parse(event.data)); } catch (error) { /* 保留上一帧 */ }
    });

    source.onerror = function () {
      if (state.es !== source) return;
      try { source.close(); } catch (error) { /* ignore */ }
      state.es = null;
      state.failures++;
      if (state.failures >= 2) startPolling();
      setMode(state.failures >= 2 ? 'poll' : 'retry');
      var delay = Math.min(20000, 900 * Math.pow(2, Math.min(state.failures - 1, 5)));
      clearTimeout(state.retryTimer);
      state.retryTimer = setTimeout(connectStream, delay);
    };
  }

  function startPolling() {
    if (state.pollTimer) return;
    state.pollTimer = setInterval(poll, 1000);
    poll();
  }

  function stopPolling() {
    if (!state.pollTimer) return;
    clearInterval(state.pollTimer);
    state.pollTimer = null;
    state.pollFailures = 0;
  }

  function poll() {
    var headers = TOKEN ? { 'X-Panel-Token': TOKEN } : {};
    var controller = typeof AbortController === 'function' ? new AbortController() : null;
    var timer = controller ? setTimeout(function () { controller.abort(); }, 5000) : null;
    fetch('/api/snapshot', { headers: headers, cache: 'no-store', signal: controller ? controller.signal : undefined })
      .then(function (response) {
        if (timer) clearTimeout(timer);
        if (response.status === 401) {
          setMode('locked');
          stopPolling();
          setText($('ribbon-main'), 'Panel token rejected — reopen with ?token=<token>.');
          throw new Error('unauthorized');
        }
        if (!response.ok) throw new Error('HTTP ' + response.status);
        return response.json();
      })
      .then(function (snapshot) {
        state.pollFailures = 0;
        if (state.mode === 'locked') return;
        if (state.mode !== 'stream') setMode('poll');
        apply(snapshot);
      })
      .catch(function () {
        if (timer) clearTimeout(timer);
        state.pollFailures++;
        if (state.pollFailures > 3 && state.mode !== 'locked') setMode('offline');
      });
  }

  /* ---------------- snapshot ---------------- */

  function apply(snapshot) {
    if (!snapshot || !snapshot.role) return;
    state.snapshot = snapshot;
    document.body.dataset.role = snapshot.role;

    var metrics = snapshot.metrics || {};
    var tcpTotal = num(metrics['total.tcp.bytes']);
    var udpTotal = num(metrics['total.udp.bytes']);
    var sampledAt = num(snapshot.sampledAt) || Date.now();

    if (state.lastTotals && sampledAt > state.lastSampleAt) {
      var dt = (sampledAt - state.lastSampleAt) / 1000;
      if (dt > 0 && dt < 30) {
        state.rates.tcp = Math.max(0, (tcpTotal - state.lastTotals.tcp) / dt);
        state.rates.udp = Math.max(0, (udpTotal - state.lastTotals.udp) / dt);
      } else {
        state.rates = { tcp: 0, udp: 0 };
      }
    }
    state.lastTotals = { tcp: tcpTotal, udp: udpTotal };
    state.lastSampleAt = sampledAt;

    pushSample(sampledAt, state.rates.tcp, state.rates.udp);

    renderHeader(snapshot);
    renderStats(snapshot);
    renderHealth(snapshot);
    renderRoutes(snapshot);
    renderNodes(snapshot);
    renderSignals(snapshot);
    renderChartTable();
    renderChartSummary();
    drawSoon();
  }

  function pushSample(at, tcp, udp) {
    var last = state.samples[state.samples.length - 1];
    if (last && last.t === at) {
      last.tcp = tcp;
      last.udp = udp;
      return;
    }
    state.samples.push({ t: at, tcp: tcp, udp: udp });
    if (state.samples.length > MAX_SAMPLES) state.samples.shift();
  }

  function renderHeader(snapshot) {
    var isClient = snapshot.role === 'client';
    setText($('role-chip'), String(snapshot.role || '').toUpperCase());
    setText($('transport-chip'), String(snapshot.transport || '').toUpperCase());
    var age = state.lastSampleAt ? Math.max(0, (Date.now() - state.lastSampleAt) / 1000) : 0;
    var main, meta;
    if (isClient) {
      var client = snapshot.client || {};
      var totals = client.totals || {};
      var connections = num(client.connections);
      var ready = num(totals.ready);
      var active = num(totals.activeTcp) + num(totals.activeUdp);
      main = ready + '/' + connections + ' links ready · ' + active + ' active flows';
      meta = (client.clientId || 'client') + ' → ' + (client.endpoint || '—')
        + ' · sampled ' + age.toFixed(1) + 's ago';
    } else {
      var server = snapshot.server || {};
      var totals = server.totals || {};
      main = num(totals.sessions) + ' sessions · ' + num(totals.bindings) + ' bindings · '
        + num(totals.visitors) + ' visitors';
      meta = (server.listen || '—') + ' · sampled ' + age.toFixed(1) + 's ago';
    }
    setText($('ribbon-main'), main);
    setText($('ribbon-meta'), meta);
  }

  function renderStats(snapshot) {
    var isClient = snapshot.role === 'client';
    var metrics = snapshot.metrics || {};
    var reconnect = num(metrics.reconnect);
    var errors = 0;
    Object.keys(metrics).forEach(function (key) {
      if (/^(error\.|login\.reject\.|flow\.reject\.)/.test(key)) errors += num(metrics[key]);
    });

    if (isClient) {
      var client = snapshot.client || {};
      var totals = client.totals || {};
      var links = client.links || [];
      var inflight = 0;
      links.forEach(function (link) { inflight += num(link.tcpBytes) + num(link.udpBytes); });
      setText($('stat1-label'), 'LINKS READY');
      setText($('stat1-value'), num(totals.ready) + '/' + num(client.connections), true);
      setText($('stat1-note'), num(totals.ready) === num(client.connections)
        ? 'all connections registered' : 'waiting for registration');
      setText($('stat2-value'), fmtCount(num(totals.activeTcp) + num(totals.activeUdp)), true);
      setText($('stat2-note'), 'TCP ' + num(totals.activeTcp) + ' · UDP ' + num(totals.activeUdp)
        + ' · opening ' + num(totals.opening));
      setText($('stat3-value'), fmtBytes(inflight), true);
      setText($('stat3-note'), 'reserved tunnel payload');
      setText($('stat4-label'), 'RECONNECTS');
      setText($('stat4-value'), fmtCount(reconnect), true);
      setText($('stat4-note'), errors ? errors + ' rejected operations' : 'no rejected operations');
    } else {
      var server = snapshot.server || {};
      var totals = server.totals || {};
      var sessions = server.sessions || [];
      var inflight = 0;
      sessions.forEach(function (session) { inflight += num(session.tcpBytes) + num(session.udpBytes); });
      setText($('stat1-label'), 'SESSIONS');
      setText($('stat1-value'), fmtCount(num(totals.sessions)), true);
      setText($('stat1-note'), num(totals.bindings) + ' published bindings');
      setText($('stat2-value'), fmtCount(num(totals.activeTcp) + num(totals.activeUdp)), true);
      setText($('stat2-note'), 'TCP ' + num(totals.activeTcp) + ' · UDP ' + num(totals.activeUdp)
        + ' · opening ' + num(totals.opening));
      setText($('stat3-value'), fmtBytes(inflight), true);
      setText($('stat3-note'), 'reserved tunnel payload');
      setText($('stat4-label'), 'VISITORS');
      setText($('stat4-value'), fmtCount(num(totals.visitors)), true);
      setText($('stat4-note'), num(totals.udpVisitors) + ' UDP peers · ' + errors + ' rejected');
    }
  }

  function renderHealth(snapshot) {
    var isClient = snapshot.role === 'client';
    var panel = snapshot.client ? snapshot.client : snapshot.server || {};
    var limits = panel.limits || {};
    var totals = panel.totals || panel;
    var endpoint = isClient ? (snapshot.client || {}).endpoint : (snapshot.server || {}).listen;
    var title = isClient ? (snapshot.client || {}).clientId : 'Public edge';
    var overall;
    var datagram = 0;

    var activeTcp = num(totals.activeTcp);
    var activeUdp = num(totals.activeUdp);
    var tcpLimit = num(limits.tcp);
    var udpLimit = num(limits.udp);

    if (isClient) {
      var links = (snapshot.client || {}).links || [];
      var states = links.map(function (link) { return link.state; });
      overall = states.length === 0 ? 'IDLE'
        : states.every(function (s) { return s === 'READY'; }) ? 'READY'
          : states.find(function (s) { return s !== 'READY'; }) || 'PENDING';
      links.forEach(function (link) { datagram = Math.max(datagram, num(link.datagramLimit)); });
    } else {
      var sessions = (snapshot.server || {}).sessions || [];
      overall = sessions.length ? 'ACTIVE' : 'IDLE';
      sessions.forEach(function (session) { datagram = Math.max(datagram, num(session.datagramLimit)); });
    }

    setText($('health-kicker'), isClient ? 'ENDPOINT' : 'LISTEN');
    setText($('health-title'), title || 'Tunnel');
    setText($('health-endpoint'), endpoint || '—');
    var pill = $('health-state');
    pill.className = 'state-pill ' + severity(overall);
    setHTML(pill, '<i></i><span>' + esc(overall) + '</span>');

    setText($('kv-transport'), String(snapshot.transport || '').toUpperCase());
    setText($('kv-client'), isClient ? ((snapshot.client || {}).clientId || '—')
      : String(((snapshot.server || {}).permissions || []).length) + ' rules');
    setText($('kv-io'), fmtCount(panel.ioThreads));
    setText($('kv-datagram'), datagram > 0 ? fmtBytes(datagram) + ' max' : 'off');
    setText($('kv-uptime'), fmtDuration(snapshot.uptimeMillis));
    setText($('kv-panel'), num(snapshot.refreshMillis) + ' ms · ' + modeLabel());

    var tcpPct = meterPercent(activeTcp, tcpLimit);
    var udpPct = meterPercent(activeUdp, udpLimit);
    $('meter-tcp').style.width = tcpPct.toFixed(1) + '%';
    $('meter-udp').style.width = udpPct.toFixed(1) + '%';
    $('meter-tcp').parentElement.setAttribute('aria-label', 'TCP ' + activeTcp + ' of ' + tcpLimit);
    $('meter-udp').parentElement.setAttribute('aria-label', 'UDP ' + activeUdp + ' of ' + udpLimit);
    setText($('meter-tcp-value'), activeTcp + '/' + tcpLimit);
    setText($('meter-udp-value'), activeUdp + '/' + udpLimit);
  }

  /* ---------------- routes ---------------- */

  function renderTable(headEl, bodyEl, headers, rows, emptyEl) {
    if (headEl.__sig !== headers.join('|')) {
      headEl.__sig = headers.join('|');
      headEl.innerHTML = headers.map(function (header) { return '<th>' + esc(header) + '</th>'; }).join('');
    }
    var existing = {};
    Array.prototype.forEach.call(bodyEl.children, function (row) { existing[row.dataset.key] = row; });
    rows.forEach(function (row, index) {
      var tr = existing[row.key];
      if (tr) delete existing[row.key];
      else {
        tr = document.createElement('tr');
        tr.dataset.key = row.key;
        tr.innerHTML = headers.map(function () { return '<td></td>'; }).join('');
      }
      row.cells.forEach(function (html, column) {
        var cell = tr.children[column];
        if (!cell) return;
        setHTML(cell, html);
      });
      if (bodyEl.children[index] !== tr) bodyEl.insertBefore(tr, bodyEl.children[index] || null);
    });
    Object.keys(existing).forEach(function (key) { existing[key].remove(); });
    if (emptyEl) emptyEl.hidden = rows.length > 0;
  }

  function renderRoutes(snapshot) {
    var isClient = snapshot.role === 'client';
    var head = $('routes-head');
    var body = $('routes-body');

    if (isClient) {
      var client = snapshot.client || {};
      var mappings = client.mappings || [];
      var links = client.links || [];
      var ready = links.some(function (link) { return link.state === 'READY'; });
      var syncing = links.some(function (link) {
        return link.state === 'REGISTERING' || link.state === 'AUTHENTICATING' || link.state === 'CONNECTING';
      });
      var label = ready ? 'ONLINE' : syncing ? 'SYNCING' : 'OFFLINE';
      setText($('routes-kicker'), 'ROUTES');
      setText($('routes-title'), 'Local mappings');
      setText($('routes-count'), String(mappings.length));
      renderTable(head, body, ['MAPPING', 'PROTOCOL', 'PUBLIC PORT', 'LOCAL TARGET', 'STATUS'],
        mappings.map(function (mapping) {
          return {
            key: mapping.id,
            cells: [
              esc(mapping.id),
              proto(mapping.protocol),
              '<span class="port">' + esc(mapping.remotePort) + '</span>',
              '<span class="mono">' + esc(mapping.localAddress) + '</span>',
              tag(label)
            ]
          };
        }), $('routes-empty'));
    } else {
      var bindings = (snapshot.server || {}).bindings || [];
      setText($('routes-kicker'), 'EDGE');
      setText($('routes-title'), 'Port bindings');
      setText($('routes-count'), String(bindings.length));
      renderTable(head, body, ['BINDING', 'PROTOCOL', 'PORT', 'CLIENT', 'MEMBERS', 'VISITORS', 'STATUS'],
        bindings.map(function (binding) {
          var status = binding.closing ? 'CLOSING' : binding.published ? 'PUBLISHED' : 'PENDING';
          return {
            key: binding.key,
            cells: [
              esc(binding.mappingId || binding.key),
              proto(binding.protocol),
              '<span class="port">' + esc(binding.port) + '</span>',
              '<span class="mono">' + esc(binding.clientId || '—') + '</span>',
              '<span class="mono">' + esc(binding.members) + '</span>',
              '<span class="mono">' + (num(binding.visitors) + num(binding.udpVisitors)) + '</span>',
              tag(status)
            ]
          };
        }), $('routes-empty'));
    }
  }

  /* ---------------- nodes ---------------- */

  function renderNodes(snapshot) {
    var isClient = snapshot.role === 'client';
    var container = $('sessions');
    var items = isClient ? ((snapshot.client || {}).links || [])
      : ((snapshot.server || {}).sessions || []);
    var limits = isClient ? ((snapshot.client || {}).limits || {})
      : ((snapshot.server || {}).limits || {});
    var budget = num(limits.tcpBudget) || 16777216;

    setText($('sessions-title'), isClient ? 'Connections' : 'Sessions');
    setText($('sessions-count'), String(items.length));

    var existing = {};
    Array.prototype.forEach.call(container.children, function (node) { existing[node.dataset.key] = node; });

    items.forEach(function (item, index) {
      var key = isClient ? 'link-' + item.link : String(item.sessionId || 'session-' + index);
      var node = existing[key];
      if (node) delete existing[key];
      else {
        node = document.createElement('article');
        node.className = 'node';
        node.dataset.key = key;
      }
      var html;
      if (isClient) {
        var stateLabel = item.state || 'UNKNOWN';
        var used = num(item.tcpBytes) + num(item.udpBytes);
        html = '<div class="node-top"><span class="node-name">LINK '
          + String(num(item.link)).padStart(2, '0') + '</span>' + tag(stateLabel) + '</div>'
          + '<p class="node-sub" title="' + esc(item.sessionId || '') + '">'
          + esc(shortId(item.sessionId) || 'no session') + '</p>'
          + '<div class="node-chips">'
          + '<span><i>gen</i>' + esc(item.generation) + '</span>'
          + '<span><i>flows</i>' + (num(item.activeTcp) + num(item.activeUdp)) + '</span>'
          + '<span><i>open</i>' + esc(item.opening) + '</span>'
          + '<span><i>dgram</i>' + (num(item.datagramLimit) ? esc(item.datagramLimit) : 'off') + '</span>'
          + '</div>'
          + '<div class="node-bar" aria-hidden="true"><i style="width:'
          + meterPercent(used, budget).toFixed(1) + '%"></i></div>'
          + '<p class="node-foot" title="' + esc(item.eventLoop || '') + '">'
          + esc(shortLoop(item.eventLoop)) + ' · ' + fmtBytes(used) + ' · '
          + num(item.udpPackets) + ' udp</p>';
      } else {
        var stateLabel = item.state || 'UNKNOWN';
        var used = num(item.tcpBytes) + num(item.udpBytes);
        html = '<div class="node-top"><span class="node-name">'
          + esc(item.clientId || 'AUTH') + '</span>' + tag(stateLabel) + '</div>'
          + '<p class="node-sub" title="' + esc(item.sessionId || '') + '">'
          + esc(shortId(item.sessionId) || 'no session') + '</p>'
          + '<div class="node-chips">'
          + '<span><i>flows</i>' + esc(item.flows) + '</span>'
          + '<span><i>tcp</i>' + esc(item.activeTcp) + '</span>'
          + '<span><i>udp</i>' + esc(item.activeUdp) + '</span>'
          + '<span><i>open</i>' + esc(item.opening) + '</span>'
          + '</div>'
          + '<div class="node-bar" aria-hidden="true"><i style="width:'
          + meterPercent(used, budget).toFixed(1) + '%"></i></div>'
          + '<p class="node-foot" title="' + esc(item.eventLoop || '') + '">'
          + esc(shortLoop(item.eventLoop)) + ' · ' + fmtBytes(used) + ' · '
          + num(item.udpPackets) + ' udp</p>';
      }
      setHTML(node, html);
      if (container.children[index] !== node) container.insertBefore(node, container.children[index] || null);
    });

    Object.keys(existing).forEach(function (key) { existing[key].remove(); });
    $('sessions-empty').hidden = items.length > 0;
  }

  function shortId(value) {
    if (!value) return '';
    var text = String(value);
    return text.length > 18 ? text.slice(0, 8) + '…' + text.slice(-6) : text;
  }

  function shortLoop(value) {
    if (!value) return 'event loop —';
    var text = String(value).replace(/\[|\]/g, '');
    var address = text.match(/@([0-9a-f]+)$/i);
    if (address) return 'loop @' + address[1].slice(-8);
    return text.length > 26 ? '…' + text.slice(-25) : text;
  }

  /* ---------------- signals ---------------- */

  function renderSignals(snapshot) {
    var signals = snapshot.signals || [];
    setText($('signals-count'), String(signals.length));
    var container = $('signals');
    var existing = {};
    Array.prototype.forEach.call(container.children, function (row) { existing[row.dataset.key] = row; });

    signals.forEach(function (signal, index) {
      var key = signal.key;
      var row = existing[key];
      if (row) delete existing[key];
      else {
        row = document.createElement('li');
        row.dataset.key = key;
      }
      var sev = /^(error\.|login\.reject\.|flow\.reject\.)/.test(key) ? 'bad'
        : /^(udp\.drop\.|tcp\.pause|open\.error\.)/.test(key) ? 'warn' : 'info';
      row.className = 'signal sev-' + sev;
      setHTML(row, '<span class="signal-key">' + esc(key) + '</span>'
        + '<span class="signal-count">' + fmtCount(signal.count) + '</span>');
      if (container.children[index] !== row) container.insertBefore(row, container.children[index] || null);
    });

    Object.keys(existing).forEach(function (key) { existing[key].remove(); });
    $('signals-empty').hidden = signals.length > 0;
  }

  /* ---------------- chart ---------------- */

  var chart = {
    canvas: null,
    ctx: null,
    width: 0,
    height: 0,
    dpr: 1
  };

  function initChart() {
    chart.canvas = $('chart');
    chart.ctx = chart.canvas.getContext('2d');
    resizeChart();
    if (typeof ResizeObserver === 'function') {
      new ResizeObserver(function () { resizeChart(); drawChart(); }).observe($('plot-wrap'));
    } else {
      window.addEventListener('resize', function () { resizeChart(); drawChart(); });
    }
    bindChartPointer();
    $('table-toggle').addEventListener('click', function () {
      var button = $('table-toggle');
      var open = button.getAttribute('aria-expanded') !== 'true';
      button.setAttribute('aria-expanded', String(open));
      $('chart-table-wrap').hidden = !open;
      if (open) renderChartTable();
    });
  }

  function resizeChart() {
    if (!chart.canvas) return;
    var rect = $('plot-wrap').getBoundingClientRect();
    var dpr = Math.min(2.5, window.devicePixelRatio || 1);
    var width = Math.max(240, Math.floor(rect.width));
    var height = Math.max(160, Math.floor(rect.height));
    if (chart.width === width && chart.height === height && chart.dpr === dpr) return;
    chart.width = width;
    chart.height = height;
    chart.dpr = dpr;
    chart.canvas.width = Math.round(width * dpr);
    chart.canvas.height = Math.round(height * dpr);
    chart.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  }

  function drawSoon() {
    if (state.drawing) return;
    state.drawing = true;
    requestAnimationFrame(function () {
      state.drawing = false;
      drawChart();
    });
  }

  function niceMax(value) {
    var n = Math.max(1024, value);
    var power = Math.pow(10, Math.floor(Math.log10(n)));
    var scaled = n / power;
    var step = scaled <= 1 ? 1 : scaled <= 2 ? 2 : scaled <= 5 ? 5 : 10;
    return step * power;
  }

  function drawChart() {
    var ctx = chart.ctx;
    var width = chart.width;
    var height = chart.height;
    if (!ctx || !width || !height) return;

    var pad = { left: 8, right: 8, top: 18, bottom: 24 };
    var plotW = width - pad.left - pad.right;
    var plotH = height - pad.top - pad.bottom;
    var baseline = pad.top + plotH;

    ctx.clearRect(0, 0, width, height);

    var visible = visibleSamples();
    var now = visible.length ? visible[visible.length - 1].t : Date.now();
    var maxRate = 0;
    visible.forEach(function (sample) {
      maxRate = Math.max(maxRate, sample.tcp, sample.udp);
    });
    var ceiling = niceMax(maxRate * 1.12);

    function xOf(t) {
      return pad.left + plotW - Math.max(0, Math.min(1, (now - t) / WINDOW_MS)) * plotW;
    }

    function yOf(v) {
      return pad.top + plotH - Math.max(0, Math.min(1, v / ceiling)) * plotH;
    }

    ctx.font = '9px "Cascadia Code", Consolas, monospace';
    ctx.textBaseline = 'middle';

    for (var line = 0; line <= 3; line++) {
      var y = pad.top + (plotH * line) / 3;
      ctx.beginPath();
      ctx.moveTo(pad.left, Math.round(y) + 0.5);
      ctx.lineTo(pad.left + plotW, Math.round(y) + 0.5);
      ctx.strokeStyle = line === 3 ? COLORS.line : 'rgba(27,42,55,.55)';
      ctx.lineWidth = 1;
      ctx.stroke();
      var labelValue = ceiling * (1 - line / 3);
      ctx.fillStyle = COLORS.faint;
      ctx.textAlign = 'left';
      ctx.fillText(fmtRate(labelValue), pad.left + 2, Math.max(8, y - 7));
    }

    ctx.fillStyle = COLORS.faint;
    ctx.textAlign = 'left';
    ctx.fillText('−60s', pad.left + 2, height - 9);
    ctx.textAlign = 'center';
    ctx.fillText('−30s', pad.left + plotW / 2, height - 9);
    ctx.textAlign = 'right';
    ctx.fillText('now', pad.left + plotW, height - 9);

    if (visible.length === 0) {
      ctx.fillStyle = COLORS.faint;
      ctx.textAlign = 'center';
      ctx.font = '10px "Cascadia Code", Consolas, monospace';
      ctx.fillText('AWAITING TELEMETRY', pad.left + plotW / 2, pad.top + plotH / 2);
      return;
    }

    if (maxRate <= 0) {
      ctx.fillStyle = 'rgba(91,113,130,.55)';
      ctx.textAlign = 'center';
      ctx.font = '10px "Cascadia Code", Consolas, monospace';
      ctx.fillText('NO TRAFFIC YET', pad.left + plotW / 2, pad.top + plotH / 2);
    }

    function traceFill(key, color) {
      ctx.beginPath();
      ctx.moveTo(xOf(visible[0].t), baseline);
      visible.forEach(function (sample, index) {
        var px = xOf(sample.t);
        var py = yOf(sample[key]);
        if (index === 0) {
          ctx.lineTo(px, py);
        } else {
          var previous = visible[index - 1];
          var mid = (xOf(previous.t) + px) / 2;
          ctx.bezierCurveTo(mid, yOf(previous[key]), mid, py, px, py);
        }
      });
      ctx.lineTo(xOf(visible[visible.length - 1].t), baseline);
      ctx.closePath();
      var gradient = ctx.createLinearGradient(0, pad.top, 0, baseline);
      gradient.addColorStop(0, hexAlpha(color, 0.22));
      gradient.addColorStop(1, hexAlpha(color, 0.012));
      ctx.fillStyle = gradient;
      ctx.fill();
    }

    function traceLine(key, color) {
      ctx.beginPath();
      visible.forEach(function (sample, index) {
        var px = xOf(sample.t);
        var py = yOf(sample[key]);
        if (index === 0) {
          ctx.moveTo(px, py);
        } else {
          var previous = visible[index - 1];
          var mid = (xOf(previous.t) + px) / 2;
          ctx.bezierCurveTo(mid, yOf(previous[key]), mid, py, px, py);
        }
      });
      ctx.strokeStyle = color;
      ctx.lineWidth = 2;
      ctx.lineJoin = 'round';
      ctx.lineCap = 'round';
      ctx.stroke();
    }

    traceFill('udp', COLORS.orange);
    traceFill('tcp', COLORS.blue);
    traceLine('udp', COLORS.orange);
    traceLine('tcp', COLORS.blue);

    var last = visible[visible.length - 1];
    [[last.udp, COLORS.orange], [last.tcp, COLORS.blue]].forEach(function (pair) {
      ctx.beginPath();
      ctx.arc(xOf(last.t), yOf(pair[0]), 3.5, 0, Math.PI * 2);
      ctx.fillStyle = pair[1];
      ctx.fill();
      ctx.strokeStyle = COLORS.surface;
      ctx.lineWidth = 2;
      ctx.stroke();
    });

    if (state.hover >= 0 && state.hover < visible.length) {
      var point = visible[state.hover];
      var px = xOf(point.t);
      ctx.beginPath();
      ctx.moveTo(px, pad.top);
      ctx.lineTo(px, baseline);
      ctx.strokeStyle = 'rgba(232,242,246,.18)';
      ctx.lineWidth = 1;
      ctx.stroke();
      [[point.udp, COLORS.orange], [point.tcp, COLORS.blue]].forEach(function (pair) {
        ctx.beginPath();
        ctx.arc(px, yOf(pair[0]), 3.5, 0, Math.PI * 2);
        ctx.fillStyle = pair[1];
        ctx.fill();
        ctx.strokeStyle = COLORS.surface;
        ctx.lineWidth = 2;
        ctx.stroke();
      });
    }
  }

  function hexAlpha(hex, alpha) {
    var value = String(hex).replace('#', '');
    if (value.length === 3) value = value.split('').map(function (c) { return c + c; }).join('');
    var r = parseInt(value.slice(0, 2), 16);
    var g = parseInt(value.slice(2, 4), 16);
    var b = parseInt(value.slice(4, 6), 16);
    return 'rgba(' + r + ',' + g + ',' + b + ',' + alpha + ')';
  }

  function bindChartPointer() {
    var canvas = chart.canvas;
    canvas.addEventListener('pointermove', function (event) {
      var rect = canvas.getBoundingClientRect();
      var visible = visibleSamples();
      if (!visible.length) return;
      var pad = 8;
      var plotW = chart.width - pad * 2;
      var now = visible[visible.length - 1].t;
      var px = event.clientX - rect.left;
      var offset = Math.max(0, Math.min(1, (pad + plotW - px) / plotW));
      var target = now - offset * WINDOW_MS;
      var best = 0;
      var distance = Infinity;
      visible.forEach(function (sample, index) {
        var d = Math.abs(sample.t - target);
        if (d < distance) { distance = d; best = index; }
      });
      state.hover = best;
      showTooltip(visible[best], px);
      drawChart();
    });

    canvas.addEventListener('pointerleave', function () {
      state.hover = -1;
      $('chart-tooltip').hidden = true;
      drawChart();
    });

    canvas.addEventListener('keydown', function (event) {
      var visible = visibleSamples();
      if (!visible.length) return;
      if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
        event.preventDefault();
        if (state.hover < 0) state.hover = visible.length - 1;
        state.hover = Math.max(0, Math.min(visible.length - 1,
          state.hover + (event.key === 'ArrowLeft' ? -1 : 1)));
        var point = visible[state.hover];
        var pad = 8;
        var plotW = chart.width - pad * 2;
        var x = pad + plotW - ((visible[visible.length - 1].t - point.t) / WINDOW_MS) * plotW;
        showTooltip(point, x);
        drawChart();
      } else if (event.key === 'Escape') {
        state.hover = -1;
        $('chart-tooltip').hidden = true;
        drawChart();
      }
    });
  }

  function showTooltip(point, x) {
    var tooltip = $('chart-tooltip');
    tooltip.hidden = false;
    tooltip.innerHTML = '<span class="t-tcp">TCP</span> <b>' + fmtRate(point.tcp) + '</b><br>'
      + '<span class="t-udp">UDP</span> <b>' + fmtRate(point.udp) + '</b><br>'
      + '<span>' + clock(point.t) + ' · Σ ' + fmtRate(point.tcp + point.udp) + '</span>';
    var width = chart.width;
    tooltip.style.left = (x > width - 170 ? Math.max(8, x - 164) : Math.min(width - 150, x + 12)) + 'px';
    tooltip.style.top = (state.hover < 6 ? 34 : 14) + 'px';
  }

  function renderChartTable() {
    var wrap = $('chart-table-wrap');
    if (wrap.hidden) return;
    var rows = state.samples.slice(-12).reverse();
    $('chart-table-body').innerHTML = rows.map(function (sample) {
      return '<tr><td>' + clock(sample.t) + '</td><td>' + fmtRate(sample.tcp) + '</td><td>'
        + fmtRate(sample.udp) + '</td><td>' + fmtRate(sample.tcp + sample.udp) + '</td></tr>';
    }).join('');
  }

  function renderChartSummary() {
    setText($('legend-tcp'), fmtRate(state.rates.tcp));
    setText($('legend-udp'), fmtRate(state.rates.udp));
    setText($('chart-total'), fmtRate(state.rates.tcp + state.rates.udp));
  }

  function visibleSamples() {
    var samples = state.samples.slice(-MAX_SAMPLES);
    if (!samples.length) return [];
    var now = samples[samples.length - 1].t;
    return samples.filter(function (sample) { return now - sample.t <= WINDOW_MS + 1000; });
  }

  /* ---------------- clock ---------------- */

  function tick() {
    if (!state.snapshot) return;
    var age = state.lastSampleAt ? Math.max(0, (Date.now() - state.lastSampleAt) / 1000) : 0;
    var snapshot = state.snapshot;
    if (snapshot.role === 'client') {
      var client = snapshot.client || {};
      var totals = client.totals || {};
      setText($('ribbon-meta'), (client.clientId || 'client') + ' → ' + (client.endpoint || '—')
        + ' · sampled ' + age.toFixed(1) + 's ago');
    } else {
      var server = snapshot.server || {};
      setText($('ribbon-meta'), (server.listen || '—') + ' · sampled ' + age.toFixed(1) + 's ago');
    }
    setText($('kv-uptime'), fmtDuration(num(snapshot.uptimeMillis) + age * 1000));
    setText($('kv-panel'), num(snapshot.refreshMillis) + ' ms · ' + modeLabel());
    setText($('footer-right'), clock() + ' local · ' + modeLabel() + ' · '
      + num(snapshot.refreshMillis) + ' ms refresh');
    renderChartSummary();
  }

  /* ---------------- boot ---------------- */

  function boot() {
    readColors();
    initChart();
    setMode('boot');
    setText($('footer-left'), 'PORT TUNNEL · OBSERVATORY');
    setText($('footer-right'), 'connecting…');
    renderChartSummary();

    document.addEventListener('visibilitychange', function () {
      if (!document.hidden) drawSoon();
    });

    setInterval(tick, 1000);
    tick();
    if (FORCE_POLL) {
      setMode('poll');
      startPolling();
    } else {
      poll();
      connectStream();
    }
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot);
  else boot();
})();
