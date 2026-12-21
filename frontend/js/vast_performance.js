/* Retained Vast benchmark browsing; in-page controls and local SVG charts. */
(function (global) {
  'use strict';
  function create({request}) {
    const el = id => document.getElementById(id);
    const nativeCandidates = global.OPTIMIZE_VERSION === 'v9';
    if (nativeCandidates) {
      const headers = el('performance-browser')?.querySelectorAll('thead th');
      [[8, 'Screened/min'], [9, 'Completed/min'], [10, 'Screened/min range'],
       [12, 'Completed/USD'], [13, 'Minutes / 1k completed'], [14, 'USD / 1k completed']].forEach(([index, label]) => {
        if (headers?.[index]) {
          headers[index].textContent = label;
          if (index === 13 || index === 14) headers[index].title = 'Projected from measured completed PB9 candidates; excludes startup, transfers and idle time.';
        }
      });
    }
    const events = new AbortController();
    let rows = [], selected = new Map(), offset = 0, total = 0, fingerprint = null;
    let active = false, disposed = false, generation = 0, drag = null, comparing = false, timer = null, loading = false;
    let exporting = false, pendingRefresh = false;
    const stateKey = 'pbgui.vast.history.' + global.OPTIMIZE_VERSION;
    let restoreMode = null;
    try {
      const saved = JSON.parse(sessionStorage.getItem(stateKey) || '{}');
      if (Number.isInteger(saved.offset) && saved.offset >= 0 && saved.offset <= 100000) offset = saved.offset;
      if (/^[a-f0-9]{64}$/.test(saved.fingerprint)) fingerprint = saved.fingerprint;
      if (typeof saved.filter === 'string') el('performance-filter').value = saved.filter.slice(0, 120);
      for (const item of (Array.isArray(saved.selection) ? saved.selection.slice(0,4) : [])) {
        if (/^[a-f0-9]{32}$/.test(item.id)) selected.set(item.id, {id:item.id, fingerprint:item.fingerprint});
      }
      if (['hardware','config'].includes(saved.mode)) restoreMode = saved.mode;
    } catch { /* Storage can be disabled. */ }
    function remember(mode = null) {
      try {
        sessionStorage.setItem(stateKey, JSON.stringify({offset, fingerprint, mode,
          filter:el('performance-filter').value,
          selection:[...selected.values()].map(({id, fingerprint}) => ({id, fingerprint}))}));
      } catch { /* Navigation remains available without storage. */ }
    }
    const colors = ['#4da6ff', '#5eead4', '#fbbf24', '#c084fc'];
    const number = value => Number.isFinite(value) ? value.toLocaleString(undefined, {maximumFractionDigits: 1}) : '—';
    const money = value => Number.isFinite(value) ? value.toFixed(4) : '—';
    const text = (tag, value, parent, className) => {
      const node = document.createElement(tag); node.textContent = value;
      if (className) node.className = className;
      if (parent) parent.appendChild(node);
      return node;
    };
    const on = (id, event, callback) => el(id).addEventListener(event, callback, {signal:events.signal});
    const status = value => { el('performance-status').textContent = value; };
    const comparable = () => selected.size >= 2 && [...selected.values()].every(row =>
      row.fingerprint && row.fingerprint === selected.values().next().value.fingerprint);
    function updateSelection() {
      if (el('performance-comparison').hidden && !restoreMode) remember();
      el('performance-rows').querySelectorAll('tr[data-run]').forEach(row => {
        row.classList.toggle('selected', selected.has(row.dataset.run));
        row.setAttribute('aria-selected', String(selected.has(row.dataset.run)));
      });
      const canExport = !comparing && !exporting && (selected.size === 1 || comparable());
      el('performance-html').disabled = el('performance-csv').disabled = !canExport;
      el('performance-report').disabled = !canExport || selected.size !== 1 || !selected.values().next().value.fingerprint;
      el('performance-compare').disabled = comparing || !comparable();
      el('performance-config-compare').disabled = comparing || selected.size < 2;
      el('performance-view').disabled = comparing || selected.size !== 1;
      el('performance-same').disabled = !selected.size || !selected.values().next().value.fingerprint;
      el('performance-selection').textContent = selected.size + ' selected' +
        (selected.size > 1 && !comparable() ? ' · hardware comparison requires identical verified workloads; use Compare configs for different workloads' : '');
    }
    function visibleRows() {
      const query = el('performance-filter').value.toLowerCase().trim();
      return rows.filter(row => !query || [row.config_name, row.hardware?.gpu_name, row.hardware?.machine_id,
        ...(row.workload?.exchanges || []), ...(row.workload?.coins || [])].join(' ').toLowerCase().includes(query));
    }
    function selectRange(end) {
      if (!drag) return;
      selected = new Map(drag.base);
      const visible = visibleRows();
      visible.slice(Math.min(drag.anchor, end), Math.max(drag.anchor, end) + 1).forEach(row => {
        if (!drag.add) selected.delete(row.id);
        else if (selected.size < 4) selected.set(row.id, row);
      });
      generation++; updateSelection();
    }
    function renderRows() {
      const body = el('performance-rows'); body.replaceChildren();
      if (nativeCandidates) global.PBGuiGpuCompare?.render(el('history-gpu-compare'),
        visibleRows().filter(job => job.throughput?.comparison).map(job => ({
          job:{...job, throughput:{...job.throughput, comparison:{...job.throughput.comparison, workload:job.fingerprint}}}
        })), true);
      visibleRows().forEach((row, index) => {
        const tr = document.createElement('tr'); tr.dataset.run = row.id; tr.tabIndex = 0;
        const w = row.workload || {}, h = row.hardware || {}, s = row.summary || {};
        const rate = row.throughput?.comparison ? row.throughput.exact_per_minute : s.exact_per_minute;
        const efficiency = row.throughput?.comparison ? (rate > 0 && h.price_hour_usd > 0 ? rate * 60 / h.price_hour_usd : null) : s.exact_per_usd;
        const date = row.created_at ? new Date(row.created_at * 1000).toLocaleString() : 'Unknown date';
        const values = [String(row.config_name || row.id) + ' · ' + (row.status || 'unknown') + ' · ' + date,
          (h.gpu_name || 'Unknown GPU') + ' / ' + (h.machine_id ?? '—'),
          row.cpu_allocation_resolved ? number(row.workers) : 'Unverified', number(w.coin_count),
          (w.exchanges || []).join(', ') || '—', number(w.scenario_count), number(w.exported_candles), number(w.estimated_coin_candles),
          number(s.proxy_per_minute), number(rate), number(s.proxy_rate_min) + ' – ' + number(s.proxy_rate_max),
          number(row.startup_to_first_counter_seconds), number(efficiency), number(rate > 0 ? 1000 / rate : null), money(efficiency > 0 ? 1000 / efficiency : null), money(row.cost_estimate?.total_usd), number(row.comparable_host_runs),
          row.fingerprint ? row.fingerprint.slice(0, 12) : 'Unverified'];
        values.forEach((value, column) => {
          const cell = text('td', column ? value : '', tr);
          if (!column) { text('strong', row.config_name || row.id, cell); text('div', (row.status || 'unknown') + ' · ' + date, cell, 'muted'); }
        });
        tr.title = w.reason || 'Select runs to compare identical frozen workloads';
        tr.addEventListener('pointerdown', event => {
          if (event.button !== 0) return;
          event.preventDefault(); tr.focus();
          drag = {anchor:index, base:new Map(selected), add:!selected.has(row.id)}; selectRange(index);
        });
        tr.addEventListener('pointerenter', event => { if (event.buttons === 1) selectRange(index); });
        tr.addEventListener('keydown', event => {
          if (![' ', 'Enter'].includes(event.key)) return;
          event.preventDefault();
          if (selected.has(row.id)) selected.delete(row.id);
          else if (selected.size < 4) selected.set(row.id, row);
          generation++; updateSelection();
        });
        body.appendChild(tr);
      });
      if (!body.children.length) {
        const row = document.createElement('tr'); const cell = text('td', 'No recorded runs match this view.', row);
        cell.colSpan = 18; body.appendChild(row);
      }
      el('performance-count').textContent = total + ' retained runs' + (fingerprint ? ' · identical workload' : '');
      el('performance-prev').disabled = offset === 0;
      el('performance-next').disabled = offset + 100 >= total;
      updateSelection();
    }
    async function refresh() {
      if (exporting || disposed || !active) return;
      if (loading) { generation++; pendingRefresh = true; return; }
      loading = true;
      const current = ++generation;
      if (!rows.length) status('Loading performance history…');
      try {
        const data = await request('/performance?limit=100&offset=' + offset + (fingerprint ? '&fingerprint=' + encodeURIComponent(fingerprint) : ''));
        if (disposed || !active || current !== generation) return;
        rows = data.runs || []; total = data.total || 0;
        if (offset && offset >= total) {
          offset = Math.max(0, Math.floor((total - 1) / 100) * 100);
          pendingRefresh = true; return;
        }
        for (const row of rows) if (selected.has(row.id)) selected.set(row.id, row);
        renderRows(); status('History updates automatically approximately every 60 seconds.');
        if (restoreMode) {
          const mode = restoreMode; restoreMode = null;
          await compare(selected.size === 1, mode);
        }
      } catch (error) { if (!disposed && active && current === generation) status(error.message); }
      finally {
        loading = false;
        if (pendingRefresh) { pendingRefresh = false; if (active && !disposed) void refresh(); }
      }
    }
    function drawChart(hostId, runs, key, title) {
      const host = el(hostId); host.replaceChildren(); text('h3', title, host);
      const legend = text('div', '', host, 'performance-legend');
      const series = runs.map((run, index) => {
        const samples = run.series?.counter || [];
        const base = samples[0]?.sampled_at; const points = [];
        for (let i = 1; i < samples.length; i++) {
          const a = samples[i-1], b = samples[i], dt = b.sampled_at - a.sampled_at;
          if ((a.counter_kind || 'proxy_exact') !== (b.counter_kind || 'proxy_exact')) { points.push(null); continue; }
          const dp = b.proxy_total - a.proxy_total, de = b.exact_total - a.exact_total;
          points.push(dt >= 10 && dp >= 0 && de >= 0 ? {
            x:(b.sampled_at-base)/60, y:60 * (key === 'proxy_total' ? dp : de)/dt, seconds:dt
          } : null);
        }
        const label = (run.hardware?.gpu_name || 'Unknown GPU') + ' · ' + (run.hardware?.machine_id ?? '—') + ' · ' + run.id.slice(0, 8);
        const item = text('button', label, legend); item.type = 'button'; item.style.color = colors[index];
        item.setAttribute('aria-pressed', 'true'); item.title = 'Show or hide this run in the chart';
        return {points, color:colors[index], label, toggle:item};
      });
      const all = series.flatMap(item => item.points.filter(Boolean));
      if (!all.length) { text('p', 'At least two counter samples ten seconds apart are required.', host, 'muted'); return; }
      const maxX = Math.max(1, ...all.map(p => p.x)), maxY = Math.max(1, ...all.map(p => p.y));
      const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
      svg.setAttribute('viewBox', '0 0 960 280'); svg.setAttribute('role', 'img'); svg.setAttribute('aria-label', title);
      host.appendChild(svg);
      const shape = (tag, attributes, label) => {
        const node = document.createElementNS(svg.namespaceURI, tag);
        Object.entries(attributes).forEach(([name, value]) => node.setAttribute(name, String(value)));
        if (label != null) node.textContent = label;
        svg.appendChild(node); return node;
      };
      const x = value => 90 + 840 * value / maxX, y = value => 235 - 210 * value / maxY;
      for (let i=0; i<=4; i++) {
        shape('line', {x1:90, x2:930, y1:y(maxY*i/4), y2:y(maxY*i/4), stroke:'var(--border)'});
        shape('text', {x:82, y:y(maxY*i/4)+4, fill:'var(--text-dim)', 'text-anchor':'end', 'font-size':12}, number(maxY*i/4));
        shape('text', {x:x(maxX*i/4), y:255, fill:'var(--text-dim)', 'text-anchor':'middle', 'font-size':12}, number(maxX*i/4));
      }
      shape('text', {x:510, y:276, fill:'var(--text-dim)', 'text-anchor':'middle', 'font-size':12}, 'Minutes since first recorded counter');
      series.forEach(item => {
        const before = new Set(svg.children);
        let segment = [];
        const flush = () => {
          if (segment.length) shape('polyline', {points:segment.join(' '), fill:'none', stroke:item.color, 'stroke-width':2});
          segment = [];
        };
        item.points.forEach(point => {
          if (!point) { flush(); return; }
          segment.push(x(point.x) + ',' + y(point.y));
          const dot = shape('circle', {cx:x(point.x), cy:y(point.y), r:3, fill:item.color});
          const hint = document.createElementNS(svg.namespaceURI, 'title');
          hint.textContent = item.label + ': ' + number(point.y) + '/min at ' + number(point.x) + ' min; interval ' + number(point.seconds) + 's';
          dot.appendChild(hint);
        }); flush();
        const shapes = [...svg.children].filter(node => !before.has(node));
        item.toggle.addEventListener('click', () => {
          const shown = item.toggle.getAttribute('aria-pressed') !== 'true';
          item.toggle.setAttribute('aria-pressed', String(shown));
          item.toggle.style.opacity = shown ? '1' : '.45';
          shapes.forEach(node => { node.style.display = shown ? '' : 'none'; });
        });
      });
    }
    async function compare(inspect = false, mode = 'hardware') {
      if (comparing) return;
      if (inspect ? selected.size !== 1 : mode === 'config' ? selected.size < 2 : !comparable()) return;
      const current = ++generation;
      comparing = true; updateSelection();
      status('Loading comparison…');
      try {
        const data = await request('/performance/compare', {method:'POST', body:JSON.stringify({ids:[...selected.keys()], mode})});
        if (disposed || !active || current !== generation) return;
        for (const row of data.runs) selected.set(row.id, row);
        const details = el('performance-details'); details.replaceChildren();
        for (const run of data.runs) {
          const card = text('div', '', details, 'optlog-card'), w = run.workload || {}, h = run.hardware || {}, s = run.summary || {};
          text('strong', (run.config_name || run.id) + ' · ' + (h.gpu_name || 'Unknown GPU') + ' · machine ' + (h.machine_id ?? '—'), card);
          const metrics = run.observations || {}, speed = run.throughput || {};
          if (speed.comparison) {
            s.exact_per_minute = speed.exact_per_minute;
            s.exact_per_usd = h.price_hour_usd > 0 ? speed.exact_per_minute * 60 / h.price_hour_usd : null;
          }
          if (w.runtime === 'pb9') {
            text('p', 'Batch ' + number(speed.comparison?.batch) + ' · ' + number(speed.finished_blocks) +
              ' blocks · ' + number(metrics.trials) + ' trials · ' + number(metrics.plateaus) + ' plateaus', card);
            if (metrics.plateau_batches?.length) {
              text('p', 'Batch sizes at plateau · ' + metrics.plateau_batches.map(number).join(' / '), card);
            }
            text('p', 'Sample averages · ' + number(metrics.mhz ?? run.gpu_summary?.gpu_clock_mhz) +
              ' MHz · ' + number(metrics.watts ?? run.gpu_summary?.gpu_power_watts) + ' W · ' + number(metrics.temp) + ' °C', card);
          }
          [number(run.workers) + ' CPU workers · ' + number(h.ram_gb) + ' GB RAM · ' + number(h.vram_gb) + ' GB VRAM',
            number(s.proxy_per_minute) + (w.runtime === 'pb9' ? ' screened/min · ' : ' proxy/min · ') + number(s.exact_per_minute) + (w.runtime === 'pb9' ? ' completed/min' : ' exact/min'),
            'Est. coin candles / full candidate: ' + number(w.estimated_coin_candles),
            (w.runtime === 'pb9' ? 'Per 1,000 completed: ' : 'Per 1,000 exact: ') + number(s.exact_per_minute > 0 ? 1000 / s.exact_per_minute : null) + ' minutes · $' + money(s.exact_per_usd > 0 ? 1000 / s.exact_per_usd : null) + ' compute (measured-rate projection; excludes startup, transfers and idle)',
            'Covered: ' + number(s.covered_seconds) + 's · ' + number(s.samples) + ' counter samples',
            (w.runtime === 'pb9' ? 'Completed/min range: ' : 'Exact/min range: ') + number(s.exact_rate_min) + ' – ' + number(s.exact_rate_max),
            'Cost estimate: $' + money(run.cost_estimate?.compute_usd) + ' compute + $' + money(run.cost_estimate?.transfer_usd) + ' transfer',
            'Coins: ' + (w.coins || []).join(', ') + ' · exchanges: ' + (w.exchanges || []).join(', '),
            'Scenarios: ' + number(w.scenario_count) + ' · timeframe: ' + (w.start_date || '—') + ' → ' + (w.end_date || '—'),
            'Dataset: ' + number(w.exported_candles) + ' exported candles · ' + number(w.exported_symbols) + ' symbol/exchange datasets · ' + (w.resolutions || []).join(', '),
            'Parameters: ' + number(w.parameter_count) + ' · population: ' + number(w.population_size) + ' · seed: ' + (w.seed ?? '—'),
            (w.runtime === 'pb9' ? 'PB9: ' : 'PB8: ') + (w.revision || '—') + ' · outcome: ' + (run.status || '—') + ' / ' + (run.stop_reason || '—')
          ].forEach(value => text('p', value, card, 'muted'));
        }
        const candidates = data.runs.every(run => run.workload?.runtime === 'pb9');
        drawChart('performance-proxy-chart', data.runs, 'proxy_total', candidates ? 'Screened candidates / minute' : 'Proxy evaluations / minute');
        drawChart('performance-exact-chart', data.runs, 'exact_total', candidates ? 'Completed candidates / minute' : 'Exact evaluations / minute');
        el('performance-browser').hidden = true; el('performance-comparison').hidden = false;
        remember(mode); el('performance-back').hidden = false; status(mode === 'config' ? 'Config workload comparison · rates also depend on GPU, CPU allocation, worker version and search settings. This is not an isolated hardware benchmark.' : (data.runs.length > 1 ? 'Identical frozen workload · ' : 'Workload · ') + (data.runs[0].fingerprint || 'Unverified — comparison unavailable'));
      } catch (error) { if (!disposed && active && current === generation) status(error.message); }
      finally { comparing = false; if (!disposed) updateSelection(); }
    }
    function browse() {
      generation++; el('performance-browser').hidden = false; el('performance-comparison').hidden = true;
      el('performance-back').hidden = true; remember();
    }
    async function downloadReport(format, entire = false) {
      if (disposed || !active || exporting || !selected.size) return;
      const ids = [...selected.keys()];
      exporting = true; updateSelection();
      const current = ++generation;
      try {
        const data = await request('/performance/export', {method:'POST',
          body:JSON.stringify({ids, format, entire_workload:entire})});
        if (disposed || !active || current !== generation) return;
        const link = document.createElement('a');
        const type = format === 'html' ? 'text/html' : 'text/csv';
        const url = URL.createObjectURL(new Blob([data.content], {type:type + ';charset=utf-8'}));
        try {
          link.href = url; link.download = 'pbgui-gpu-benchmarks.' + format;
          link.click();
          status('English report exported without account, job or host identifiers.');
        } finally { URL.revokeObjectURL(url); }
      } catch (error) {
        if (!disposed && active && current === generation) status(error.message);
      } finally {
        exporting = false;
        if (!disposed) updateSelection();
      }
    }
    on('performance-html', 'click', () => downloadReport('html'));
    on('performance-report', 'click', () => downloadReport('html', true));
    on('performance-csv', 'click', () => downloadReport('csv'));
    on('performance-filter', 'input', renderRows);
    on('performance-prev', 'click', () => { offset = Math.max(0, offset-100); refresh(); });
    on('performance-next', 'click', () => { offset += 100; refresh(); });
    on('performance-compare', 'click', () => compare());
    on('performance-config-compare', 'click', () => compare(false, 'config'));
    on('performance-view', 'click', () => compare(true));
    on('performance-back', 'click', () => { browse(); refresh(); });
    on('performance-same', 'click', () => {
      fingerprint = selected.values().next().value?.fingerprint || null; offset = 0; browse(); refresh();
    });
    on('performance-clear', 'click', () => {
      selected.clear(); fingerprint = null; offset = 0; el('performance-filter').value = ''; browse(); refresh();
    });
    document.addEventListener('pointerup', () => { drag = null; }, {signal:events.signal});
    return {
      show() {
        active = true;
        if (!timer) timer = setInterval(() => {
          if (active && !document.hidden && el('performance-comparison').hidden) refresh();
        }, 60000);
        if (el('performance-comparison').hidden) refresh();
      },
      hide() { active = false; generation++; drag = null; clearInterval(timer); timer = null; },
      dispose() { disposed = true; active = false; generation++; clearInterval(timer); timer = null; events.abort(); selected.clear(); }
    };
  }
  global.PBGuiVastPerformance = {create};
}(window));
