/* Native PB9 fills report inside the shared Backtest results. */
(function() {
  'use strict';
  var viewKey = 'pbgui:backtest:v9:fills-reports';
  var ranges = [['auto', 'Automatic'], ['full', 'Full run'], ['365d', 'Last 365 days'], ['90d', 'Last 90 days'], ['custom', 'Custom dates']];

  function views() {
    try { var value = JSON.parse(sessionStorage.getItem(viewKey) || '[]'); return Array.isArray(value) ? value : []; }
    catch (error) { return []; }
  }
  function remember(path, choice) {
    var next = views().filter(function(item) { return item && item.path !== path; });
    next.push(Object.assign({path: path}, choice));
    try { sessionStorage.setItem(viewKey, JSON.stringify(next.slice(-100))); } catch (error) { /* Optional view state. */ }
  }
  function element(tag, properties, parent) {
    var node = Object.assign(document.createElement(tag), properties || {});
    if (parent) parent.appendChild(node);
    return node;
  }

  /* api: {base, fetch(path, options)} of the result's own Backtest version. */
  function mount(host, result, api) {
    var saved = views().find(function(item) { return item && item.path === result.path; }) || {};
    var generation = 0;
    host.replaceChildren();
    var bar = element('div', {className: 'fills-report-bar'}, host);
    var label = element('label', {textContent: 'Range '}, bar);
    var select = element('select', {className: 'sb-input'}, label);
    ranges.forEach(function(item) { element('option', {value: item[0], textContent: item[1]}, select); });
    select.value = saved.range || 'auto';
    if (!select.value) select.value = 'auto';
    var dates = element('span', {className: 'fills-report-dates'}, bar);
    var start = element('input', {type: 'date', className: 'sb-input', value: saved.start || String(result.start_date || '').slice(0, 10)}, dates);
    start.setAttribute('aria-label', 'Report start date');
    var end = element('input', {type: 'date', className: 'sb-input', value: saved.end || String(result.end_date || '').slice(0, 10)}, dates);
    end.setAttribute('aria-label', 'Report end date');
    var status = element('span', {className: 'fills-report-status'}, bar);
    status.setAttribute('role', 'status');
    var link = element('a', {textContent: 'Open in new tab', target: '_blank', rel: 'noopener', hidden: true}, bar);
    var body = element('div', {}, host);

    function show(message, failed) {
      status.textContent = message;
      status.classList.toggle('is-error', !!failed);
    }
    function current(own) { return own === generation && host.isConnected; }
    function ready(report) {
      var name = (ranges.find(function(item) { return item[0] === report.range; }) || [])[1];
      show(select.value === 'auto' && name ? name : '');
      var url = api.base + '/results/fills-report/' + encodeURIComponent(report.id) + '/view';
      link.href = url;
      link.hidden = false;
      var frame = element('iframe', {className: 'fills-report-frame', title: 'Fills report'});
      frame.setAttribute('sandbox', 'allow-scripts');
      frame.src = url;
      body.replaceChildren(frame);
    }
    function follow(own, report, failures) {
      if (!current(own)) return;
      if (report.status === 'ready') { ready(report); return; }
      if (report.status === 'error') { show(report.detail || 'The fills report could not be created.', true); return; }
      show(report.status === 'queued' ? 'Waiting for another report\u2026' : 'Creating report\u2026');
      setTimeout(function() {
        if (!current(own)) return;
        api.fetch('/results/fills-report/' + encodeURIComponent(report.id)).then(function(next) {
          follow(own, Object.assign({range: report.range}, next), 0);
        }).catch(function(error) {
          if (!current(own)) return;
          /* A missing job means the API restarted; the request is safe to repeat. */
          if (failures >= 5 || error.status === 401) show(error.message, true);
          else if (error.status === 404) load(failures + 1);
          else follow(own, report, failures + 1);
        });
      }, 1000);
    }
    function load(failures) {
      var own = ++generation;
      var request = {path: result.path, range: select.value};
      dates.hidden = select.value !== 'custom';
      link.hidden = true;
      body.replaceChildren();
      if (select.value === 'custom') {
        request.start = start.value;
        request.end = end.value;
      }
      show('Creating report\u2026');
      api.fetch('/results/fills-report', {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(request)
      }).then(function(report) { follow(own, report, failures || 0); })
        .catch(function(error) { if (current(own)) show(error.message, true); });
    }
    function changed() {
      remember(result.path, {range: select.value, start: start.value, end: end.value});
      load();
    }
    [select, start, end].forEach(function(input) { input.addEventListener('change', changed); });
    load();
  }

  window.PBGuiV9FillsReport = {mount: mount};
})();
