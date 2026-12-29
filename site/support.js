'use strict';

(() => {
  const container = document.getElementById('trading-groups');
  const status = document.getElementById('trading-status');
  const groups = [
    ['classic', 'Bybit Classic · 90 days', 'Sorted by published 90-day ROI.'],
    ['available_history', 'Binance · available history', 'The 90-day filter includes only the available account history. This portfolio had 58 trading days when checked on 29 December 2026; a full 90-day history is not confirmed here. Listed separately from established histories.'],
    ['pro', 'Bybit Pro · 90 days', 'A separate investment product, with its own participation and redemption rules.'],
  ];
  const platforms = {bybit: 'Bybit', binance: 'Binance', bybit_pro: 'Bybit Pro'};
  const allowedHosts = new Set(['www.bybit.com', 'www.binance.com']);
  let controller;
  let generation = 0;
  let timer;
  let previous = '';
  let snapshot;
  let active = true;
  let loadFailed = false;

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function stale(row) {
    const time = Date.parse(row.verified_at);
    return row.source_status !== 'verified' || !Number.isFinite(time) || Date.now() - time > 48 * 3600000;
  }

  function number(value, percent = false) {
    if (typeof value !== 'number' || !Number.isFinite(value)) return '—';
    return value.toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2}) + (percent ? '%' : '');
  }

  function date(value) {
    const time = new Date(value);
    return Number.isFinite(time.getTime()) ? time.toLocaleString('en-GB', {timeZone: 'UTC', dateStyle: 'medium', timeStyle: 'short'}) + ' UTC' : 'Not available';
  }

  function draw(data) {
    if (data.schema_version !== 1 || !Array.isArray(data.accounts) || data.accounts.length > 100) throw new Error('Invalid snapshot');
    const signature = JSON.stringify(data) + data.accounts.map(stale).join('') + loadFailed;
    if (signature === previous) return;
    // Preserve focused account links when a daily snapshot changes row order.
    const focused = container.contains(document.activeElement) ? document.activeElement.dataset.account : null;
    const fragment = document.createDocumentFragment();
    for (const [key, title, description] of groups) {
      const rows = data.accounts.filter(row => row.group === key);
      rows.sort((a, b) => Number(stale(a)) - Number(stale(b)) ||
        (b.metrics?.roi_pct ?? -Infinity) - (a.metrics?.roi_pct ?? -Infinity) || a.name.localeCompare(b.name));
      if (!rows.length) continue;
      const section = element('section', undefined, 'trading-group');
      section.append(element('h3', title), element('p', description, 'support-note'));
      const scroll = element('div', undefined, 'trading-scroll');
      scroll.tabIndex = 0;
      scroll.setAttribute('role', 'region');
      scroll.setAttribute('aria-label', title + ' performance table');
      const table = element('table');
      const caption = element('caption', title + ' — daily public performance snapshot', 'sr-only');
      const head = element('thead');
      const headings = element('tr');
      for (const label of ['Account', 'Platform', 'ROI · 90-day filter', 'Max. drawdown', 'Last verified']) {
        const cell = element('th', label);
        cell.scope = 'col';
        headings.append(cell);
      }
      head.append(headings);
      const body = element('tbody');
      for (const row of rows) {
        const url = new URL(row.url);
        if (url.protocol !== 'https:' || !allowedHosts.has(url.hostname) || !platforms[row.provider]) throw new Error('Invalid account link');
        const tr = element('tr');
        const name = element('td');
        const link = element('a', row.name + ' ↗');
        link.href = url.href;
        link.dataset.account = row.provider + ':' + row.identifier;
        name.append(link);
        const verified = element('td', date(row.verified_at));
        if (stale(row)) verified.append(element('span', row.metrics ? 'Older data' : 'Data unavailable', 'data-age'));
        tr.append(name, element('td', platforms[row.provider]),
          element('td', number(row.metrics?.roi_pct, true), 'numeric'),
          element('td', number(row.metrics?.drawdown_pct, true), 'numeric'), verified);
        body.append(tr);
      }
      table.append(caption, head, body);
      scroll.append(table);
      section.append(scroll);
      fragment.append(section);
    }
    const positions = Array.from(container.querySelectorAll('.trading-scroll')).map(node => node.scrollLeft);
    container.replaceChildren(fragment);
    Array.from(container.querySelectorAll('.trading-scroll')).forEach((node, index) => { node.scrollLeft = positions[index] || 0; });
    if (focused) Array.from(container.querySelectorAll('a')).find(node => node.dataset.account === focused)?.focus({preventScroll: true});
    const old = data.accounts.filter(stale).length;
    status.textContent = 'Snapshot checked ' + date(data.generated_at) + '. ' + data.accounts.length + ' public accounts.' +
      (old ? ' ' + old + ' with older or unavailable data.' : '') + (loadFailed ? ' The latest update could not be loaded; showing the last loaded snapshot.' : '');
    previous = signature;
  }

  async function update() {
    if (!active || document.hidden) return;
    const request = ++generation;
    controller?.abort();
    const requestController = new AbortController();
    controller = requestController;
    const timeout = setTimeout(() => requestController.abort(), 15000);
    try {
      const response = await fetch('data/trading-performance.json', {cache: 'no-store', signal: requestController.signal});
      if (!response.ok) throw new Error('Snapshot unavailable');
      const data = await response.json();
      if (request !== generation || !active) return;
      loadFailed = false;
      draw(data);
      snapshot = data;
    } catch (error) {
      if (request !== generation || !active) return;
      if (error.name === 'AbortError' && document.hidden) return;
      loadFailed = true;
      if (snapshot) draw(snapshot);
      else status.textContent = 'Performance figures are temporarily unavailable. They will be checked again automatically.';
    } finally {
      clearTimeout(timeout);
    }
  }

  function start() {
    active = true;
    clearInterval(timer);
    timer = setInterval(() => { if (snapshot) draw(snapshot); update(); }, 300000);
    update();
  }
  window.addEventListener('pagehide', () => { active = false; generation++; controller?.abort(); clearInterval(timer); });
  window.addEventListener('pageshow', () => { if (!active) start(); });
  document.addEventListener('visibilitychange', () => { if (!document.hidden && active) update(); });
  start();
})();
