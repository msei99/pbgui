/* Native content sizing by default, with browser-local manual overrides. */
(() => {
  'use strict';
  if (document.getElementById('pbg-column-style')) return;
  const style = document.createElement('style');
  style.id = 'pbg-column-style';
  style.textContent = `
    :where(th,td):where(:has(> .pbg-column-grip)) { position:relative }
    :is(th,td) > .pbg-column-grip { position:absolute; top:0; right:0; bottom:0; width:9px;
      z-index:3; cursor:col-resize; touch-action:none; user-select:none; outline:none }
    .pbg-column-grip::after { content:""; position:absolute; inset:18% 1px 18% auto;
      width:1px; background:var(--text-dim,#93a4b8); opacity:.36 }
    .pbg-column-grip:is(:hover,:focus-visible,.dragging)::after {
      inset:0 0 0 auto; width:3px; background:var(--accent,#4da6ff); opacity:1 }
    :where(div,section,article,main,form,fieldset):has(> table[data-pbg-columns]) {
      min-width:0; overflow-x:auto }
    table[data-pbg-columns]:not(.pbg-sized):not(.pbg-measuring) {
      table-layout:auto!important; width:max-content!important; min-width:100%!important; max-width:none!important }
    table[data-pbg-columns]:not(.pbg-sized):not(.pbg-measuring) > :is(thead,tbody,tfoot) > tr > :is(th,td) {
      width:auto!important; max-width:2400px!important }
    table.pbg-sized { table-layout:fixed!important; width:var(--pbg-table-width)!important;
      min-width:0!important; max-width:none!important }
    table.pbg-sized > :is(thead,tbody,tfoot) > tr > :is(th,td) {
      box-sizing:border-box; min-width:0!important; max-width:none!important;
      overflow:hidden; text-overflow:ellipsis }
    table.pbg-sized > :is(thead,tbody) > tr > .pbg-width,
    table.pbg-sized > colgroup > col.pbg-width { width:var(--pbg-width)!important }
    table.pbg-sized > tbody > tr > td:has(button,input,select,a,[role=button]) {
      overflow:auto }
    table.pbg-measuring {
      table-layout:auto!important; width:max-content!important; min-width:0!important; max-width:none!important }
    table.pbg-measuring > :is(thead,tbody,tfoot) > tr > :is(th,td),
    table.pbg-measuring > colgroup > col {
      width:auto!important; min-width:0!important; max-width:none!important; white-space:nowrap!important }
    html.pbg-column-drag, html.pbg-column-drag * { cursor:col-resize!important; user-select:none!important }
  `;
  document.head.append(style);
  const MIN = 44, MAX = 2400;
  const states = new WeakMap();
  let drag = null;
  // Keep labels, user data and query parameters out of browser storage.
  function hash(text) {
    let n = 2166136261;
    for (const ch of text) n = Math.imul(n ^ ch.charCodeAt(0), 16777619);
    return (n >>> 0).toString(36);
  }
  const prefix = 'pbgui.columns.v1.' + hash(location.pathname) + '.';
  function tableKey(table) {
    const area = table.parentElement.closest('[id]') || document.body;
    const identity = table.dataset.tableKey || table.id || table.tBodies[0]?.id ||
      [area.id, table.getAttribute('aria-label'), table.classList[0] || '',
       Array.from(area.querySelectorAll('table')).indexOf(table)].join('|');
    return prefix + hash(identity);
  }
  function read(key) {
    try {
      const pairs = JSON.parse(localStorage.getItem(key) || '[]');
      return new Map(pairs.filter(([id,w]) => typeof id === 'string' && Number.isFinite(w) && w >= MIN && w <= MAX));
    } catch { return new Map(); }
  }
  function save(state, id, width) {
    const values = read(state.key);
    if (width == null) values.delete(id);
    else values.set(id, width);
    try {
      if (values.size) localStorage.setItem(state.key, JSON.stringify([...values].slice(-256)));
      else localStorage.removeItem(state.key);
    } catch { /* Layout still works when browser storage is unavailable. */ }
  }
  function natural(state) {
    const {table, cells, cols} = state;
    table.classList.remove('pbg-sized');
    table.style.removeProperty('--pbg-table-width');
    for (const el of [...cells, ...cols]) {
      el.classList.remove('pbg-width');
      el.style.removeProperty('--pbg-width');
    }
  }
  function layout(state, widths) {
    const {table, cells, cols, gap} = state;
    table.classList.add('pbg-sized');
    table.style.setProperty('--pbg-table-width', (widths.reduce((a,b) => a+b, 0) + gap) + 'px');
    widths.forEach((w, i) => {
      if (!w) return;
      for (const el of [cells[i], cols[i]]) {
        if (!el) continue;
        el.classList.add('pbg-width');
        el.style.setProperty('--pbg-width', w + 'px');
      }
      state.grips[i].setAttribute('aria-valuenow', Math.round(w));
    });
  }
  function measure(state) {
    const widths = state.cells.map(cell => cell.getBoundingClientRect().width);
    state.gap = state.table.getBoundingClientRect().width - widths.reduce((a,b) => a+b, 0);
    return widths;
  }
  function restore(state) {
    natural(state);
    const saved = read(state.key);
    if (!state.ids.some(id => saved.has(id))) return;
    const widths = measure(state);
    if (!widths.some(Boolean)) {
      const observer = new ResizeObserver(() => {
        if (!state.table.offsetWidth) return;
        observer.disconnect();
        if (states.get(state.table) === state) restore(state);
      });
      state.observer = observer;
      observer.observe(state.table);
      return;
    }
    layout(state, widths.map((w,i) => w && (saved.get(state.ids[i]) || w)));
  }
  function install(table) {
    if (!table?.isConnected || !table.parentElement) return;
    const row = table.tHead?.rows[table.tHead.rows.length-1] || table.rows[0];
    if (!row || !row.querySelector('th')) return;
    const cells = Array.from(row.cells);
    const previous = states.get(table);
    if (previous && previous.grips.length === cells.length &&
        previous.grips.every((g,i) => g.parentElement === cells[i])) return;
    if (previous) {
      previous.observer?.disconnect();
      previous.grips.forEach(g => g.remove());
      natural(previous);
    }
    const cols = Array.from(table.querySelectorAll(':scope > colgroup > col'));
    const counts = new Map();
    const labels = cells.map(cell => cell.textContent.replace(/[↑↓↕▲▼⇅▴▾]/g,'').trim().replace(/\s+/g,' '));
    const ids = cells.map((cell,i) => {
      const label = cell.dataset.col || cell.dataset.key || cell.dataset.sort || labels[i];
      const count = counts.get(label) || 0;
      counts.set(label,count+1);
      return hash(label + '|' + count);
    });
    const state = {table, key:tableKey(table), cells, ids, cols, grips:[]};
    table.setAttribute('data-pbg-columns','');
    states.set(table,state);
    for (const [i,cell] of cells.entries()) {
      const grip = document.createElement('span');
      grip.className = 'pbg-column-grip';
      grip.tabIndex = 0;
      grip.setAttribute('role','separator');
      grip.setAttribute('aria-orientation','vertical');
      grip.setAttribute('aria-label','Resize ' + (labels[i] || 'column ' + (i+1)));
      grip.setAttribute('aria-valuemin',MIN);
      grip.setAttribute('aria-valuemax',MAX);
      grip.title = 'Drag to resize · Double-click to fit content · Home to reset';
      state.grips.push(grip);
      cell.append(grip);
    }
    restore(state);
    if (drag && drag.key === state.key && !drag.grip.isConnected) {
      const i = ids.indexOf(drag.state.ids[drag.i]);
      if (i < 0) return finish(false);
      const widths = measure(state);
      widths[i] = drag.widths[drag.i];
      Object.assign(drag,{state, i, widths, grip:state.grips[i]});
      drag.grip.classList.add('dragging');
      move(drag.x);
    }
  }
  function change(state, i, widths, value) {
    const next = widths.slice();
    next[i] = Math.max(MIN,Math.min(MAX,Math.round(value)));
    layout(state,next);
    return next[i];
  }
  function fit(state, i) {
    // Measure the native max-content layout synchronously, including fonts,
    // header actions, buttons and padding. Keep every other column as it was.
    const widths = measure(state);
    const table = state.table;
    const sized = table.classList.contains('pbg-sized');
    table.classList.remove('pbg-sized');
    table.classList.add('pbg-measuring');
    let width;
    try {
      width = Math.ceil(state.cells[i].getBoundingClientRect().width);
    } finally {
      table.classList.remove('pbg-measuring');
      table.classList.toggle('pbg-sized', sized);
    }
    if (width) save(state,state.ids[i],change(state,i,widths,width));
  }
  function move(x) {
    drag.x = x;
    if (!drag.state.table.isConnected || states.get(drag.state.table) !== drag.state) return;
    if (x === drag.start && drag.width == null) return;
    drag.width = change(drag.state,drag.i,drag.widths,drag.widths[drag.i]+x-drag.start);
  }
  function finish(commit) {
    if (!drag) return;
    const {state, i, width, grip, pointer} = drag;
    drag = null;
    grip.classList.remove('dragging');
    document.documentElement.classList.remove('pbg-column-drag');
    if (grip.hasPointerCapture(pointer)) grip.releasePointerCapture(pointer);
    if (commit && width) save(state,state.ids[i],width);
    if (!commit || !state.table.isConnected || states.get(state.table) !== state) {
      for (const table of document.querySelectorAll('table')) {
        const current = states.get(table);
        if (current?.key === state.key) restore(current);
      }
    }
  }
  function interact(event) {
    const grip = event.target.closest?.('.pbg-column-grip');
    if (!grip) return;
    const state = states.get(grip.closest('table'));
    const i = state?.grips.indexOf(grip);
    if (!(i >= 0)) return;
    event.stopPropagation();
    if (event.type === 'focusin') {
      grip.setAttribute('aria-valuenow',state.cells[i].offsetWidth);
      return;
    }
    if (event.type === 'keydown' && !['ArrowLeft','ArrowRight','Home','Enter','Escape'].includes(event.key)) return;
    event.preventDefault();
    if (event.type === 'pointerdown' && event.button === 0 && !drag) {
      grip.setPointerCapture(event.pointerId);
      grip.classList.add('dragging');
      document.documentElement.classList.add('pbg-column-drag');
      drag = {state, i, grip, key:state.key, pointer:event.pointerId, start:event.clientX,
              x:event.clientX, widths:measure(state)};
    } else if (event.type === 'dblclick' || event.key === 'Enter') {
      fit(state,i);
    } else if (event.key === 'Home') {
      save(state,state.ids[i],null);
      restore(state);
    } else if (event.key === 'Escape') finish(false);
    else if (event.type === 'keydown') {
      const widths = measure(state);
      const delta = (event.shiftKey ? 1 : 10) * (event.key === 'ArrowRight' ? 1 : -1);
      save(state,state.ids[i],change(state,i,widths,widths[i]+delta));
    }
  }
  for (const type of ['pointerdown','mousedown','click','dblclick','keydown','focusin']) {
    document.addEventListener(type,interact,true);
  }
  document.addEventListener('pointermove', e => { if (e.pointerId === drag?.pointer) move(e.clientX); },true);
  document.addEventListener('pointerup', e => { if (e.pointerId === drag?.pointer) finish(true); },true);
  document.addEventListener('pointercancel', e => { if (e.pointerId === drag?.pointer) finish(false); },true);
  document.addEventListener('keydown', e => {
    if (drag && e.key === 'Escape') {
      e.preventDefault();
      e.stopPropagation();
      finish(false);
    }
  },true);
  window.addEventListener('blur', () => finish(false));
  window.addEventListener('pagehide', () => finish(false));
  // Only inspect new headers, never rescan the full page on a price or body update.
  new MutationObserver(records => {
    const tables = new Set();
    for (const {target,addedNodes} of records) {
      if (target.tagName === 'TH' && !target.querySelector(':scope > .pbg-column-grip')) tables.add(target.closest('table'));
      for (const node of addedNodes) {
        if (node.nodeType !== 1 || node.classList.contains('pbg-column-grip')) continue;
        if (node.matches('table,thead,th')) tables.add(node.closest('table'));
        else if (node.firstElementChild) {
          node.querySelectorAll('table').forEach(t => tables.add(t));
          if (node.querySelector('th')) tables.add(node.closest('table'));
        }
      }
    }
    tables.forEach(install);
  }).observe(document.documentElement,{subtree:true,childList:true});
  document.querySelectorAll('table').forEach(install);
})();
