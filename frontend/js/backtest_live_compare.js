/* Shared PB7/8/9 Results Compare. Store navigation only, never account figures. */
window.LiveCompare = (function () {
  'use strict';
  let active, generation = 0, resume;
  const key = () => 'pbgui.liveCompare.' + backtestEditorAdapter.version;
  function read() {
    try { return JSON.parse(sessionStorage.getItem(key())) || {}; }
    catch (error) { console.warn('Cannot read Compare preferences', error); return {}; }
  }
  function save(state) {
    try { sessionStorage.setItem(key(), JSON.stringify(state)); }
    catch (error) { console.warn('Cannot save Compare preferences', error); }
  }
  function stop() {
    generation++;
    if (active) active.abort();
    active = null;
    resume = null;
  }
  function close() {
    stop();
    save({...read(), paths: []});
  }
  let restoring = performance.getEntriesByType('navigation')[0]?.type === 'reload';
  function prepare() {
    if (!restoring || currentPanel !== 'results') return;
    const state = read();
    const picker = document.getElementById('results-version-filter');
    if (state.paths?.length && picker && [...picker.options].some(o => o.value === state.version))
      picker.value = state.version;
  }
  function restore(items) {
    if (!restoring || currentPanel !== 'results' || !items.length) return false;
    restoring = false;
    const {paths} = read();
    if (!paths?.length) return false;
    if (!paths.every(path => items.some(item => item.path === path))) {
      toast('A saved comparison result is unavailable in this view.', 'err');
      close();
      return false;
    }
    setSelectedResults(paths);
    _compareResultPaths(paths, items, document.getElementById('compare-chart-area'), 'compare-chart-div');
    return true;
  }
  function daily(be) {
    const values = new Map();
    be.time.forEach((time,i) => {
      const stamp = String(time);
      const day = /[+-]\d\d:?\d\d$/.test(stamp) && Number.isFinite(Date.parse(stamp))
        ? new Date(stamp).toISOString().slice(0,10) : stamp.slice(0,10);
      if (/^\d{4}-\d\d-\d\d$/.test(day) && Number.isFinite(be.balance[i])) values.set(day, be.balance[i]);
    });
    return values;
  }
  function compare(series, normalized) {
    const dates = [...series[0].values.keys()].filter(d => series.every(s => s.values.has(d))).sort();
    if (dates.length < 2) throw Error('At least two shared UTC balance dates are required.');
    const first = dates[0], last = dates.at(-1);
    const elapsed = (Date.parse(last) - Date.parse(first)) / 86400000;
    const base = series[0].values.get(first);
    const rows = series.map(s => {
      const raw = dates.map(d => s.values.get(d));
      let values = raw, net = null, estimated = 0;
      if (s.days) {
        let level = raw[0];
        const adjusted = new Map([[first,level]]);
        for (const day of s.days) {
          if (day.date <= first || day.date > last) continue;
          if (!Number.isFinite(day.return_pct)) throw Error('Missing daily return for '+s.name);
          level *= 1 + day.return_pct/100;
          if (Number.isFinite(day.unexplained_change)) net = (net ?? 0) + day.unexplained_change;
          estimated += Number(!!day.estimated);
          adjusted.set(day.date,level);
        }
        values = dates.map(d => adjusted.get(d));
      }
      if (values.some(v => v <= 0 || !Number.isFinite(v)))
        throw Error('Cannot calculate growth from non-positive balances. Check for account transfers or missing history.');
      let peak = values[0], dd = 0;
      for (const v of values) {
        peak = Math.max(peak,v);
        dd = Math.max(dd,1-v/peak);
      }
      const ratio = values.at(-1)/values[0];
      // Keep full daily histories for plotting. Only statistics use the intersection.
      const x = [...s.values.keys()].sort();
      const y = x.map(day => s.values.get(day));
      if (normalized && s.days) {
        const anchor = x.indexOf(first);
        const factors = new Map(s.days.map(day => [day.date,
          Number.isFinite(day.return_pct) ? 1 + day.return_pct/100 : null]));
        y[anchor] = base;
        for (let i = anchor + 1; i < x.length; i++) {
          const factor = factors.get(x[i]);
          y[i] = factor > 0 && y[i-1] !== null ? y[i-1]*factor : null;
        }
        for (let i = anchor - 1; i >= 0; i--) {
          const factor = factors.get(x[i+1]);
          y[i] = factor > 0 && y[i+1] !== null ? y[i+1]/factor : null;
        }
      } else if (normalized) {
        for (let i = 0; i < y.length; i++) y[i] *= base/values[0];
      }
      return {...s, net, estimated, values, x, y,
        gain:100*(ratio-1), dd:100*dd, growth:100*(Math.pow(ratio,1/elapsed)-1)};
    });
    return {dates,rows,first,last};
  }
  function element(parent,tag,text) {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    parent.append(node);
    return node;
  }
  function table(parent, data, reference) {
    const {dates,rows,first,last} = data;
    element(parent,'div', 'Table only: '+first+' – '+last+' · '+dates.length+' shared UTC closes · Δ vs '+reference.name);
    const wrap = element(parent,'div');
    wrap.style.overflowX = 'auto';
    const grid = element(wrap,'table');
    grid.className = 'tbl';
    const header = element(element(grid,'thead'),'tr');
    for (const title of ['Realized balance','Return','Max DD','Geometric daily return','Δ daily (pp)','Unexplained net','Estimated days'])
      element(header,'th',title);
    const body = element(grid,'tbody');
    for (const r of rows) {
      const tr = element(body,'tr');
      for (const v of [r.name,r.gain.toFixed(2)+'%',r.dd.toFixed(2)+'%',r.growth.toFixed(3)+'%',
                       r===reference ? '—' : (r.growth-reference.growth).toFixed(3),
                       r.net !== null ? r.net.toFixed(2) : '—', r.days ? r.estimated : '—']) element(tr,'td',v);
    }
  }
  function mount(area,chart,items,traces,layout,options) {
    restoring = false;
    const owner = active = new AbortController();
    const signal = owner.signal;
    const base = API_BASE.replace(/\/backtest-v[789]$/, '/dashboard');
    const saved = read();
    // The first result anchors normalization. Only restore this exact ordered comparison.
    const sameResults = Array.isArray(saved.paths) && saved.paths.length === items.length
      && items.every((item, index) => item.path === saved.paths[index]);
    const requested = options?.live_users ?? (sameResults ? saved.users : []);
    const users = new Set(Array.isArray(requested) ? requested.filter(u => typeof u === 'string').slice(0,6) : []);
    const controls = document.createElement('div');
    controls.style.cssText = 'display:flex;align-items:center;flex-wrap:wrap;gap:8px;margin:8px 0';
    const picker = element(controls,'select');
    picker.className = 'sb-input';
    picker.style.width = 'auto';
    picker.setAttribute('aria-label','Live account');
    picker.add(new Option('Live account…',''));
    const chips = element(controls,'span');
    const label = element(controls,'label');
    const normalize = element(label,'input');
    normalize.type = 'checkbox';
    normalize.checked = options?.normalize ?? saved.normalize ?? true;
    label.append(' Normalize to first backtest');
    const status = document.createElement('div');
    status.setAttribute('role','status');
    const summary = document.createElement('div');
    area.prepend(controls,status,summary);
    let pending, timer, backtests, accounts, lastSummary;
    const current = () => !signal.aborted && area.contains(chart) && area.isConnected;
    const conf = _plotlyConf(chart.id);
    const original = () => Plotly.react(chart,traces,layout,conf);
    function cancel() {
      clearTimeout(timer);
      pending?.abort();
    }
    signal.addEventListener('abort',cancel,{once:true});
    async function update() {
      cancel();
      if (!current() || document.hidden || currentPanel !== 'results') return;
      const request = pending = new AbortController();
      const valid = () => current() && !request.signal.aborted;
      try {
        if (!accounts) {
          const response = await fetch(base+'/users',{signal:request.signal});
          if (!response.ok) throw Error('Cannot load dashboard accounts.');
          const list = (await response.json()).users;
          if (!valid()) return;
          if (!Array.isArray(list)) throw Error('Dashboard accounts unavailable.');
          accounts = list;
          picker.length = 1;
          for (const user of accounts) if (user !== 'ALL') picker.add(new Option(user,user));
        }
        if (!users.size) return;
        if (!backtests) backtests = items.map((item,i) => ({
          name:item.label, values:daily(item.be), line:{color:traces[2*i]?.line.color,width:2}
        }));
        if (backtests.some(s => s.values.size < 2)) throw Error('Missing daily backtest balances.');
        const ranges = backtests.map(s => [...s.values.keys()].sort());
        const start = ranges.map(r => r[0]).sort()[0];
        const end = ranges.map(r => r.at(-1)).sort().at(-1);
        if (end <= start) throw Error('Backtests have no shared balance period.');
        const live = await Promise.all([...users].map(async user => {
          const response = await fetch(base+'/compare-live',{method:'POST',signal:request.signal,
            headers:{'Content-Type':'application/json'},body:JSON.stringify({user,start,end})});
          const data = await response.json();
          if (!response.ok) throw Error(user+' · '+(typeof data.detail==='string'?data.detail:'Dashboard history unavailable'));
          return {name:'Live realized · '+user+' · '+data.exchange,warning:data.warning,days:data.days,
            values:new Map(data.days.map(d => [d.date,d.balance])),line:{width:3,dash:'dash'}};
        }));
        if (!valid()) return;
        const data = compare(backtests.concat(live),normalize.checked);
        const reference = data.rows[backtests.length];
        const shared = new Map(data.dates.map((day,i) => [day,i]));
        const lines = data.rows.map(r => ({x:r.x,y:r.y,line:r.line,
          customdata:r.x.map(day => {
            const i = shared.get(day);
            if (!i || Date.parse(day)-Date.parse(data.dates[i-1])!==86400000) return '—';
            const diff = 100*(r.values[i]/r.values[i-1]-reference.values[i]/reference.values[i-1]);
            return diff.toFixed(3)+' pp';
          }),
          hovertemplate:'%{y:,.2f} · Daily Δ vs first live: %{customdata}',
          name:r.name.replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')}));
        const view = {...layout,hovermode:'x unified',uirevision:JSON.stringify([[...users],normalize.checked]),
          yaxis:{...layout.yaxis,title:normalize.checked?'Rebased realized balance':'Realized balance'}};
        view.margin = {...layout.margin,t:_compareLegendLayout(lines,chart.clientWidth).marginTop};
        await Plotly.react(chart,lines,view,conf);
        if (!valid()) return;
        const signature = JSON.stringify(data.rows.map(r => [r.name,r.gain,r.dd,r.growth,r.net,r.estimated,data.first,data.last]));
        if (signature !== lastSummary) {
          summary.replaceChildren();
          table(summary,data,reference);
          lastSummary = signature;
        }
        status.textContent = live.map(s => s.warning).sort((a,b) => b.length-a.length)[0] +
          (normalize.checked ? '' : ' Raw balances include cash movements. Metrics and daily differences remain adjusted.');
      } catch (error) {
        if (!valid()) return;
        status.textContent = 'Live comparison unavailable. Showing backtests only. '+error.message;
        summary.replaceChildren();
        lastSummary = null;
        original();
        accounts = null;
      } finally {
        if (valid()) timer = setTimeout(() => {
          if (current() && area.getClientRects().length) update();
        },60000);
      }
    }
    function changed() {
      save({users:[...users],normalize:normalize.checked,paths:items.map(i=>i.path),version:selectedResultsVersion()});
      lastSummary = null;
      chips.replaceChildren();
      for (const user of users) {
        const button = element(chips,'button',user+' ×');
        button.className = 'btn';
        button.onclick = () => { users.delete(user); changed(); };
      }
      picker.disabled = users.size >= 6;
      normalize.disabled = !users.size;
      summary.replaceChildren();
      status.textContent = users.size ? 'Loading realized balances…' : '';
      if (!users.size && backtests) original();
      update();
    }
    picker.onchange = () => { if (picker.value) users.add(picker.value); picker.value=''; changed(); };
    normalize.onchange = changed;
    resume = visible => visible ? update() : cancel();
    document.addEventListener('visibilitychange',() => document.hidden ? cancel() : update(),{signal});
    window.addEventListener('pagehide',cancel,{signal});
    window.addEventListener('pageshow',e => { if (e.persisted) update(); },{signal});
    changed();
  }
  return {mount,close,prepare,restore,stop,panel:visible => resume?.(visible),get generation(){return generation;}};
})();
