/* PB9 live and retained GPU comparisons. No provider requests or independent timers. */
(function (global) {
  'use strict';
  const panels = new WeakMap();
  const finite = Number.isFinite;
  const num = (n, digits = 1) => finite(n) ? n.toLocaleString(undefined, {maximumFractionDigits: digits}) : '—';
  const usd = n => finite(n) ? '$' + n.toFixed(4) : '—';
  const pct = n => finite(n) ? (n > 0 ? '+' : '') + num(n) + '%' : '—';
  const duration = s => finite(s) ? Math.floor(s / 3600) + 'h ' + Math.floor(s % 3600 / 60) + 'm' : '—';
  const delta = (value, base) => finite(value) && base > 0 ? 100 * (value / base - 1) : null;
  const columns = [
    ['gpu','GPU',String,'GPU model and host machine ID. Choose a reference within the same workload.'],
    ['price','USD/h',usd,'Hourly rental price before transfer fees.'],
    ['rate','Avg/min',num,'Completed candidates divided by combined runtime of finished blocks.'],
    ['last','Last/min',num,'Completed candidates per minute in the last finished block.'],
    ['cost','USD/1k',usd,'Compute price per 1,000 completed candidates at the measured rate.'],
    ['batch','Batch',num,'Actual candidate count in the latest GPU replay. A cohort can span several replays.'],
    ['count','Blocks',num,'Finished nonempty optimizer blocks included in the average.'],
    ['valid','Valid / checked',num,'Completed evaluations that met all configured limits without liquidation / all evaluations in the last verified snapshot. Includes dominated and repeated results. May lag Completed.'],
    ['tune','Last PB9 event',String,'Latest GPU auto-tuning decision or trial across scenarios. Until then, the last reported replay or finished generation is shown. Replay progress covers one replay only.'],
    ['variation','Variation %',v=>num(v,2)+'%','PBGui measurement. Largest deviation from the mean rate of the last three finished blocks at the current batch size.'],
    ['trend','History',null,'Last 24 finished blocks. Hover or focus a bar for size, time and candidates per minute.'],
    ['target','Trial batch',num,'Batch size from the last event when PB9 reports a trial.'],
    ['gain','Batch gain',pct,'First block at this size compared with the last block at the previous size.'],
    ['eff','Cand/USD',v=>num(v,0),'Estimated completed candidates per compute dollar.'],
    ['billed','Billed USD',usd,'Last available Vast charge for the entire instance, possibly shared by several jobs. May lag.'],
    ['effective','Effective USD/1k',usd,'Estimated job compute from worker setup, including upload and idle time, plus transfer charges per 1,000 finished candidates.'],
    ['gpuLoad','GPU %',num,'Latest GPU utilization sample in percent.'],
    ['vram','VRAM GiB',String,'Used / total GPU memory.'],
    ['power','Power W',String,'GPU draw / power limit in watts.'],
    ['limit','Power Limit',String,'Configured watts / NVIDIA model reference, or board default when marked *.'],
    ['limitPct','Power Limit %',v=>num(v)+'%','Power budget relative to the reference. This is not a speed estimate.'],
    ['avgPower','Average Power',v=>num(v)+' W','Mean sampled power draw during optimization.'],
    ['peakPower','Peak Power',v=>num(v)+' W','Highest observed power draw between samples may be higher.'],
    ['gpuClock','GPU Clock',v=>num(v,0)+' MHz','Mean sampled graphics clock during optimization.'],
    ['memClock','Memory Clock',v=>num(v,0)+' MHz','Mean sampled memory clock during optimization.'],
    ['temp','Temperature',v=>num(v)+' °C','Last measured GPU temperature.'],
    ['throttle','Throttling',String,'Power or thermal clock reductions reported by NVIDIA during sampled optimization intervals.'],
    ['runtime','Runtime',duration,'Elapsed optimizer time.'],
    ['remaining','Remaining',duration,'Time to the rental deadline.'],
    ['done','Completed',num,'Latest completed candidate counter, including any partial block.'],
    ['machine','Machine ID',num,'Vast host identifier.'],
    ['started','Started',v=>finite(v)?new Date(v*1000).toLocaleString():'—','Optimizer start time.']
  ];
  const differences = [
    ['speedDelta','Speed Δ',pct,'Throughput change versus the reference.'],
    ['priceDelta','Price Δ',pct,'Hourly price change versus the reference.'],
    ['effDelta','Value Δ',pct,'Candidates per dollar change versus the reference.']
  ];
  function node(parent, tag, text, cls) {
    const el = document.createElement(tag);
    if (cls) el.className = cls;
    if (text != null) el.textContent = text;
    parent.appendChild(el);
    return el;
  }
  function button(parent, text, action) {
    const b = node(parent, 'button', text, 'act-btn');
    b.type = 'button';
    b.addEventListener('click', action);
    return b;
  }
  function referencePower(gpu, metrics) {
    // NVIDIA desktop specifications. Never guess a desktop value for mobile variants.
    const model = String(gpu).toUpperCase().replace(/^(?:NVIDIA )?(?:GEFORCE )?/, '').trim();
    const gib = Math.round(metrics.vram_total_bytes / 2**30);
    const spec = new Map([['RTX 3060',170],['RTX 3090',350],['RTX 5060 TI',180],['RTX 5080',360],
      ['RTX 4060 TI',gib === 16 ? 165 : gib === 8 ? 160 : null]]).get(model);
    return {watts:spec || metrics.gpu_default_watts, board:!spec};
  }
  function throttleStatus(summary) {
    const flags = [summary.sw_power_cap,summary.hw_power_brake_slowdown,
      summary.sw_thermal_slowdown,summary.hw_thermal_slowdown];
    const reasons = [];
    if (flags[0] || flags[1]) reasons.push('Power');
    if (flags[2] || flags[3]) reasons.push('Thermal');
    return reasons.join(' + ') || (flags.every(v=>v===false) ? 'None observed' : null);
  }
  function rateVariation(blocks, batch) {
    const recent = blocks.slice(-3);
    if (recent.length < 3 || !(batch > 0) ||
        recent.some(b=>b.size !== batch || !finite(b.rate) || b.rate < 0)) return null;
    const mean = recent.reduce((sum,b)=>sum+b.rate,0)/3;
    return mean > 0 ? Math.max(...recent.map(b=>Math.abs(b.rate-mean))) * 100 / mean : null;
  }
  const eventLabels = new Map([['trial','Trial'],['accepted','Accepted'],['retained','Retained'],['plateau','Plateau']]);
  function eventText(event, comparison, replay, block) {
    if (event) return event + (finite(comparison.target) ? ' ' + num(comparison.target) : '');
    if (finite(replay?.id) && finite(replay.percent) && !(block?.at > replay.sampled_at)) {
      return 'Replay ' + num(replay.id) + ' · ' + num(replay.percent) + '%';
    }
    return finite(block?.generation) ? 'Gen ' + num(block.generation) + ' complete' : null;
  }
  function model({job = {}, rental = {}}, history, now) {
    const t = job.throughput || {}, c = t.comparison || {}, blocks = c.blocks || [];
    const offer = job.rental?.offer || job.hardware || {};
    const price = offer.price_hour_usd ?? rental.price_hour_usd;
    const rate = c.completed > 0 ? t.exact_per_minute : null;
    const eff = price > 0 && rate > 0 ? 60 * rate / price : null;
    const cost = eff ? 1000 / eff : null;
    const estimate = job.cost_estimate?.total_usd;
    const end = history ? (job.ended_at || job.captured_at) : now;
    const metrics = job.runtime_metrics || {};
    const gpu = offer.gpu_name || rental.gpu_name || 'GPU';
    const summary = job.gpu_summary || {};
    const ref = referencePower(gpu,metrics);
    const limit = metrics.gpu_power_limit_watts;
    const fresh = history || (metrics.available !== false && finite(metrics.sampled_at) && now - metrics.sampled_at <= 90);
    const pair = (used, limit, scale) => fresh && finite(used) ?
      num(used / scale) + ' / ' + (finite(limit) ? num(limit / scale) : '—') : '—';
    const last = Math.max(t.sampled_at || 0, t.replay?.sampled_at || 0, c.last_at || 0, job.started_at || 0);
    const stale = !history && (rental.provider_status === 'offline' ||
      (job.status === 'running' && last > 0 && now - last > 300));
    const id = job.id || rental.id;
    const event = eventLabels.get(c.tuning);
    const {valid,checked} = job.valid_results || {};
    const verifiedCount = Number.isSafeInteger(checked) && checked > 0 &&
      Number.isSafeInteger(valid) && valid >= 0 && valid <= checked;
    return {id, group:c.workload || ('unknown-' + id), verified:!!c.workload,
      name:job.config_name || job.status || 'Waiting for job',
      gpu, machine:offer.machine_id ?? rental.host_machine_id,
      price, rate, cost, eff, last:blocks.at(-1)?.rate, blocks, trend:blocks.length,
      batch:c.batch, count:t.finished_blocks, variation:rateVariation(blocks,c.batch),
      valid:verifiedCount ? valid : null, checked,
      tune:eventText(event,c,t.replay,blocks.at(-1)),
      event,
      gain:c.gain, target:c.tuning === 'trial' ? c.target : null,
      billed:job.instance_cost_usd ?? rental.billing?.amount_usd,
      effective:finite(estimate) && c.completed > 0 ? 1000 * estimate / c.completed : null,
      gpuLoad:fresh ? metrics.gpu_percent : null,
      vram:pair(metrics.vram_used_bytes,metrics.vram_total_bytes,2**30),
      limit:limit > 0 ? num(limit)+' / '+num(ref.watts)+' W'+(ref.board && ref.watts ? '*' : '') : null,
      limitPct:limit > 0 && ref.watts > 0 ? 100 * limit / ref.watts : null,
      avgPower:summary.gpu_power_watts, peakPower:summary.peak_watts,
      gpuClock:summary.gpu_clock_mhz, memClock:summary.memory_clock_mhz,
      temp:fresh ? metrics.gpu_temperature_c : null, throttle:throttleStatus(summary),
      board:ref.board, samples:summary.gpu_power_watts_count,
      power:pair(metrics.gpu_power_watts,metrics.gpu_power_limit_watts,1),
      started:job.started_at, runtime:finite(job.started_at) ? Math.max(0,end-job.started_at) : null,
      remaining:!history && finite(rental.deadline) ? Math.max(0,rental.deadline-now) : null,
      done:job.exact_completed ?? c.completed, stale};
  }
  function chart(cell, row) {
    if (!row.blocks.length) { cell.textContent = '—'; return; }
    const chart = node(cell,'span',null,'gc-chart');
    const peak = Math.max(1,...row.blocks.map(b=>b.rate));
    for (const block of row.blocks) {
      const bar = node(chart,'span');
      bar.style.height = Math.max(5,Math.round(block.rate/peak*100)) + '%';
      bar.tabIndex = 0;
      bar.dataset.focus = row.id + '-g' + block.generation;
      bar.title = 'Gen ' + block.generation + ' · ' + num(block.size) + ' candidates · ' +
        num(block.seconds) + 's · ' + num(block.rate) + '/min';
      bar.setAttribute('aria-label',bar.title);
    }
  }
  function create(host, history) {
    const key = 'pbgui.pb9.gpu-compare.' + (history ? 'history' : 'queue');
    let saved = {};
    try { saved = JSON.parse(localStorage.getItem(key) || '{}') || {}; } catch { /* Private browsing. */ }
    const available = columns.filter(([id])=>!history || id !== 'remaining');
    const enabled = new Set(Array.isArray(saved.columns) ? saved.columns : columns.slice(0,11).map(c=>c[0]));
    if (!saved.hasValidColumn) enabled.add('valid');
    if (enabled.delete('status')) {
      enabled.add('tune');
      enabled.add('variation');
    }
    if (saved.sort === 'status') saved.sort = 'tune';
    enabled.add('gpu');
    if (history && !Array.isArray(saved.columns)) enabled.add('started');
    let entries = [], sort = saved.sort || 'cost', desc = saved.desc === true;
    let reference = Array.isArray(saved.refs) ? saved.refs : [];
    let expanded = typeof saved.open === 'boolean' ? saved.open : null;
    const root = node(host,'details',null,'gc-panel');
    const summary = node(root,'summary');
    const controls = node(root,'div',null,'gc-controls');
    const choices = node(controls,'details');
    node(choices,'summary','Columns');
    const options = node(choices,'div',null,'gc-options');
    const content = node(root,'div');
    function save() {
      try { localStorage.setItem(key,JSON.stringify({columns:[...enabled],hasValidColumn:true,sort,desc,refs:reference.slice(-100),open:expanded})); }
      catch { /* Storage may be disabled. The current panel still works. */ }
    }
    root.addEventListener('toggle',()=>{
      if (root.open !== (expanded ?? (!history && entries.length > 1))) { expanded = root.open; save(); }
    });
    for (const [id,label,,tip] of available.slice(1)) {
      const wrap = node(options,'label');
      const check = node(wrap,'input'); check.type='checkbox'; check.checked=enabled.has(id);
      wrap.append(' ' + label); wrap.title=tip;
      check.addEventListener('change',()=>{
        if (check.checked) enabled.add(id); else enabled.delete(id);
        if (!enabled.has(sort)) { sort='gpu'; desc=false; }
        save(); draw();
      });
    }
    function draw() {
      const {scrollLeft,scrollTop} = content.querySelector('.gc-scroll') || {};
      const focused = content.contains(document.activeElement) ? document.activeElement.dataset.focus : null;
      content.replaceChildren();
      const groups = new Map();
      for (const row of entries) {
        if (!groups.has(row.group)) groups.set(row.group,[]);
        groups.get(row.group).push({...row});
      }
      const total = entries.every(r=>finite(r.price)) ? entries.reduce((s,r)=>s+r.price,0) : null;
      summary.textContent = 'GPU Performance Comparison · ' + entries.length + (history ? ' recorded runs on this page' :
        ' rentals · ' + usd(total) + '/h total');
      const fields = available.filter(([id])=>enabled.has(id));
      if (entries.some(r=>reference.includes(r.id))) fields.splice(1,0,...differences);
      const wrap = node(content,'div',null,'gc-scroll');
      wrap.style.gridTemplateColumns = 'repeat(' + fields.length + ', auto)';
      for (const [group, rows] of groups) {
        const ref = rows.find(r=>reference.includes(r.id));
        const eligible = rows.filter(r=>!r.stale && r.rate > 0 && r.verified);
        const best = eligible.filter(r=>r.cost>0).sort((a,b)=>a.cost-b.cost)[0];
        const fast = eligible.slice().sort((a,b)=>b.rate-a.rate)[0];
        const heading = node(wrap,'div',null,'gc-heading');
        node(heading,'strong',rows[0].name + ' · ' + (rows[0].verified ? group.slice(0,8) : 'Unverified input'));
        if (eligible.length >= 2) {
          if (best && eligible.filter(r=>r.cost>0).length >= 2) node(heading,'span','Best value · ' + best.gpu + ' · ' + usd(best.cost) + '/1k','gc-best');
          node(heading,'span','Fastest · ' + fast.gpu + ' · ' + num(fast.rate) + '/min','gc-fast');
        } else node(heading,'span',history ? 'No matching measurement on this page' : 'Waiting for two comparable measurements');
        const table = node(wrap,'table'); table.setAttribute('aria-label','GPU comparison ' + rows[0].name);
        const header = node(node(table,'thead'),'tr');
        for (const [id,label,,tip] of fields) {
          const th = node(header,'th'); th.scope='col';
          const b = button(th,label+(sort===id ? (desc?' ↓':' ↑') : ''),()=>{
            desc=sort===id ? !desc : ['rate','last','eff','gain','count','done','valid'].includes(id);
            sort=id; save(); draw();
          });
          b.dataset.focus=group+'-'+id; b.title=tip; b.dataset.tip=tip;
          if (sort===id) th.setAttribute('aria-sort',desc?'descending':'ascending');
        }
        if (ref) rows.forEach(r=>Object.assign(r,{speedDelta:delta(r.rate,ref.rate),
          priceDelta:delta(r.price,ref.price),effDelta:delta(r.eff,ref.eff)}));
        const body = node(table,'tbody');
        const field = fields.some(c=>c[0]===sort) ? sort : 'gpu';
        rows.sort((a,b)=>{
          const x=a[field], y=b[field];
          if (x==null || y==null) return Number(x==null)-Number(y==null);
          return (desc?-1:1)*(typeof x==='number'?x-y:String(x).localeCompare(String(y),undefined,{numeric:true}));
        });
        for (const row of rows) {
          const tr=node(body,'tr');
          for (const [id,,format] of fields) {
            const td=node(tr,'td');
            if (id==='gpu') {
              const b=button(td,row===ref?'★':'☆',()=>{
                reference=reference.filter(id=>!rows.some(r=>r.id===id));
                if (row!==ref) reference.push(row.id);
                save(); draw();
              });
              b.title=row===ref?'Remove reference':'Use as reference';
              b.setAttribute('aria-label',b.title+' · '+row.gpu);
              b.setAttribute('aria-pressed',String(row===ref));
              b.dataset.focus=row.id+'-ref'; b.disabled=!row.verified || rows.length<2;
              td.append(' '+row.gpu);
              if (row.stale) {
                const warning=node(td,'small',' · Stalled','gc-stalled');
                warning.title='Rental offline or no progress for five minutes';
              }
              node(td,'small',' · '+(row.machine ?? row.id?.slice(0,7) ?? '—'));
            } else if (id==='trend') chart(td,row);
            else if (id==='valid' && row.valid !== null) {
              td.textContent = num(row.valid) + ' / ' + num(row.checked);
              if (row.valid > 0) td.className='gc-stable';
            }
            else td.textContent=row[id]==null?'—':format(row[id]);
            if (id==='limitPct' && finite(row.limitPct)) {
              td.className=row.limitPct>=100?'gc-stable':row.limitPct>=85?'gc-testing':'gc-stalled';
              td.title=row.board?'Relative to board default':'Relative to NVIDIA desktop specification';
            }
            if ((id==='avgPower' || id==='peakPower') && row.samples) td.title=num(row.samples)+' power samples';
            if (id==='throttle' && row.throttle && row.throttle!=='None observed') td.className='gc-testing';
            if (id==='tune' && row.event) {
              td.className=row.event==='Trial'?'gc-testing':row.event==='Accepted'?'gc-stable':'gc-warming';
            }
            if (eligible.length>1 && id==='rate' && row===fast) td.className='gc-fast';
            if (eligible.length>1 && id==='cost' && row===best) td.className='gc-best';
          }
        }
      }
      if (scrollLeft) wrap.scrollLeft=scrollLeft;
      if (scrollTop) wrap.scrollTop=scrollTop;
      if (focused) [...content.querySelectorAll('[data-focus]')].find(n=>n.dataset.focus===focused)?.focus({preventScroll:true});
    }
    return data=>{
      entries=data.map(item=>model(item,history,Date.now()/1000));
      host.hidden=!entries.length;
      root.open=expanded ?? (!history && entries.length>1);
      draw();
    };
  }
  global.PBGuiGpuCompare = {render(host,data,history=false) {
    if (!host) return;
    if (!panels.has(host)) panels.set(host,create(host,history));
    panels.get(host)(data);
  }};
})(window);
