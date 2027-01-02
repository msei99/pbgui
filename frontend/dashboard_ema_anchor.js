// Field order matches trailing_martingale.FIELDS in the isolated replay worker.
const trailingLevels = {
  average:['Average', '#63b3ff'],
  entry_threshold:['Entry threshold', '#86efac'], close_threshold:['Close threshold', '#fda4af'],
  entry_trigger:['Entry trigger', '#4ade80'], close_trigger:['Close trigger', '#fb7185'],
  entry_extreme:['Entry extreme', '#facc15'], close_extreme:['Close extreme', '#facc15'],
  entry_order:['Entry price', '#4ade80'], close_order:['Close price', '#fb7185']
};
const isTrailing = kind => ['trailing_martingale', 'trailing_grid_v7'].includes(kind);
const strategyLabel = kind => kind === 'trailing_grid_v7' ? 'Trailing Grid V7' :
  kind === 'trailing_martingale' ? 'Trailing Martingale' : 'EMA Anchor';

// Recompute across all loaded pages so scrolling does not create page-edge jumps.
// Keep these display estimates out of raw pages, execution targets and live state.
function approximateAnchorBars(data) {
  const settings = data.approximation;
  if (!settings) return data.points;
  const minutes = data.interval_minutes || 1;
  const [a, b] = settings.spans;
  const alphas = [a, b, Math.sqrt(a * b)].map(span =>
    -Math.expm1(minutes * Math.log1p(-2 / (Math.max(1, span) + 1))));
  let averages, previous;
  return data.points.map(bar => {
    if (bar.lower != null) { averages = undefined; previous = undefined; return bar; }
    if (previous == null || bar.time - previous !== minutes * 60) averages = [bar.close, bar.close, bar.close];
    else averages = averages.map((value, i) => value + alphas[i] * (bar.close - value));
    previous = bar.time;
    const lower = Math.min(...averages), upper = Math.max(...averages);
    const estimate = {...bar, lower, upper, approximate:true};
    if (settings.initial_distance != null) {
      const sign = settings.side === 'short' ? -1 : 1;
      const reference = (sign === 1 ? lower : upper) * (1 - sign * settings.initial_distance);
      estimate.approx_entry = sign * Math.floor(Math.min(sign * bar.close, sign * reference) /
        data.step + 1e-9) * data.step;
    }
    return estimate;
  });
}

/* Render inside the chart pane so the overlay follows pan, price scale and fullscreen. */
function anchorOverlay(chart, candles, colors, onVisibleTrades) {
  let bars = [], trades = [], hits = [], minutes = 1, mode, invalidate;
  const band = [];
  let fields, trailing;

  function update(data, display) {
    mode = display;
    trailing = isTrailing(data.strategy);
    fields = trailing ? ['lower', 'upper', ...Object.keys(trailingLevels)]
                      : ['lower', 'upper', 'buy', 'sell', 'inventory_buy', 'inventory_sell'];
    fields.push('approx_entry');
    minutes = data.interval_minutes || 1;
    const indices = new Map();
    bars = data.points.map((bar, index) => {
      indices.set(bar.time, index);
      const path = bar.path || [[minutes - 1, ...fields.map(key => bar[key])]];
      let low = Infinity, high = -Infinity;
      const end = trailing ? (mode === 'Fit price' ? 3 : undefined) : (mode === 'Neutral' ? 5 : 7);
      for (const row of path) {
        for (const value of row.slice(1, end)) {
          if (value != null) { low = Math.min(low, value); high = Math.max(high, value); }
        }
      }
      return {time:bar.time, path, low, high, approximate:!!bar.approximate, tradeMinutes:new Set()};
    });
    trades = (data.fills || []).map(fill => ({...fill, index:indices.get(fill.time)}));
    for (const fill of trades) {
      bars[fill.index]?.tradeMinutes.add(Math.floor((fill.timestamp / 1000 - fill.time) / 60));
    }
    invalidate();
  }

  function draw({context:ctx, mediaSize}) {
    hits = [];
    band.length = 0;
    const scale = chart.timeScale();
    const range = scale.getVisibleLogicalRange();
    if (!range || !bars.length) return onVisibleTrades?.(0, 0);
    const from = Math.max(0, Math.floor(range.from) - 1);
    const to = Math.min(bars.length - 1, Math.ceil(range.to) + 1);
    const x0 = scale.logicalToCoordinate(from);
    const step = scale.logicalToCoordinate(from + 1) - x0;
    const xAt = (index, fraction) => x0 + step * (index - from + fraction - 0.5);
    const yAt = price => candles.priceToCoordinate(price);
    ctx.save();
    ctx.lineJoin = 'round';
    // Use the same coordinates for the shaded envelope, edges and hover lookup.
    // Keep approximation and minute replay in separate segments.
    const segments = [];
    let open = false;
    let approximate;
    for (let i = from; i <= to; i++) {
      if (approximate !== bars[i].approximate) open = false;
      approximate = bars[i].approximate;
      for (const [minute, lower, upper] of bars[i].path) {
        if (lower == null || upper == null) { open = false; continue; }
        const sample = {x:xAt(i, (minute + 1) / minutes), top:yAt(upper), bottom:yAt(lower),
                        time:bars[i].time + minute * 60, lower, upper, approximate, start:!open};
        if (!open) segments.push([]);
        open = true;
        segments.at(-1).push(sample);
        band.push(sample);
      }
    }
    for (const part of segments) {
      ctx.setLineDash(part[0].approximate ? [5, 4] : []);
      ctx.beginPath();
      ctx.moveTo(part[0].x, part[0].top);
      for (const p of part) ctx.lineTo(p.x, p.top);
      for (let i = part.length - 1; i >= 0; i--) ctx.lineTo(part[i].x, part[i].bottom);
      ctx.closePath();
      ctx.fillStyle = colors.lower + (part[0].approximate ? '18' : '38');
      ctx.fill();
      ctx.strokeStyle = colors.lower;
      ctx.lineWidth = 1;
      for (const edge of ['top', 'bottom']) {
        ctx.beginPath();
        ctx.moveTo(part[0].x, part[0][edge]);
        for (const p of part) ctx.lineTo(p.x, p[edge]);
        ctx.stroke();
      }
    }
    for (let k = 2; k < fields.length; k++) {
      const estimate = fields[k] === 'approx_entry';
      if (!trailing && mode === 'Neutral' && k >= 4 && !estimate) continue;
      const neutral = !trailing && (k === 2 || k === 3);
      const dashed = estimate || (trailing ? fields[k].endsWith('_threshold') : neutral && mode !== 'Neutral');
      const extreme = fields[k].endsWith('_extreme');
      ctx.strokeStyle = estimate ? '#4ade80' : trailing ? trailingLevels[fields[k]][1] : colors[fields[k].replace('inventory_', '')] + (dashed ? '99' : 'ff');
      ctx.lineWidth = dashed || extreme ? 1.3 : 1.8;
      ctx.setLineDash(dashed ? [5, 4] : extreme ? [2, 3] : []);
      ctx.beginPath();
      let previousY = null;
      for (let i = from; i <= to; i++) {
        for (const row of bars[i].path) {
          if (row[k+1] == null || (mode === 'Inventory' && neutral && row[5] != null)) {
            previousY = null;
            continue;
          }
          // Connect close samples directly. In a fill minute keep the prior
          // target at its midpoint, then interpolate to the post-fill close.
          const x = xAt(i, (row[0] + 1) / minutes);
          const y = yAt(row[k+1]);
          if (previousY == null) {
            // A grid or triggered order may be present for just one sample.
            if (trailing) ctx.moveTo(x - Math.max(2, step / minutes / 2), y);
            else ctx.moveTo(x, y);
            if (trailing) ctx.lineTo(x, y);
          }
          else {
            if (bars[i].tradeMinutes.has(row[0])) {
              ctx.lineTo(xAt(i, (row[0] + 0.5) / minutes), previousY);
            }
            ctx.lineTo(x, y);
          }
          previousY = y;
        }
      }
      ctx.stroke();
    }
    ctx.setLineDash([]);
    ctx.font = 'bold 12px Arial, sans-serif';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    let buys = 0;
    for (const fill of trades) {
      if (fill.index == null || fill.index < from || fill.index > to) continue;
      const buy = fill.side === 'buy';
      // The exchange timestamp belongs in the tooltip. Use the wick's x coordinate.
      const x = scale.timeToCoordinate(fill.time);
      if (x == null) continue;
      const y = yAt(fill.price);
      if (y == null || x < 0 || x > mediaSize.width || y < 0 || y > mediaSize.height) continue;
      ctx.globalAlpha = fill.current === false ? .5 : 1;
      const color = buy ? '#00c800' : '#dc0000';
      // Stack overlapping labels vertically without moving to a different candle.
      let by = y;
      for (let n = 0; n < 24; n++) {
        const offset = Math.ceil(n / 2) * (n % 2 ? 20 : -20) * (buy ? 1 : -1);
        const candidate = y + offset;
        if (candidate < 10 || candidate > mediaSize.height - 10) continue;
        if (!hits.some(h => Math.hypot(h.x-x, h.y-candidate) < 19)) {
          by = candidate;
          break;
        }
      }
      if (by !== y) {
        ctx.strokeStyle = color;
        ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(x,y); ctx.lineTo(x,by); ctx.stroke();
        ctx.fillStyle = color;
        ctx.beginPath(); ctx.arc(x,y,2.5,0,Math.PI*2); ctx.fill();
      }
      ctx.fillStyle = color;
      ctx.strokeStyle = '#020617';
      ctx.lineWidth = 1.5;
      ctx.beginPath(); ctx.arc(x,by,9,0,Math.PI*2); ctx.fill(); ctx.stroke();
      ctx.fillStyle = '#fff';
      ctx.fillText(buy ? 'B' : 'S', x, by+0.5);
      if (buy) buys++;
      hits.push({x, y:by, fill});
    }
    ctx.restore();
    onVisibleTrades?.(buys, hits.length - buys);
  }

  const renderer = {draw:target => target.useMediaCoordinateSpace(draw)};
  const view = {zOrder:() => 'top', renderer:() => renderer};
  candles.attachPrimitive({
    attached({requestUpdate}) { invalidate = requestUpdate; },
    paneViews:() => [view],
    autoscaleInfo(start, end) {
      let minValue = Infinity, maxValue = -Infinity;
      for (let i = Math.max(0, Math.floor(start)); i <= Math.min(bars.length-1, Math.ceil(end)); i++) {
        minValue = Math.min(minValue, bars[i].low);
        maxValue = Math.max(maxValue, bars[i].high);
      }
      return minValue <= maxValue ? {priceRange:{minValue,maxValue}} : null;
    }
  });
  function bandAt({x, y}) {
    if (band.length < 2 || x < band[0].x || x > band.at(-1).x) return null;
    let left = 0, right = band.length - 1;
    while (right - left > 1) {
      const mid = (left + right) >> 1;
      if (band[mid].x <= x) left = mid;
      else right = mid;
    }
    const a = band[left], b = band[right];
    if (b.start) return null;
    const fraction = (x - a.x) / (b.x - a.x);
    const edge = name => a[name] + fraction * (b[name] - a[name]);
    if (y < edge('top') - 5 || y > edge('bottom') + 5) return null;
    return fraction < 0.5 ? a : b;
  }
  return {update, bandAt, hit:point => hits.find(h => Math.hypot(h.x-point.x, h.y-point.y) <= 10)?.fill};
}

function anchorOrders(fills) {
  const orders = new Map();
  for (const fill of fills) {
    const key = fill.group == null ? Symbol() : [fill.group, fill.side, fill.time].join('/');
    const order = orders.get(key);
    if (!order) orders.set(key, {...fill, count:1});
    else {
      order.price = (order.price * order.qty + fill.price * fill.qty) / (order.qty + fill.qty);
      order.qty += fill.qty;
      order.count++;
    }
  }
  return Array.from(orders.values());
}

// Keep only deliberately requested history across refreshes, with a rolling
// latest page. Never bridge an interval missed while the tab was asleep.
function mergeAnchorPages(older, newer, paging = false) {
  if (older.strategy !== newer.strategy) return newer;
  const boundary = newer.points[0].time;
  const width = (newer.interval_minutes || 1) * 60;
  const previous = older.points.filter(p => p.time < boundary);
  const limit = paging ? previous.length + (newer.extraBars || 0) : older.extraBars || 0;
  if (!limit || !previous.length || previous.at(-1).time !== boundary - width) return newer;
  const prefix = previous.slice(-limit);
  const first = prefix[0].time;
  const trimmed = previous.length > prefix.length;
  return {...newer, extraBars: paging ? limit : prefix.length,
    has_more:trimmed || older.has_more,
    inventory_since:older.inventory_since ?? newer.inventory_since,
    history_warning:newer.history_warning || (paging ? older.history_warning : undefined),
    points:prefix.concat(newer.points),
    fills:(older.fills || []).filter(f => f.time >= first && f.time < boundary).concat(newer.fills || [])};
}

/* One independent chart per dashboard cell. Minute replay plus marked display estimates. */
window.buildAnchorChart = function (container, options) {
  const {state, pos, apiFetch, el, makeSelect, persistCardControlChange, onDelete, attachDrag, viewOnly} = options;
  const key = name => 'dashboard_anchor_' + name + '_' + pos;
  const card = el('div', 'anchor-card');
  const bar = el('div', 'anchor-bar dt-header');
  const legend = el('div', 'anchor-bar');
  const summary = el('span', 'anchor-trade-key');
  const buyCount = document.createTextNode('0');
  const sellCount = document.createTextNode('0');
  summary.append('Visible · ', el('b','anchor-buy','B'), ' ', buyCount, ' · ', el('b','anchor-sell','S'), ' ', sellCount);
  summary.title = 'Buy and sell bubbles visible in this view. Dimmed bubbles belong to earlier positions. Partial fills of one order on the same candle share a bubble.';
  function showVisibleTrades(buys, sells) {
    if (buyCount.data !== String(buys)) buyCount.data = String(buys);
    if (sellCount.data !== String(sells)) sellCount.data = String(sells);
  }
  const plot = el('div', 'anchor-plot');
  const note = el('div', 'anchor-note', 'Loading strategy instances…');
  const freshness = el('span', 'anchor-freshness');
  let liveError = '';
  function showFreshness() {
    const local = lastData?.local_only;
    const close = lastData?.last_minute != null ? (lastData.last_minute + 60) * 1000 : 0;
    const delayed = close && Date.now() - close > 125000;
    const label = liveError ? 'Update failed' : local ? 'Local' : delayed ? 'Delayed' : 'Closed';
    freshness.textContent = close ? label + ' · ' + new Date(close).toISOString().slice(11,16) + ' UTC' : liveError ? label : '';
    freshness.title = liveError || (close ? 'Last 1m candle closed ' + new Date(close).toUTCString() : '');
    freshness.dataset.state = liveError ? 'error' : local || delayed ? 'pending' : 'ok';
    card.classList.toggle('anchor-stale', Boolean(liveError || delayed));
  }
  const strategy = el('span', 'anchor-strategy');
  const account = el('select');
  account.setAttribute('aria-label', 'Strategy instance');
  account.append(new Option('Select bot', ''));
  const symbol = el('select');
  symbol.setAttribute('aria-label', 'Bot coin');
  symbol.disabled = true;
  symbol.append(new Option('Auto', ''));
  let currentSymbol = '';
  const botLabel = el('span', '', state[key('users')]?.[0] || 'No bot configured');
  const sideSlot = el('span');
  let side = state[key('side')] || 'long';
  function updateSides() {
    const selected = account.selectedOptions[0];
    strategy.textContent = selected.value ? strategyLabel(selected.dataset.strategy) : '';
    mode.hidden = !selected.value || isTrailing(selected.dataset.strategy);
    fit.hidden = !isTrailing(selected.dataset.strategy);
    const sides = selected.sides || [];
    if (!sides.includes(side)) side = sides[0] || '';
    if (sides.length === 2) {
      const selector = makeSelect(sides, side, value => { side = value; resetCoin(); });
      selector.setAttribute('aria-label', 'Strategy side');
      sideSlot.replaceChildren(selector);
    } else {
      sideSlot.textContent = side;
    }
  }
  const timeframes = ['1m','5m','15m','30m','1h','2h','4h','6h','12h','1d','1w'];
  let interval = timeframes.includes(state[key('interval')]) ? state[key('interval')] : '1m';
  const tfBar = el('div', 'do-tf-bar');
  tfBar.setAttribute('aria-label', 'Candle interval');
  for (const tf of timeframes) {
    const btn = el('button', 'do-tf-btn', tf);
    btn.classList.toggle('do-tf-active', tf === interval);
    btn.onclick = () => {
      if (tf === interval) return;
      interval = tf;
      for (const item of tfBar.children) item.classList.toggle('do-tf-active', item === btn);
      state[key('interval')] = tf;
      persistCardControlChange();
      clearChart();
      refresh();
    };
    tfBar.append(btn);
  }
  bar.append(el('strong', '', 'Strategy Chart'), strategy, viewOnly ? botLabel : account, symbol, sideSlot, tfBar);
  let lastData;
  const mode = makeSelect(['Inventory', 'Neutral', 'Both'], state[key('mode')] || 'Inventory', value => {
    state[key('mode')] = value;
    persistCardControlChange();
    if (lastData) draw(lastData);
  });
  mode.setAttribute('aria-label', 'Band mode');
  const fit = makeSelect(['Fit price', 'Fit all levels'], state[key('fit')] || 'Fit price', value => {
    state[key('fit')] = value;
    persistCardControlChange();
    if (lastData) draw(lastData);
  });
  fit.hidden = true;
  fit.setAttribute('aria-label', 'Trailing price scale');
  fit.title = 'Fit candles and EMA, or include distant trailing levels';
  bar.append(mode, fit, freshness);
  const expand = el('button', 'anchor-expand');
  bar.append(expand);
  function updateFullscreen() {
    const full = document.fullscreenElement === card || card.classList.contains('anchor-expanded');
    expand.textContent = full ? '⤢' : '⛶';
    expand.title = full ? 'Exit fullscreen' : 'Fullscreen';
    expand.setAttribute('aria-label', expand.title);
    expand.setAttribute('aria-pressed', String(full));
  }
  function onExpandedKey(event) {
    if (event.key === 'Escape') closeExpanded();
  }
  function closeExpanded() {
    document.removeEventListener('keydown', onExpandedKey);
    card.classList.remove('anchor-expanded');
    updateFullscreen();
  }
  expand.onclick = async () => {
    if (document.fullscreenElement === card) return document.exitFullscreen();
    if (card.classList.contains('anchor-expanded')) return closeExpanded();
    try {
      await card.requestFullscreen();
    } catch {
      // Embedded views may disallow the browser Fullscreen API.
      if (disposed) return;
      card.classList.add('anchor-expanded');
      document.addEventListener('keydown', onExpandedKey);
      updateFullscreen();
      expand.focus();
    }
  };
  card.addEventListener('fullscreenchange', updateFullscreen);
  updateFullscreen();
  if (onDelete) {
    const remove = el('button', '', '×');
    remove.title = 'Remove widget';
    remove.onclick = onDelete;
    bar.append(remove);
  }
  card.append(bar, legend, plot, note);
  container.replaceChildren(card);
  attachDrag();
  let chart, candles, lines, timer, request, disposed = false;
  const colors = {buy:'#c4f874', lower:'#b19aff', upper:'#b19aff', sell:'#ff8a70'};
  let overlay;
  const fillsByTime = new Map();
  const trailByTime = new Map();
  const tooltip = el('div', 'anchor-fills');
  tooltip.hidden = true;
  const bandHelp = 'The lowest and highest of three EMAs form the band. The lower edge anchors buys and the upper edge anchors sells.';
  function showChartDetails({time, point}) {
    const hit = point && overlay.hit(point);
    const fills = hit ? [hit] : fillsByTime.get(time);
    const sample = point && !hit && overlay.bandAt(point);
    const trail = trailByTime.get(time);
    tooltip.hidden = !point || (!fills && !sample && !trail);
    if (tooltip.hidden) return;
    tooltip.style.left = point.x > plot.clientWidth / 2 ? '8px' : 'auto';
    tooltip.style.right = point.x > plot.clientWidth / 2 ? 'auto' : '80px';
    tooltip.replaceChildren();
    if (sample) {
      const utc = new Date(sample.time * 1000).toISOString().slice(0,16).replace('T',' ');
      const price = value => candles.priceFormatter().format(value);
      tooltip.append(el('strong', 'anchor-band-label', 'EMA band · ' + utc + ' UTC'),
        el('div', '', (trail ? 'Upper EMA  ' : 'Upper · Sell reference  ') + price(sample.upper)),
        el('div', '', (trail ? 'Lower EMA  ' : 'Lower · Buy reference  ') + price(sample.lower)),
        el('div', '', 'Width  ' + pct((sample.upper - sample.lower) / sample.lower)));
      if (sample.approximate) tooltip.append(el('div', '', 'Approximation · ' + interval + ' closes · Initial EMA seed at oldest loaded candle'));
      return;
    }
    if (!fills && trail) {
      tooltip.append(el('strong', '', 'Candle · ' + new Date(time*1000).toISOString().slice(0,16).replace('T',' ') + ' UTC'));
      if (trail.approximate) {
        tooltip.append(el('div', '', 'Approximation · ' + interval + ' closes'));
        if (trail.approx_entry != null) tooltip.append(el('div', '', 'Initial entry reference ≈ ' + candles.priceFormatter().format(trail.approx_entry)));
        tooltip.append(el('div', '', 'Grid and trailing state unavailable'));
        return;
      }
      appendTrailingLevels(tooltip, trail, v => candles.priceFormatter().format(v), true);
      return;
    }
    const limit = Math.max(1, Math.floor((plot.clientHeight - 44) / 36));
    for (const fill of fills.slice(0, limit)) {
      const utc = new Date(fill.timestamp).toISOString().slice(0,19).replace('T',' ');
      const row = el('div','',utc + ' UTC · ' + (fill.side === 'buy' ? 'Buy ' : 'Sell ') +
        Number(fill.qty.toPrecision(10)) + ' @ ' + Number(fill.price.toPrecision(9)) +
        (fill.count > 1 ? ' · ' + fill.count + ' fills' : '') +
        (fill.current == null ? ' · Position unknown' : fill.current ? ' · Current position' : ' · Earlier position'));
      row.style.color = colors[fill.side];
      tooltip.append(row);
      const adjusted = mode.value !== 'Neutral' && fill.inventory_target != null;
      const target = adjusted ? fill.inventory_target : fill.neutral_target;
      if (target > 0) {
        const diff = (fill.price / target - 1) * 100;
        tooltip.append(el('div','', (adjusted ? 'Inventory' : 'Neutral') + ' · prior 1m target ' +
          target + ' · Δ ' + (diff > 0 ? '+' : '') + diff.toFixed(3) + '%'));
      }
    }
    if (fills.length > limit) tooltip.append('+' + (fills.length-limit) + ' more orders');
  }
  const pct = value => (100 * value).toFixed(2) + '%';

  let historyRequest, historyParams, scrollTimer;
  const credit = el('a', '', 'Lightweight Charts™ by TradingView');
  credit.href = 'https://www.tradingview.com/';
  credit.target = '_blank';
  credit.rel = 'noopener noreferrer';
  credit.title = 'Copyright © 2026 TradingView, Inc.';
  const historyStatus = el('span', 'anchor-history-status');

  function queueHistory(range) {
    clearTimeout(scrollTimer);
    if (range && range.from < 80 && lastData?.has_more && !historyRequest) {
      scrollTimer = setTimeout(loadEarlier, 120);
    }
  }

  async function loadEarlier() {
    if (disposed || historyRequest || !chart || !historyParams || !lastData?.has_more) return;
    const controller = historyRequest = new AbortController();
    const params = new URLSearchParams(historyParams);
    const before = lastData.points[0].time;
    params.set('before', before);
    historyStatus.textContent = 'Loading earlier candles…';
    try {
      const response = await apiFetch('/dashboard/ema_anchor?' + params, {signal:controller.signal});
      const older = await response.json();
      if (controller.signal.aborted) return;
      if (!response.ok) throw new Error(older.detail || 'History unavailable');
      if (!older.points.length || older.points[0].time >= before) {
        lastData.has_more = false;
        historyStatus.textContent = 'Start of available history';
        return;
      }
      const range = chart.timeScale().getVisibleLogicalRange();
      const combined = mergeAnchorPages(older, lastData, true);
      const added = combined.points.length - lastData.points.length;
      if (!added) {
        lastData.has_more = false;
        historyStatus.textContent = 'Gap in earlier candle history';
        return;
      }
      historyStatus.textContent = older.has_more ? '' : 'Start of available history';
      draw(combined);
      if (range) chart.timeScale().setVisibleLogicalRange({from:range.from+added, to:range.to+added});
    } catch (error) {
      if (!controller.signal.aborted) historyStatus.textContent = error.message;
    } finally {
      if (historyRequest === controller) historyRequest = null;
    }
  }

  function resetCoin() {
    symbol.replaceChildren(new Option('Auto', ''));
    symbol.disabled = true;
    change();
  }

  function clearChart() {
    clearTimeout(scrollTimer);
    if (historyRequest) historyRequest.abort();
    historyRequest = historyParams = null;
    historyStatus.textContent = '';
    if (chart) chart.remove();
    chart = null;
    lastData = null;
    liveError = '';
    showFreshness();
    tooltip.hidden = true;
    fillsByTime.clear();
    trailByTime.clear();
    legend.replaceChildren();
  }

  function change() {
    const bot = account.selectedOptions[0];
    if (!viewOnly) {
      state[key('users')] = bot.value ? [bot.value] : [];
      state[key('version')] = Number(bot.dataset.version);
    }
    delete state[key('symbol')]; // Legacy free-text field, including the old BTC default.
    state[key('coin')] = symbol.value;
    state[key('side')] = side;
    state[key('interval')] = interval;
    persistCardControlChange();
    clearChart();
    refresh();
  }

  function appendTrailingLevels(parent, bar, price, detail) {
    for (const leg of ['entry','close']) {
      const status = bar[leg + '_status'];
      const key = leg + (status === 'Active' ? '_trigger' : status === 'Waiting' ? '_threshold' : '_order');
      let text = (leg === 'entry' ? 'Entry' : 'Close') + ' · ' + status;
      if (bar[key] != null) text += ' ' + price(bar[key]) + ' (' + pct(Math.abs(bar[key]/bar.close - 1)) + ' away)';
      if (bar[leg + '_qty'] != null) text += ' × ' + Number(bar[leg + '_qty'].toPrecision(8));
      const label = el(detail ? 'div' : 'strong','',text);
      label.style.color = trailingLevels[key][1];
      parent.append(label);
    }
    if (bar.size != null && (detail || !lastData?.preview)) parent.append(el(detail ? 'div' : 'span','', 'Size ' + Number(bar.size.toPrecision(8))));
    for (const [key, [name,color]] of Object.entries(trailingLevels)) {
      if (bar[key] == null || (!detail && key.endsWith('_order'))) continue;
      const row = el(detail ? 'div' : 'span', detail ? '' : 'anchor-level ' + key.split('_').pop(),
        name + ' ' + price(bar[key]));
      row.style.color = color;
      parent.append(row);
    }
  }

  function appendPreview(p, price) {
    const qty = value => Number(value.toPrecision(8));
    const ratio = value => Number(value.toFixed(3)) + '×';
    const entry = side === 'long' ? 'Buy' : 'Sell';
    const exit = side === 'long' ? 'Sell' : 'Buy';
    const item = (text, title, color) => {
      const node = el('span', '', text);
      node.title = title;
      if (color) node.style.color = color;
      legend.append(node);
      return node;
    };
    const count = p.entries == null ? '?' : p.entries;
    const total = p.entries != null && p.remaining != null ? ' / ≈' + (p.entries + p.remaining) :
      p.remaining != null ? ' · ≈' + p.remaining + ' left' : ' / ?';
    item('Position · ' + entry + ' orders ' + count + total + ' · ' + qty(p.size) + ' ' + p.unit,
      'Filled entry orders since the position opened, including adds before partial exits. ' +
      'The estimated total assumes further entries without exits. ? means incomplete history or an unavailable estimate.');
    function exposureBar(name, current, max, title) {
      if (current == null || !(max > 0)) return;
      const usage = current / max;
      const exposure = item(name + ' ' + ratio(current) + ' / ' + ratio(max) + ' (' + pct(usage) + ')', title);
      const meter = el('progress', 'anchor-exposure');
      meter.setAttribute('aria-label', name + ' limit used');
      meter.max = 1;
      meter.value = Math.min(1, usage);
      meter.style.accentColor = usage >= 1 ? colors.sell : usage >= .8 ? '#facc15' : '#4ade80';
      exposure.append(meter);
    }
    exposureBar(p.unit + ' WE', p.position_we, p.position_limit,
      'Position cost at average entry divided by wallet balance, including the configured allowance in the limit.');
    exposureBar(side === 'long' ? 'Long TWE' : 'Short TWE', p.twe, p.limit,
      'Total exposure across all positions on this side. Entries are constrained by both limits.');
    if (!p.upcoming) return;
    const detail = 'Estimate with unchanged wallet balance, market inputs and other positions. ' +
      'Trailing steps assume the trigger is reached. Actual orders can differ.';
    const steps = p.upcoming.map((q,i) => '#' + (i+1) + ' · ' + qty(q.qty) + ' ' + p.unit +
      ' @ ' + price(q.price ?? p.price) + ' → TWE ' + ratio(q.twe));
    item('Next ' + entry + ' ≈ ' + (p.upcoming.map(q => qty(q.qty)).join(' → ') || '—') +
      (p.upcoming.length ? ' ' + p.unit + ' · #1 @ ' + price(p.upcoming[0].price ?? p.price) : ''),
      [detail, ...steps].join('\n'), colors[entry.toLowerCase()]).classList.add('anchor-estimate');
    if (p.close) item('Next ' + exit + ' ≈ ' + qty(p.close) + ' ' + p.unit,
      detail + '\n' + exit + ' @ ' + price(p.exit_price), colors[exit.toLowerCase()]).classList.add('anchor-estimate');
  }

  function draw(data) {
    if (lastData && lastData.strategy !== data.strategy) clearChart();
    lastData = data;
    showFreshness();
    const trailing = isTrailing(data.strategy);
    strategy.textContent = strategyLabel(data.strategy);
    mode.hidden = trailing;
    fit.hidden = !trailing;
    const bars = approximateAnchorBars(data);
    const last = bars[bars.length - 1];
    const inventory = !data.local_only && !trailing && mode.value !== 'Neutral' && last.inventory_buy != null;
    let precision = 0;
    while (precision < 12 && Number(data.step.toFixed(precision)) !== data.step) precision++;
    const priceFormat = {type:'price', precision, minMove:data.step};
    const initial = !chart;
    if (initial) {
      const lw = window.LightweightCharts;
      chart = lw.createChart(plot, {
        autoSize:true, layout:{attributionLogo:false, background:{color:'#0b1720'}, textColor:'#9eb4c3'},
        grid:{vertLines:{color:'#192c37'}, horzLines:{color:'#20333e'}},
        timeScale:{lockVisibleTimeRangeOnResize:true, timeVisible:!["1d","1w"].includes(interval), secondsVisible:false, rightOffset:5}
      });
      candles = chart.addSeries(lw.CandlestickSeries, {
        priceFormat, upColor:'#cedbdf', downColor:'#637986', borderVisible:false,
        wickUpColor:'#cedbdf', wickDownColor:'#94a8b1', priceLineVisible:false
      });
      overlay = anchorOverlay(chart, candles, colors, showVisibleTrades);
      plot.append(tooltip);
      chart.subscribeCrosshairMove(showChartDetails);
      chart.timeScale().subscribeVisibleLogicalRangeChange(queueHistory);
      lines = {};
      for (const name of ['buy', 'sell']) {
        lines['inventory_' + name] = chart.addSeries(lw.LineSeries, {
          priceFormat, lineVisible:false, crosshairMarkerVisible:false, color:colors[name], lineWidth:2, priceLineVisible:false,
          pointMarkersVisible:false, lastValueVisible:true
        });
      }
      for (const [name,color] of Object.entries(colors)) {
        lines[name] = chart.addSeries(lw.LineSeries, {
          priceFormat, lineVisible:false, crosshairMarkerVisible:false, color, lineWidth:color === colors.lower ? 1 : 2,
          priceLineVisible:false, lastValueVisible:color !== colors.lower
        });
      }
    }
    candles.setData(bars);
    const fills = anchorOrders(data.fills || []);
    for (const fill of fills) {
      if (data.preview?.size === 0) fill.current = false;
      else if (data.preview?.opened != null) fill.current = fill.timestamp >= data.preview.opened;
    }
    fillsByTime.clear();
    trailByTime.clear();
    tooltip.hidden = true;
    for (const fill of fills) {
      if (!fillsByTime.has(fill.time)) fillsByTime.set(fill.time, []);
      fillsByTime.get(fill.time).push(fill);
    }
    if (trailing) for (const bar of bars) if (bar.lower != null) trailByTime.set(bar.time, bar);
    overlay.update({...data, points:bars, fills}, trailing ? fit.value : inventory ? mode.value : 'Neutral');
    for (const name of ['buy', 'sell']) {
      lines[name].applyOptions({lineStyle:inventory ? 2 : 0, lineWidth:inventory ? 1 : 2,
        lastValueVisible:!inventory, color:colors[name] + (inventory ? '99' : 'ff')});
      lines['inventory_' + name].applyOptions({visible:inventory});
    }
    for (const [name,line] of Object.entries(lines)) {
      line.setData(bars.map(p => p[name] == null ||
        (inventory && mode.value === 'Inventory' && (name === 'buy' || name === 'sell') &&
         p.inventory_buy != null) ? {time:p.time} : {time:p.time,value:p[name]}));
    }
    if (initial) chart.timeScale().setVisibleLogicalRange({from:Math.max(0,bars.length-120),to:bars.length+4});
    const price = n => n == null ? '—' : n.toFixed(precision);
    legend.replaceChildren();
    if (data.warming && !trailing) legend.append(el('strong', '', 'Insufficient warm-up history · Approximate levels'));
    for (const [name,label] of Object.entries({
      buy:'Buy ' + price(inventory ? last.inventory_buy : last.buy), lower:'EMA band ' + price(last.lower) + ' – ' + price(last.upper),
      sell:'Sell ' + price(inventory ? last.inventory_sell : last.sell)
    })) {
      if (trailing && name !== 'lower') continue;
      const item = el('strong','',label);
      item.style.color = colors[name];
      if (name === 'lower') {
        item.className = 'anchor-band-label';
        item.title = trailing ? 'The lowest and highest of three EMAs define the band. The configured EMA gate can restrict entry prices.' : bandHelp;
      }
      legend.append(item);
    }
    if (data.local_only) legend.append(el('strong', '', trailing ? 'Local · EMA only' : 'Local · Neutral targets'));
    else if (trailing) appendTrailingLevels(legend, last, price, false);
    else legend.append(el('span','',last.offset == null ? 'Waiting for range data' :
      'Offset ' + pct(last.offset) + ' = ' + pct(data.base) + ' base + ' + pct(last.offset-data.base) + ' volatility'));
    if (fills.length) legend.append(summary);
    if (data.preview) appendPreview(data.preview, price);
    let status = 'Neutral targets';
    if (data.local_only) status = 'Local candles · Updating prices, trades and position…';
    else if (trailing) {
      status = last.entry_status === 'Unknown' ? 'Position history unavailable · EMA only' :
        [last.entry_status, last.close_status].includes('Incomplete') ? 'Trailing history incomplete · Last position change outside available history' :
        '1m replay · Dashed thresholds · Solid triggers / orders · Dotted extremes';
      if (data.inventory_since) status += ' · ' + (data.fixed_balance ? 'Fixed balance' : 'Estimated balance');
    } else if (inventory) {
      legend.append(el('span','', (data.preview ? '' : 'Size ' + Number(last.size.toPrecision(8)) + ' · ') + 'Shift ' + pct(-last.shift)));
      const since = new Date(data.inventory_since).toISOString().slice(0,16).replace('T',' ');
      status = 'Inventory from ' + since + ' UTC · ' + (data.fixed_balance ? 'Fixed balance' : 'Estimated balance') +
        ' · Dashed = neutral';
    } else if (mode.value !== 'Neutral') {
      status += ' · Inventory unavailable';
    }
    note.textContent = data.symbol + ' · ' + status + ' · ' + bars.length + ' bars · ' + data.minutes + ' calculation minutes · ' +
      new Date((data.last_minute ?? last.time)*1000).toISOString().slice(11,16) + ' UTC' +
      (data.warming ? ' · Limited warm-up history' : '') +
      (data.hourly_warmup ? ' · Hourly warm-up: ' + data.hourly_warmup + ' closed 1h candles' : '');
    if (bars.some(p => p.approximate)) note.append(' · Dashed: Approximation · ' + interval +
      (data.approximation.initial_distance != null ? ' closes (EMA and initial entry reference; no grid/trailing state)' : ' closes (EMA only)') +
      ' · EMA seed at oldest loaded candle');
    const replayed = data.points.findIndex(p => p.lower != null);
    if (replayed > 0) {
      const from = bars[replayed].time + (bars[replayed].path?.[0][0] || 0) * 60;
      note.append(' · 1m calculation from ' + new Date(from*1000).toISOString().slice(0,16).replace('T',' ') + ' UTC');
    }
    if (data.history_warning) note.append(' · ' + data.history_warning);
    note.append(' ', historyStatus, ' · ', credit);
    if (liveError) note.textContent = (data.local_only ? 'Local candles' : 'Stale') + ' · ' + liveError;
  }

  async function refresh() {
    clearTimeout(timer);
    if (request) request.abort();
    const bot = account.selectedOptions[0];
    if (!bot.value) {
      note.textContent = viewOnly ? 'Saved bot unavailable. Check the dashboard configuration.' : 'Select a strategy bot.';
      return;
    }
    if (!side) {
      note.textContent = 'No enabled strategy side.';
      return;
    }
    const controller = request = new AbortController();
    showFreshness();
    if (!chart) note.textContent = 'Loading local candles…';
    try {
      const params = new URLSearchParams({user:bot.value, version:bot.dataset.version,
        side});
      const result = await apiFetch('/dashboard/ema_anchor_coins?' + params, {signal:controller.signal});
      const coins = await result.json();
      if (controller.signal.aborted) return;
      if (!result.ok) throw new Error(coins.detail || 'Coins unavailable');
      const chosen = coins.find(item => item.coin === state[key('coin')]);
      const active = chosen || coins[0];
      symbol.disabled = !active;
      symbol.replaceChildren(new Option(active ? 'Auto · ' + coins[0].coin : 'No coins', ''));
      for (const item of coins) {
        symbol.append(new Option(item.coin + ' · ' + item.source, item.coin));
      }
      symbol.value = chosen ? chosen.coin : '';
      if (!active || currentSymbol !== active.symbol) clearChart();
      if (!active) {
        note.textContent = 'No positions, entry orders or approved coins for this side.';
        return;
      }
      currentSymbol = active.symbol;
      params.set('symbol', currentSymbol);
      params.set('timeframe', interval);
      // Local candles can render while CCXT is still loading markets and fills.
      if (!chart) {
        apiFetch('/dashboard/ema_anchor?' + params + '&local_only=true', {signal:controller.signal})
          .then(res => res.ok ? res.json() : null)
          .then(local => {
            if (!chart && !controller.signal.aborted && local?.local_only && local.points?.length) draw(local);
          }).catch(() => {}); // The normal request also works without a local archive.
      }
      const response = await apiFetch('/dashboard/ema_anchor?' + params, {signal:controller.signal});
      const data = await response.json();
      if (!response.ok) throw new Error(data.detail || 'Chart unavailable');
      if (!controller.signal.aborted) {
        liveError = '';
        historyParams = params;
        const range = chart?.timeScale().getVisibleLogicalRange();
        const preserve = range && range.to < lastData.points.length - 2;
        // The local preview may end several candles earlier than the live series.
        const preview = lastData?.local_only;
        const visible = preserve ? chart.timeScale().getVisibleRange() : null;
        const next = lastData && !preview ? mergeAnchorPages(lastData, data) : data;
        if (!next.extraBars) historyStatus.textContent = '';
        draw(next);
        if (visible && visible.to >= next.points[0].time) chart.timeScale().setVisibleRange(visible);
        else if ((preview || preserve) && range) {
          const end = data.points.length + 4;
          chart.timeScale().setVisibleLogicalRange({from:end - (range.to-range.from), to:end});
        }
        // An identical range emits no change event when live history becomes available.
        if (preview) queueHistory(chart.timeScale().getVisibleLogicalRange());
      }
    } catch (error) {
      if (!controller.signal.aborted) {
        liveError = error.message || 'Live update unavailable';
        showFreshness();
        note.textContent = (chart ? 'Stale · ' : '') + liveError;
      }
    } finally {
      if (!controller.signal.aborted) timer = setTimeout(refresh, 60000);
    }
  }

  account.onchange = () => { updateSides(); resetCoin(); };
  symbol.onchange = change;
  apiFetch('/dashboard/ema_anchor_instances').then(r => r.json()).then(bots => {
    if (disposed) return;
    for (const bot of bots) {
      const option = new Option('PB' + bot.version + ' · ' + bot.user + ' · ' + strategyLabel(bot.strategy), bot.user);
      option.dataset.version = bot.version;
      option.dataset.strategy = bot.strategy || 'ema_anchor';
      option.sides = bot.sides;
      account.append(option);
      if (bot.user === state[key('users')]?.[0] && bot.version === state[key('version')]) option.selected = true;
    }
    updateSides();
    if (account.value) botLabel.textContent = 'PB' + account.selectedOptions[0].dataset.version + ' · ' + account.value;
    if (bots.length) refresh();
    else note.textContent = 'No supported strategy bot found.';
  }).catch(() => { note.textContent = 'Could not load strategy instances.'; });

  return function dispose() {
    disposed = true;
    closeExpanded();
    clearTimeout(timer);
    if (request) request.abort();
    clearChart();
    container.disposeAnchor = null;
  };
};
