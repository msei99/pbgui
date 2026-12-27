// Commands for this open Explorer only. Reuse the page's engines, never send raw configs or paths to chat.
(function () {
  'use strict';
  const tab = Array.from(crypto.getRandomValues(new Uint32Array(2)), n => n.toString(16).padStart(8, '0')).join('');
  const el = id => document.getElementById(id);
  const sides = ['long', 'short'];
  const numeric = n => Number.isFinite(n) && Math.abs(n) <= 1e30;
  const failure = error => ({ok: false, error});
  function utcTime(value) {
    if (typeof value !== 'string') return NaN;
    // PB7 also returns timezone-naive UTC values from pandas.
    return Date.parse(/(Z|[+-]\d\d:?\d\d)$/i.test(value) ? value : value + 'Z');
  }
  const stamp = item => item?.timestamp_ms ?? utcTime(item?.timestamp);
  let running = null;
  function entity() {
    const revision = configRevision + simulationRequestGeneration + compareRequestGeneration + movieRequestGeneration;
    return {kind: 'strategy_explorer', version: EXPLORER_VERSION, name: 'explorer_' + tab + '_' + revision};
  }
  window.PBGuiExplorerAI = {entity};
  window.addEventListener('pagehide', () => running?.abort());

  function fields(source, names) {
    const output = {};
    for (const key of names.split(' ')) if (numeric(source?.[key])) output[key] = source[key];
    return output;
  }
  function safeField(name) {
    return typeof name === 'string' && name.length <= 128 && /^[a-zA-Z][a-zA-Z0-9_]*(\.[a-zA-Z][a-zA-Z0-9_]*)*$/.test(name)
      && !/constructor|prototype|password|token|secret|api_?key|credential|private_?key|cookie|session/i.test(name);
  }
  function parameters(side) {
    const rows = [];
    const params = state.snapshot.sides?.[side]?.params;
    for (const parameter of new Set(SEGMENTS.flatMap(group => group.fields))) {
      if (!safeField(parameter)) continue;
      const field = paramFieldPath(side, parameter);
      if (field.global || !safeField(field.path.join('.'))) continue;
      const value = paramValue(params, parameter, side);
      if (numeric(value)) rows.push({parameter, value, ...fields(paramBounds(parameter, value), 'min max step')});
      else if (typeof value === 'boolean') rows.push({parameter, value});
    }
    return rows;
  }
  function candidate(args, value) {
    const config = structuredClone(state.config);
    if (!args.parameter) return config;
    if (!sides.includes(args.side)) return null;
    const row = parameters(args.side).find(item => item.parameter === args.parameter);
    if (!row || typeof row.value !== typeof value) return null;
    if (typeof value === 'number' && (!numeric(value) || value < row.min || value > row.max ||
        (row.step === 1 && !Number.isInteger(value)))) return null;
    const path = paramFieldPath(args.side, args.parameter).path;
    deepEnsure(config, ['bot', args.side, ...path.slice(0, -1)])[path.at(-1)] = value;
    return config;
  }
  function snapshot() {
    const opts = selectedOptions();
    const result = {ok: true, available: state.snapshot.ok !== false && !state.snapshot.messages?.some(item => item.level === 'error'), has_baseline: !!state.compareBaselineAvailable,
      has_result: !!el('compare-pb7-folder').value, balance: opts.balance, ...fields(state.snapshot.market, 'reference_price')};
    for (const key of ['exchange', 'coin']) {
      const value = opts[key];
      if (/^[a-zA-Z0-9][a-zA-Z0-9_.:@$+-]*(?:\/[a-zA-Z0-9]+:[a-zA-Z0-9]+)?$/.test(value) &&
          value.length <= 128 && !value.includes('..')) result[key] = value;
    }
    const start = Date.parse(opts.start_date + 'T' + opts.start_time + 'Z');
    if (numeric(start)) result.start_ms = start;
    for (const side of sides) {
      const info = state.snapshot.sides?.[side];
      result[side] = {active: !!info?.active, ...fields(info?.summary, 'entry_orders close_orders')};
    }
    return result;
  }
  function page(rows, offset, project = row => row) {
    return {ok: true, total: rows.length, offset, rows: rows.slice(offset, offset + 32).map(project)};
  }
  function candle(item) {
    const row = fields(item, 'open high low close volume');
    if (numeric(stamp(item))) row.timestamp_ms = stamp(item);
    return row;
  }
  function eventKind(item) {
    const type = item.event || item.order_type || '';
    return /entry/i.test(type) ? 'entry' : /close|exit/i.test(type) ? 'close' : 'other';
  }
  function order(item) {
    const row = fields(item, 'price qty pnl fee_paid pos_size pos_price wallet_balance wallet_exposure');
    if (numeric(stamp(item))) row.timestamp_ms = stamp(item);
    if (safeField(item.order_type)) row.order_type = item.order_type;
    row.kind = eventKind(item);
    return row;
  }
  function currentReplay() {
    const data = state.simulations[state.activeSimulationMode];
    return state.completedSimulation === simulationRequestGeneration && data?.ok ? data : null;
  }
  function events(data, side) {
    return (side ? [side] : sides).flatMap(key => (data.events?.[key] || []).map(item => ({...item, side: key})))
      .sort((a, b) => stamp(a) - stamp(b));
  }
  function replay(data, engine) {
    const meta = data.metadata || {};
    const long = data.events?.long?.length || 0, short = data.events?.short?.length || 0;
    const summary = {engine, long_fills: long, short_fills: short, total_fills: meta.total_fill_count ?? long + short,
      truncated: !!meta.fills_truncated, basis: 'unavailable'};
    const start = meta.start_timestamp_ms ?? utcTime(meta.simulation_window?.trade_start);
    const end = meta.end_timestamp_ms ?? utcTime(meta.simulation_window?.window_end);
    if (numeric(start)) summary.start_ms = start;
    if (numeric(end)) summary.end_ms = end;
    if (!data.equities?.length && meta.fills_truncated) summary.partial = true;
    const equity = !!data.equities?.length;
    const basis = equity ? 'strategy_equity' : 'wallet_balance';
    let peak = 0, peakTime;
    for (const item of equity ? data.equities : events(data)) {
      const value = item[basis], time = stamp(item);
      if (!numeric(value) || !numeric(time)) continue;
      summary.basis = basis;
      summary.first_equity ??= value;
      summary.last_equity = value;
      if (value > peak) { peak = value; peakTime = time; }
      if (!peak) continue;
      const drop = (peak - value) / peak;
      if (drop > (summary.drawdown_fraction ?? -1)) {
        Object.assign(summary, {drawdown_fraction: drop, peak_ms: peakTime, trough_ms: time});
      }
    }
    return summary;
  }
  function comparison() {
    const data = state.lastComparison;
    if (!data?.ok || state.completedComparison !== compareRequestGeneration) return failure('no_comparison');
    const result = {ok: true, partial: !!data.summary?.coverage?.partial,
      has_result: !!(data.sources?.pb7 || data.summary?.events?.pb7),
      has_baseline: !!(state.compareBaselineAvailable && data.sources?.b && data.sources?.c)};
    for (const side of sides) result[side] = fields(data.summary?.[side],
      'match mismatch pb7_only b_only c_only pb7_and_b pb7_and_c b_and_c');
    return result;
  }
  function currentMovie() {
    return lastMovieData?.ok && lastMovieData.frames?.length &&
      lastMovieOptionsKey === movieFrameOptionsKey(selectedMovieFrameOptions(''));
  }
  function movieInfo() {
    const frames = lastMovieData.frames;
    const requested = Number(el('movie-frames-input').value);
    return {ok: true, frames: frames.length, requested_frames: requested, step_minutes: Number(el('movie-step-select').value),
      partial: frames.length < requested, side: selectedMovieSideKey(), playing: !moviePlaybackPaused,
      long_fills: lastMovieData.events?.long?.length || 0, short_fills: lastMovieData.events?.short?.length || 0,
      truncated: !!lastMovieData.metadata?.fills_truncated, download_ready: !!lastMovieExportUrl, ...fields({start_ms: stamp(frames[0]), end_ms: stamp(frames.at(-1))}, 'start_ms end_ms')};
  }
  function inspect({view = 'snapshot', side, offset = 0}) {
    const key = side || 'long';
    if (view === 'snapshot') return snapshot();
    if (view === 'parameters') return {side: key, ...page(parameters(key), offset)};
    if (view === 'comparison') return comparison();
    if (view === 'orders') {
      const orders = state.snapshot.sides?.[key]?.orders || {};
      return {side: key, ...page([...(orders.entries || []), ...(orders.closes || [])], offset, order)};
    }
    if (view === 'candles') {
      const rows = state.snapshot.candles || [];
      const result = page(rows, offset, candle);
      if (rows.length) {
        const range = {first_close: rows[0].close, last_close: rows.at(-1).close, start_ms: stamp(rows[0]), end_ms: stamp(rows.at(-1))};
        for (const row of rows) {
          if (numeric(row.high)) range.high = Math.max(range.high ?? row.high, row.high);
          if (numeric(row.low)) range.low = Math.min(range.low ?? row.low, row.low);
        }
        Object.assign(result, fields(range, 'first_close last_close start_ms end_ms high low'));
      }
      return result;
    }
    if (view === 'movie') {
      if (!currentMovie()) return failure('no_movie');
      return {...movieInfo(), ...page(lastMovieData.frames, offset, frame => ({
        ...candle(frame.candle), ...fields(frame[side || selectedMovieSideKey()]?.summary, 'entry_orders close_orders')
      }))};
    }
    const data = currentReplay();
    if (!data) return failure('no_replay');
    return {simulation: replay(data, state.activeSimulationMode),
      ...page(events(data, side), offset, item => ({side: item.side, ...order(item)}))};
  }

  function post(url, body) {
    return apiFetch(url, {method: 'POST', signal: running.signal, body: JSON.stringify(body)});
  }
  async function configure(args) {
    const config = candidate(args, args.value);
    if (!config) return failure('invalid_settings');
    const revision = entity().name, generation = snapshotRequestGeneration, marketGeneration = marketRequestGeneration;
    const stale = () => running.signal.aborted || entity().name !== revision ||
      snapshotRequestGeneration !== generation || marketRequestGeneration !== marketGeneration || rawConfigDirty;
    const options = selectedOptions();
    for (const key of ['exchange', 'coin', 'start_date', 'start_time', 'balance']) {
      if (args[key] !== undefined) options[key] = args[key];
    }
    if (args.balance !== undefined) {
      deepEnsure(config, ['backtest']).starting_balance = options.balance;
      options.state_params.balance = options.balance;
    }
    const markets = await post('/markets', {config, options});
    if (stale()) return failure('stale');
    const choices = markets.coins_by_exchange || {};
    const exchanges = (markets.exchanges || []).filter(ex => choices[ex]?.length);
    if (!exchanges.includes(options.exchange) && !args.exchange) options.exchange = exchanges[0];
    if (!exchanges.includes(options.exchange)) return failure('invalid_settings');
    const coins = choices[options.exchange];
    if (!coins.includes(options.coin) && !args.coin) options.coin = coins[0];
    if (!coins.includes(options.coin)) return failure('invalid_settings');
    const marketChanged = options.coin !== el('coin-select').value || options.exchange !== el('exchange-select').value;
    if (marketChanged) {
      options.auto_fill_exchange_params = true;
      options.exchange_params = {};
      options.state_params = {balance: options.balance};
    }
    const data = await post('/snapshot', {config, options});
    if (stale()) return failure('stale');
    if (!data.ok || !data.config || data.messages?.some(item => item.level === 'error')) return failure('calculation_failed');
    invalidateConfigRequests();
    if (marketChanged) clearMarketOverrides();
    applyMarketChoices(markets);
    el('exchange-select').value = options.exchange;
    updateCoinSelect(options.coin);
    if (args.balance !== undefined) el('balance-input').value = args.balance;
    for (const key of ['date', 'time']) {
      const value = args['start_' + key];
      if (value) {
        el('start-' + key + '-input').value = value;
        el('movie-start-' + key + '-input').value = value;
      }
    }
    renderSnapshot(data);
    setMessages(data.messages || []);
    selectStage('analysis');
    const result = snapshot();
    if (args.parameter) {
      const field = parameters(args.side).find(row => row.parameter === args.parameter);
      if (!field) return failure('unavailable');
      Object.assign(result, {side: args.side, parameter: field.parameter, value: field.value});
    }
    return result;
  }
  async function simulate(args) {
    const configs = (args.values || []).map(value => candidate(args, value));
    if (configs.some(config => !config)) return failure('invalid_settings');
    const engine = IS_NATIVE ? NATIVE_ENGINE : args.engine === 'local' ? 'local_simulation' : 'pb7_engine';
    if (args.candles) el('max-candles-input').value = args.candles;
    selectStage('simulation');
    const options = simulationOptions();
    const data = await runSimulation(engine);
    if (!data?.ok || currentReplay() !== data) return failure('calculation_failed');
    const result = {ok: true, simulation: replay(data, engine)};
    if (configs.length) {
      result.variants = [];
      for (const [index, config] of configs.entries()) {
        if (running.signal.aborted || currentReplay() !== data) return failure('stale');
        const variant = await post('/simulate', {config, options, mode: engine});
        if (running.signal.aborted || currentReplay() !== data) return failure('stale');
        if (!variant.ok) return failure('calculation_failed');
        result.variants.push({value: args.values[index], ...replay(variant, engine)});
      }
    }
    return result;
  }
  async function compare(args) {
    if (args.candles) el('compare-max-candles').value = args.candles;
    if (args.use_fills_range !== undefined && !IS_NATIVE) el('compare-use-fills-range').checked = args.use_fills_range;
    if (args.mismatches_only !== undefined) el('compare-mismatches-only').checked = args.mismatches_only;
    selectStage('compare');
    const data = await runCompare();
    return data?.ok ? comparison() : failure('calculation_failed');
  }

  async function generate(args) {
    const step = args.step_minutes ?? (args.scene ? 1 : Number(el('movie-step-select').value));
    const frames = args.frames ?? (args.scene ? 120 : Number(el('movie-frames-input').value));
    if (frames < 10 || frames > 2000 || (IS_NATIVE && frames * step >= 20000)) return failure('invalid_settings');
    let date = args.start_date, time = args.start_time, focus, side = args.side, basis;
    if (args.scene) {
      const data = currentReplay();
      if (!data) return failure('no_replay');
      const summary = replay(data, state.activeSimulationMode);
      if (summary.partial && args.scene === 'largest_drawdown') return failure('no_scene');
      if (args.scene === 'largest_drawdown') {
        if (summary.drawdown_fraction > 0) focus = summary.trough_ms;
        basis = summary.basis;
      } else {
        const kind = args.scene === 'first_entry' ? 'entry' : 'close';
        const event = events(data, side).find(item => eventKind(item) === kind);
        focus = stamp(event);
        side = event?.side;
      }
      if (!numeric(focus)) return failure('no_scene');
      const start = new Date(Math.max(summary.start_ms ?? snapshot().start_ms ?? 0,
        focus - Math.floor(frames / 2) * step * 60000)).toISOString();
      date = start.slice(0, 10);
      time = start.slice(11, 16);
    }
    invalidateMovieRequest();
    if (args.scene) el('movie-engine-select').value = state.activeSimulationMode;
    if (date) el('movie-start-date-input').value = date;
    if (time) el('movie-start-time-input').value = time;
    if (side) el('movie-side-select').value = side;
    el('movie-step-select').value = step;
    syncMovieDurationOptions();
    el('movie-duration-select').value = 'Custom (Frames)';
    el('movie-frames-input').value = frames;
    selectStage('movie');
    const data = await buildMovieFrames();
    if (!data?.ok) return failure('calculation_failed');
    if (!await state.moviePlotReady) return failure('playback_failed');
    if (state.completedMovie !== movieRequestGeneration || data !== lastMovieData) return failure('stale');
    const result = movieInfo();
    if (basis) result.basis = basis;
    if (focus !== undefined) {
      result.focus_ms = focus;
      if (!(result.start_ms <= focus && focus < result.end_ms + step * 60000)) result.partial = true;
    }
    return result;
  }
  async function movie(args) {
    if (args.operation === 'generate') return generate(args);
    if (!currentMovie()) return failure('no_movie');
    selectStage('movie');
    if (args.operation === 'export_mp4') {
      const bytes = await exportMovieMp4();
      return bytes && lastMovieExportUrl ? {...movieInfo(), bytes} : failure('export_failed');
    }
    const data = lastMovieData;
    if (!await state.moviePlotReady || data !== lastMovieData || !currentMovie()) return failure('playback_failed');
    const pause = args.operation === 'pause';
    const buttons = lastMovieFigureSpec.layout.updatemenus[0].buttons;
    const button = buttons.find(item => item.label === (pause ? 'Pause' : 'Play'));
    const animation = Plotly.animate('movie-plot', ...button.args);
    moviePlaybackPaused = pause;
    if (pause) await animation;
    else animation.catch(() => {
      // Plotly rejects interrupted playback, including when Pause is clicked.
      if (data === lastMovieData && !moviePlaybackPaused) moviePlaybackPaused = true;
    });
    return movieInfo();
  }

  const handlers = {inspect_strategy_explorer: inspect, configure_strategy_explorer: configure,
    simulate_strategy_explorer: simulate, compare_strategy_explorer: compare, strategy_explorer_movie: movie};
  window.PBGUI_AI_PAGE_ACTIONS = Object.entries(handlers).map(([id, handle]) => ({
    id, entity_kind: 'strategy_explorer',
    async run(name, target, payload) {
      if (name !== entity().name) return failure('stale');
      if (!state.config || !state.snapshot || !state.markets) return failure('unavailable');
      if (running || simulationActionBusy || movieAbortController || movieExportAbortController ||
          rawConfigDirty || state.marketsDirty || strategyRefreshRecoveryPending || Object.keys(explorerRequests).length) {
        return failure('busy');
      }
      if (state.snapshotRevision !== configRevision) return failure('stale');
      running = new AbortController();
      try {
        return await handle(payload.arguments || {});
      } catch (error) {
        if (error?.name === 'AbortError') return failure('stale');
        setMessages([{level: 'warning', text: 'The requested Strategy Explorer action could not be completed.'}]);
        return failure('calculation_failed');
      } finally {
        running = null;
      }
    }
  }));
})();
