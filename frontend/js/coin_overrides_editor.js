/**
 * Coin Overrides Editor Module — per-coin parameter overrides for passivbot.
 *
 * Usage:
 *   coinOvInit('coin-overrides-container', { apiBase: API_BASE })
 *   coinOvLoad(cfg)          // populate from config
 *   coinOvCollect()          // → { coin_overrides } or {}
 *   coinOvSetCoins(coins)    // update available coins from approved list
 *
 * Depends on parent page providing: apiFetch(), toast(), esc(), toggleExpander()
 * Design pattern: mirrors suite_editor.js — uses .tbl, .act-btn, .form-group
 */

/* ── State ──────────────────────────────────────────────────── */
var _covState = {
  overrides: {},        // { COIN: { bot: { long: {...}, short: {...} }, live: {...} } }
  editCoin: null,       // coin currently being edited (null = none)
  allowedParams: null,  // { bot: { long: {...}, short: {...} }, live: {...} } from API
  allowedParamsError: '',
  context: { hslSignalMode: '', strategyKind: '' },
  contextAware: false,
  metadataGeneration: 0,
  availableCoins: [],   // populated from approved coins
  marketLabels: {},
  containerId: '',
  apiBase: '',
  configName: '',       // current config folder name (for override_config_path lookups)
  overrideConfigs: {},  // cache: { COIN: { long: {...}, short: {...} } } loaded from override files
  deferConfigFileWrites: false,
  preserveMarketIdentifiers: false,
  pendingConfigFileWrites: {},
  loadGeneration: 0,
  request: null,
  inlineOnly: false,          // no override_config_path files: inline patches only
  staticAllowedParams: false, // allowedParams supplied by the page instead of /override-params
  runtimeLabel: 'PB8',
};

function _covRequest(path, options) {
  var request = _covState.request || (typeof apiFetch === 'function' ? apiFetch : null);
  if (!request) return Promise.reject(new Error('Coin override request client is unavailable'));
  return Promise.resolve(request(path, options)).then(function(response) {
    if (!response || typeof response.json !== 'function') return response || {};
    return response.json().then(function(payload) {
      if (!response.ok) throw new Error((payload && payload.detail) || ('HTTP ' + response.status));
      return payload || {};
    });
  });
}

function _covNotifyStructuredSync() {
  if (typeof scheduleStructuredEditorSync === 'function') {
    scheduleStructuredEditorSync();
  }
}

function _covEnsureValidationStyles() {
  if (document.getElementById('cov-json-validation-style')) return;
  var style = document.createElement('style');
  style.id = 'cov-json-validation-style';
  style.textContent = [
    'textarea.cov-json-invalid,textarea.cov-json-invalid:focus{border-color:var(--red,#ff4b4b)!important;}',
    '.cov-json-status{display:none;margin-top:4px;font-size:var(--fs-sm,13px);line-height:1.35;}',
    '.cov-json-status.error{display:block;padding:6px 10px;border:1px solid rgba(255,75,75,.35);border-radius:4px;background:rgba(55,20,20,.84);color:var(--red,#ff4b4b);}',
    '.cov-json-status-main{font-weight:600;}',
    '.cov-json-status-meta{margin-top:2px;color:#ffb3b3;}',
    '.cov-json-status-actions{margin-top:8px;}',
    '.cov-json-status-btn{height:26px;padding:0 10px;border:1px solid rgba(255,75,75,.45);border-radius:4px;background:rgba(255,255,255,.04);color:#ffe7e7;cursor:pointer;font-size:var(--fs-sm,13px);}',
    '.cov-json-status-btn:hover{background:rgba(255,255,255,.08);}',
    '.cov-json-highlight-wrap{position:relative;width:100%;min-width:0;}',
    '.cov-json-highlight-wrap textarea{display:block;width:100%;min-width:0;}',
    '.cov-json-highlight-pre{display:none;}'
  ].join('');
  document.head.appendChild(style);
}

function _covFormatJsonParseMessage(message) {
  if (!message) return 'Invalid JSON';
  return String(message)
    .replace(/\s+at position \d+(?:\s+\(line \d+ column \d+\))?/i, '')
    .replace(/^JSON\.parse:\s*/i, '')
    .trim();
}

function _covGetLineColumnFromPos(raw, pos) {
  if (!Number.isFinite(pos) || pos < 0) return { line: null, column: null };
  var line = 1;
  var column = 1;
  var limit = Math.min(pos, raw.length);
  for (var i = 0; i < limit; i++) {
    if (raw.charCodeAt(i) === 10) {
      line += 1;
      column = 1;
    } else {
      column += 1;
    }
  }
  return { line: line, column: column };
}

function _covGetJsonErrorLocation(raw, error) {
  var message = error && error.message ? error.message : String(error || '');
  var lineColMatch = message.match(/line\s+(\d+)\s+column\s+(\d+)/i);
  if (lineColMatch) {
    return {
      line: parseInt(lineColMatch[1], 10),
      column: parseInt(lineColMatch[2], 10),
    };
  }
  var posMatch = message.match(/position\s+(\d+)/i);
  if (!posMatch) return { line: null, column: null };
  return _covGetLineColumnFromPos(raw, parseInt(posMatch[1], 10));
}

function _covFindJsonSyntaxError(raw) {
  var text = typeof raw === 'string' ? raw : '';
  var idx = 0;
  var len = text.length;

  function fail(pos, message) { throw { pos: pos, message: message }; }
  function skipWhitespace() {
    while (idx < len) {
      var ch = text.charCodeAt(idx);
      if (ch === 9 || ch === 10 || ch === 13 || ch === 32) idx += 1;
      else break;
    }
  }
  function parseValue() {
    skipWhitespace();
    if (idx >= len) fail(idx, 'Unexpected end of JSON');
    var ch = text[idx];
    if (ch === '{') return parseObject();
    if (ch === '[') return parseArray();
    if (ch === '"') return parseString();
    if (ch === '-' || (ch >= '0' && ch <= '9')) return parseNumber();
    if (text.slice(idx, idx + 4) === 'true') { idx += 4; return; }
    if (text.slice(idx, idx + 5) === 'false') { idx += 5; return; }
    if (text.slice(idx, idx + 4) === 'null') { idx += 4; return; }
    fail(idx, 'Unexpected token');
  }
  function parseString() {
    idx += 1;
    while (idx < len) {
      var ch = text[idx];
      if (ch === '"') { idx += 1; return; }
      if (ch === '\\') {
        idx += 1;
        if (idx >= len) fail(idx, 'Unterminated escape sequence in string');
        var escCh = text[idx];
        if ('"\\/bfnrt'.indexOf(escCh) >= 0) { idx += 1; continue; }
        if (escCh === 'u') {
          idx += 1;
          for (var i = 0; i < 4; i++) {
            var code = text[idx + i];
            if (!code || !/[0-9a-fA-F]/.test(code)) fail(idx + i, 'Invalid Unicode escape in string');
          }
          idx += 4;
          continue;
        }
        fail(idx, 'Invalid escape sequence in string');
      }
      if (ch === '\n' || ch === '\r') fail(idx, 'Unterminated string literal');
      idx += 1;
    }
    fail(idx, 'Unterminated string literal');
  }
  function parseNumber() {
    if (text[idx] === '-') idx += 1;
    if (idx >= len) fail(idx, 'Invalid number');
    if (text[idx] === '0') idx += 1;
    else if (text[idx] >= '1' && text[idx] <= '9') while (idx < len && text[idx] >= '0' && text[idx] <= '9') idx += 1;
    else fail(idx, 'Invalid number');
    if (text[idx] === '.') {
      idx += 1;
      if (idx >= len || text[idx] < '0' || text[idx] > '9') fail(idx, 'Invalid number');
      while (idx < len && text[idx] >= '0' && text[idx] <= '9') idx += 1;
    }
    if (text[idx] === 'e' || text[idx] === 'E') {
      idx += 1;
      if (text[idx] === '+' || text[idx] === '-') idx += 1;
      if (idx >= len || text[idx] < '0' || text[idx] > '9') fail(idx, 'Invalid number exponent');
      while (idx < len && text[idx] >= '0' && text[idx] <= '9') idx += 1;
    }
  }
  function parseArray() {
    idx += 1;
    skipWhitespace();
    if (idx >= len) fail(idx, 'Unterminated array');
    if (text[idx] === ']') { idx += 1; return; }
    while (idx < len) {
      parseValue();
      skipWhitespace();
      if (idx >= len) fail(idx, 'Unterminated array');
      if (text[idx] === ',') {
        idx += 1;
        skipWhitespace();
        if (idx >= len) fail(idx, 'Unexpected end of JSON after array comma');
        if (text[idx] === ']') fail(idx, 'Expected value after array comma');
        continue;
      }
      if (text[idx] === ']') { idx += 1; return; }
      fail(idx, 'Expected comma or closing bracket after array element');
    }
    fail(idx, 'Unterminated array');
  }
  function parseObject() {
    idx += 1;
    skipWhitespace();
    if (idx >= len) fail(idx, 'Unterminated object');
    if (text[idx] === '}') { idx += 1; return; }
    while (idx < len) {
      skipWhitespace();
      if (text[idx] !== '"') fail(idx, 'Expected double-quoted property name in JSON');
      parseString();
      skipWhitespace();
      if (idx >= len || text[idx] !== ':') fail(idx, 'Expected colon after property name');
      idx += 1;
      parseValue();
      skipWhitespace();
      if (idx >= len) fail(idx, 'Unterminated object');
      if (text[idx] === ',') {
        idx += 1;
        skipWhitespace();
        if (idx >= len) fail(idx, 'Unexpected end of JSON after object comma');
        if (text[idx] === '}') fail(idx, 'Expected property name after object comma');
        continue;
      }
      if (text[idx] === '}') { idx += 1; return; }
      fail(idx, 'Expected comma or closing brace after property value');
    }
    fail(idx, 'Unterminated object');
  }

  try {
    skipWhitespace();
    parseValue();
    skipWhitespace();
    if (idx < len) fail(idx, 'Unexpected token after end of JSON');
    return null;
  } catch (error) {
    return error && Number.isFinite(error.pos) ? error : null;
  }
}

function _covValidateJsonText(raw, opts) {
  opts = opts || {};
  var text = typeof raw === 'string' ? raw : '';
  if (!text.trim()) {
    return opts.allowEmpty ? { parsed: null, error: null } : {
      parsed: null,
      error: { line: 1, column: 1, message: opts.emptyMessage || 'JSON cannot be empty' }
    };
  }
  try {
    var parsed = JSON.parse(text);
    if (opts.expectObject && (!parsed || typeof parsed !== 'object' || Array.isArray(parsed))) {
      return {
        parsed: null,
        error: { line: null, column: null, message: 'Top-level JSON value must be an object' }
      };
    }
    return { parsed: parsed, error: null };
  } catch (error) {
    var location = _covGetJsonErrorLocation(text, error);
    var fallbackError = (!location.line || !location.column) ? _covFindJsonSyntaxError(text) : null;
    if (fallbackError) {
      location = _covGetLineColumnFromPos(text, fallbackError.pos);
    }
    return {
      parsed: null,
      error: {
        line: location.line,
        column: location.column,
        message: fallbackError && fallbackError.message ? fallbackError.message : _covFormatJsonParseMessage(error && error.message ? error.message : error),
      }
    };
  }
}

function _covGetJsonLineDetail(raw, line, column) {
  if (!raw || !line || line < 1) return null;
  var lines = raw.split('\n');
  if (line > lines.length) return null;
  var lineText = lines[line - 1].replace(/\r$/, '');
  var safeColumn = Math.max(1, Math.min(column || 1, lineText.length + 1));
  var lineStart = 0;
  for (var i = 0; i < line - 1; i++) lineStart += lines[i].length + 1;
  var lineEnd = lineStart + lineText.length;
  return {
    line: line,
    selectionStart: Math.max(lineStart, Math.min(lineEnd, lineStart + safeColumn - 1)),
    selectionEnd: lineEnd,
  };
}

function _covCfgTextarea(side) {
  return document.getElementById('cov-cfg-' + side);
}

function _covCfgStatusEl(side) {
  return document.getElementById('cov-cfg-' + side + '-status');
}

function _covEnsureCfgHighlightOverlay(textarea) {
  if (!textarea) return null;
  var anchor = window.PBGuiEditorShared && window.PBGuiEditorShared.captureTextareaAnchor
    ? window.PBGuiEditorShared.captureTextareaAnchor(textarea)
    : null;
  var wrapper = textarea.parentNode;
  if (!wrapper || !wrapper.classList || !wrapper.classList.contains('cov-json-highlight-wrap')) {
    var parent = textarea.parentNode;
    var nextWrapper = document.createElement('div');
    nextWrapper.className = 'cov-json-highlight-wrap';
    parent.insertBefore(nextWrapper, textarea);
    nextWrapper.appendChild(textarea);
    wrapper = nextWrapper;
  }
  var pre = textarea._covJsonHighlightPre || wrapper.querySelector('.cov-json-highlight-pre');
  if (!pre) {
    var cs = window.getComputedStyle(textarea);
    pre = document.createElement('pre');
    pre.className = 'cov-json-highlight-pre';
    pre.setAttribute('aria-hidden', 'true');
    pre.style.cssText = [
      'position:absolute', 'top:0', 'left:0', 'right:0', 'bottom:0',
      'margin:0',
      'padding:' + cs.padding,
      'font-family:' + cs.fontFamily,
      'font-size:' + cs.fontSize,
      'line-height:' + cs.lineHeight,
      'white-space:pre-wrap',
      'word-wrap:break-word',
      'overflow:hidden',
      'pointer-events:none',
      'background:transparent',
      'border:1px solid transparent',
      'box-sizing:border-box',
      'color:transparent',
      'z-index:0'
    ].join(';');
    wrapper.insertBefore(pre, textarea);
    textarea.style.cssText += ';position:relative;z-index:1;background:transparent;caret-color:' + cs.color;
    textarea.addEventListener('scroll', function() {
      if (textarea._covJsonHighlightPre) textarea._covJsonHighlightPre.scrollTop = textarea.scrollTop;
    });
  }
  textarea._covJsonHighlightPre = pre;
  if (window.PBGuiEditorShared && window.PBGuiEditorShared.restoreTextareaAnchor) {
    window.PBGuiEditorShared.restoreTextareaAnchor(textarea, anchor);
  }
  return pre;
}

function _covRenderCfgHighlight(textarea) {
  if (!textarea) return;
  var pre = _covEnsureCfgHighlightOverlay(textarea);
  if (!pre) return;
  var errorLine = textarea._covJsonValidationError ? textarea._covJsonValidationError.line : null;
  if (!errorLine) {
    pre.innerHTML = '';
    pre.style.display = 'none';
    textarea.style.background = '';
    textarea.style.color = '';
    textarea.style.caretColor = '';
    textarea.style.position = '';
    textarea.style.zIndex = '';
    return;
  }
  try {
    var cs = window.getComputedStyle(textarea);
    pre.innerHTML = (textarea.value || '').split('\n').map(function(line, index) {
      var styles = ['display:block'];
      if (errorLine === index + 1) {
        styles.push('box-shadow:inset 3px 0 0 rgba(255,75,75,0.95)', 'background:rgba(255,75,75,0.16)', 'border-radius:2px');
      }
      return '<span style="' + styles.join(';') + '">' + (esc(line) || '&nbsp;') + '</span>';
    }).join('');
    textarea.style.position = 'relative';
    textarea.style.zIndex = '1';
    textarea.style.background = 'transparent';
    textarea.style.color = cs.color;
    textarea.style.caretColor = cs.color;
    pre.style.display = 'block';
    pre.style.height = textarea.offsetHeight + 'px';
    pre.scrollTop = textarea.scrollTop;
  } catch (e) {
    pre.innerHTML = '';
    pre.style.display = 'none';
    textarea.style.color = '';
    textarea.style.background = '';
    textarea.style.caretColor = '';
    textarea.style.position = '';
    textarea.style.zIndex = '';
  }
}

function _covSetCfgJsonValidationState(side, error) {
  var textarea = _covCfgTextarea(side);
  var statusEl = _covCfgStatusEl(side);
  if (!textarea || !statusEl) return;
  textarea.classList.toggle('cov-json-invalid', !!error);
  textarea._covJsonValidationError = error || null;
  if (!error) {
    statusEl.innerHTML = '';
    statusEl.className = 'cov-json-status';
    window.PBGuiEditorShared.clearFixedValidationStatus('cov-cfg-' + side);
  } else {
    var summary = 'Coin Override ' + side + ' JSON is invalid';
    if (error.line != null && error.column != null) {
      summary += ' at line ' + error.line + ', column ' + error.column;
    }
    statusEl.innerHTML = '';
    statusEl.className = 'cov-json-status';
    window.PBGuiEditorShared.setFixedValidationStatus('cov-cfg-' + side, {
      summary: summary,
      message: error.message || '',
      actionLabel: error.line != null ? 'Reveal line in editor' : '',
      action: error.line != null ? function() { covRevealCfgJsonError(side); } : null,
    });
  }
  _covRenderCfgHighlight(textarea);
}

function _covValidateCfgJsonField(side) {
  var textarea = _covCfgTextarea(side);
  if (!textarea) return { parsed: null, error: null };
  var validation = _covValidateJsonText(textarea.value, {
    expectObject: true,
    allowEmpty: true,
  });
  _covSetCfgJsonValidationState(side, validation.error);
  return validation;
}

function _covBindCfgJsonValidation() {
  ['long', 'short'].forEach(function(side) {
    var textarea = _covCfgTextarea(side);
    if (!textarea || textarea.dataset.covJsonValidationBound) return;
    textarea.dataset.covJsonValidationBound = '1';
    textarea.addEventListener('input', function() {
      covAutoResizeCfgTa(textarea);
      _covValidateCfgJsonField(side);
    });
    textarea.addEventListener('blur', function() {
      _covValidateCfgJsonField(side);
    });
    _covValidateCfgJsonField(side);
  });
}

function covRevealCfgJsonError(side) {
  var textarea = _covCfgTextarea(side);
  if (!textarea || !textarea._covJsonValidationError) return;
  var detail = _covGetJsonLineDetail(textarea.value || '', textarea._covJsonValidationError.line, textarea._covJsonValidationError.column);
  textarea.focus();
  if (!detail) return;
  try {
    textarea.setSelectionRange(detail.selectionStart, detail.selectionEnd);
  } catch (e) {}
  var style = window.getComputedStyle(textarea);
  var lineHeight = parseFloat(style.lineHeight) || 20;
  var paddingTop = parseFloat(style.paddingTop) || 0;
  textarea.scrollTop = Math.max(0, (detail.line - 2) * lineHeight);
  var targetTop = window.scrollY + textarea.getBoundingClientRect().top + paddingTop + Math.max(0, detail.line - 2) * lineHeight - 120;
  window.scrollTo({ top: Math.max(0, targetTop), behavior: 'smooth' });
}

/* ── Init ───────────────────────────────────────────────────── */
// PB9 also registers fields that exist only inside coin_overrides.<coin>.
function _covPb9Params(fields, coinHsl) {
  var allowed = {bot: {long: {}, short: {}}, live: {}};
  fields.forEach(function(field) {
    var policy = field.coinOverride || field.coin_override;
    if (policy !== 'allowed' && !(coinHsl && policy === 'coin HSL scope only')) return;
    var path = field.path;
    if (path[0] === 'coin_overrides' && path[1] === '*') path = path.slice(2);
    if (!path.every(function(part) {
      return typeof part === 'string' && /^[a-zA-Z0-9_]+$/.test(part) &&
        !['__proto__', 'prototype', 'constructor'].includes(part);
    })) return;
    var live = path[0] === 'live';
    if (!live && !(path[0] === 'bot' && ['long', 'short'].includes(path[1]))) return;
    var key = path.slice(live ? 1 : 2).join('.');
    if (!key) return;
    var types = field.types || [];
    var type = 'string';
    if (types.includes('array') || types.includes('object')) type = 'json';
    else if (types.includes('boolean')) type = 'boolean';
    else if (types.includes('integer') || types.includes('float')) type = field.nullable ? 'number_or_null' : 'number';
    var entry = {type: type};
    if (field.default !== undefined) entry.default = field.default;
    var target = live ? allowed.live : allowed.bot[path[1]];
    target[key] = entry;
  });
  return allowed;
}

function _covSyncPb9Scope(config) {
  if (!_covState.pb9Fields || !config) return;
  var scope = _covGetNested(config, ['bot', 'portfolio', 'risk', 'hsl', 'scope']);
  var coinHsl = scope == null || scope === 'coin';
  if (coinHsl === _covState.coinHsl) return;
  _covState.coinHsl = coinHsl;
  coinOvSetAllowedParams(_covPb9Params(_covState.pb9Fields, coinHsl));
}

function coinOvInit(containerId, opts) {
  _covState.containerId = containerId;
  _covState.apiBase = (opts && opts.apiBase) || '';
  _covState.deferConfigFileWrites = !!(opts && opts.deferConfigFileWrites);
  _covState.preserveMarketIdentifiers = !!(opts && opts.preserveMarketIdentifiers);
  _covState.request = opts && typeof opts.request === 'function' ? opts.request : null;
  _covState.contextAware = !!(opts && opts.context);
  if (opts && opts.context) {
    _covState.context = {
      hslSignalMode: String(opts.context.hslSignalMode || ''),
      strategyKind: String(opts.context.strategyKind || '')
    };
  }
  _covState.inlineOnly = !!(opts && opts.inlineOnly);
  _covState.runtimeLabel = (opts && opts.runtimeLabel) || 'PB8';
  _covState.staticAllowedParams = false;
  _covEnsureValidationStyles();
  _covState.pb9Fields = opts && opts.pb9Fields;
  _covState.coinHsl = null;
  if (_covState.pb9Fields) {
    _covSyncPb9Scope({});
    return;
  }
  if (opts && opts.allowedParams) {
    coinOvSetAllowedParams(opts.allowedParams);
    return;
  }
  _fetchAllowedParams();
}

/** Use page-supplied override parameter metadata instead of the /override-params lookup. */
function coinOvSetAllowedParams(params) {
  _covState.metadataGeneration += 1;
  _covState.staticAllowedParams = true;
  _covState.allowedParams = JSON.parse(JSON.stringify(params || {}));
  _covState.allowedParamsError = '';
  if (_covState.editCoin) _covRender();
}

function _fetchAllowedParams() {
  var generation = ++_covState.metadataGeneration;
  _covState.allowedParams = null;
  _covState.allowedParamsError = '';
  var context = _covState.context || {};
  if (_covState.contextAware && (!context.hslSignalMode || !context.strategyKind)) {
    _covState.allowedParams = {};
    _covState.allowedParamsError = 'Override context is unavailable';
    if (_covState.editCoin) _covRender();
    return Promise.resolve({});
  }
  var query = _covState.contextAware
    ? '?hsl_signal_mode=' + encodeURIComponent(context.hslSignalMode) + '&strategy_kind=' + encodeURIComponent(context.strategyKind)
    : '';
  return _covRequest('/override-params' + query).then(function(data) {
    if (generation !== _covState.metadataGeneration) return _covState.allowedParams || {};
    var params = data && data.params;
    if (!params || typeof params !== 'object' || Array.isArray(params)) {
      throw new Error('Override parameter metadata is invalid');
    }
    _covState.allowedParams = params;
    if (_covState.editCoin) _covRender();
    return params;
  }).catch(function(error) {
    if (generation !== _covState.metadataGeneration) return _covState.allowedParams || {};
    _covState.allowedParams = {};
    _covState.allowedParamsError = (error && error.message) || 'Override parameters could not be loaded';
    if (_covState.editCoin) _covRender();
    return {};
  });
}

function coinOvSetContext(context) {
  if (_covState.staticAllowedParams) return Promise.resolve(_covState.allowedParams || {});
  var next = {
    hslSignalMode: String((context && context.hslSignalMode) || ''),
    strategyKind: String((context && context.strategyKind) || '')
  };
  if (next.hslSignalMode === _covState.context.hslSignalMode &&
      next.strategyKind === _covState.context.strategyKind) return Promise.resolve(_covState.allowedParams || {});
  if (_covState.editCoin && _covSaveEdit() === false) return Promise.resolve(_covState.allowedParams || {});
  _covState.context = next;
  _covState.contextAware = true;
  return _fetchAllowedParams();
}

/* ── Load from config ───────────────────────────────────────── */
function coinOvLoad(cfg, opts) {
  _covState.loadGeneration += 1;
  var preservePending = !!(opts && opts.preservePending);
  var previousPaths = {};
  Object.keys(_covState.overrides || {}).forEach(function(coin) {
    previousPaths[coin] = (_covState.overrides[coin] || {}).override_config_path || '';
  });
  _covState.overrides = {};
  _covState.editCoin = null;
  _covSyncPb9Scope(cfg);
  if (!preservePending) {
    _covState.overrideConfigs = {};
    _covState.pendingConfigFileWrites = {};
  }
  var co = (cfg && cfg.coin_overrides) || {};
  for (var coin in co) {
    if (!co.hasOwnProperty(coin)) continue;
    var norm = _covNormalizeCoin(coin);
    if (_covState.overrides[norm]) {
      if (_covState.preserveMarketIdentifiers) {
        throw new Error('Duplicate PB8 market identifier after trimming: ' + norm);
      }
      // Duplicate after normalization — short name wins, merge missing keys only
      var existing = _covState.overrides[norm];
      var incoming = co[coin];
      // Only add keys from the long-name entry that don't already exist
      if (incoming.bot) {
        if (!existing.bot) existing.bot = {};
        ['long','short'].forEach(function(s) {
          if (incoming.bot[s] && !existing.bot[s]) existing.bot[s] = JSON.parse(JSON.stringify(incoming.bot[s]));
        });
      }
      if (incoming.live && !existing.live) existing.live = JSON.parse(JSON.stringify(incoming.live));
    } else {
      var data = JSON.parse(JSON.stringify(co[coin]));
      _covState.overrides[norm] = data;
    }
  }
  if (preservePending) {
    Object.keys(_covState.overrideConfigs).forEach(function(coin) {
      var override = _covState.overrides[coin];
      if (!override || previousPaths[coin] !== (override.override_config_path || '')) {
        delete _covState.overrideConfigs[coin];
      }
    });
    Object.keys(_covState.pendingConfigFileWrites).forEach(function(coin) {
      var override = _covState.overrides[coin];
      var pending = _covState.pendingConfigFileWrites[coin];
      if (!override || !pending || override.override_config_path !== pending.filename) {
        delete _covState.pendingConfigFileWrites[coin];
        delete _covState.overrideConfigs[coin];
      }
    });
  }
  _covRender();
}

/* ── Coin name normalizer ───────────────────────────────────── */
/** Normalize exchange symbol to short coin name (e.g. HYPEUSDT → HYPE, 1000BONKUSDT → BONK). */
function _covNormalizeCoin(symbol) {
  if (!symbol) return symbol;
  if (_covState.preserveMarketIdentifiers) return String(symbol).trim();
  var s = symbol.toUpperCase();
  // Strip quote suffixes
  var quotes = ['USDT', 'USDC', 'BUSD', 'USD'];
  for (var i = 0; i < quotes.length; i++) {
    if (s.length > quotes[i].length && s.endsWith(quotes[i])) {
      s = s.slice(0, -quotes[i].length);
      break;
    }
  }
  // Strip powers-of-ten prefix (1000, 100, 10)
  var m = s.match(/^(10+)([A-Z].*)/);
  if (m) s = m[2];
  // Strip Hyperliquid k-prefix (kSHIB → SHIB)
  if (s.length > 1 && s[0] === 'K' && s[1] !== 'K') {
    var tail = s.slice(1);
    // Only strip if the tail looks like a pure uppercase coin name
    if (/^[A-Z]+$/.test(tail)) s = tail;
  }
  return s;
}

/* ── Update available coins ─────────────────────────────────── */
function coinOvSetCoins(coins, labels) {
  _covState.availableCoins = (coins || []).filter(function(c) { return c !== 'all'; }).sort();
  _covState.marketLabels = labels && typeof labels === 'object' ? Object.assign({}, labels) : {};
  _covRender();
}

/** Set the current config folder name (needed for loading override_config_path files) */
function coinOvSetConfigName(name) {
  var nextName = name || '';
  if (_covState.configName !== nextName) {
    _covState.configName = nextName;
    _covState.loadGeneration += 1;
  }
}

/** Preload override_config_path file contents, e.g. from an editor draft. */
function coinOvSetOverrideConfigs(configs, opts) {
  configs = configs || {};
  for (var coin in configs) {
    if (!configs.hasOwnProperty(coin)) continue;
    var normalizedCoin = _covNormalizeCoin(coin);
    var payload = JSON.parse(JSON.stringify(configs[coin] || {}));
    _covState.overrideConfigs[normalizedCoin] = payload;
    var override = _covState.overrides[normalizedCoin];
    if (opts && opts.markPending && override && override.override_config_path) {
      _covState.pendingConfigFileWrites[normalizedCoin] = {
        filename: override.override_config_path,
        config: JSON.parse(JSON.stringify(payload))
      };
    }
  }
}

/** Load an override config file for a coin. Returns a promise resolving to the raw file dict.
 *  Preserves the complete document so ignored and non-override fields are not lost. */
function _covLoadOverrideFile(coin) {
  var data = _covState.overrides[coin];
  if (!data || !data.override_config_path || !_covState.configName) {
    return Promise.resolve(null);
  }
  // Check cache
  if (_covState.overrideConfigs[coin] !== undefined) return Promise.resolve(_covState.overrideConfigs[coin]);
  var filename = data.override_config_path;
  var generation = _covState.loadGeneration;
  var configName = _covState.configName;
  return _covRequest('/override-config/' + encodeURIComponent(_covState.configName) + '/' + encodeURIComponent(filename))
    .then(function(resp) {
      var cfg = resp.config || {};
      var current = _covState.overrides[coin];
      if (generation === _covState.loadGeneration && configName === _covState.configName && current && current.override_config_path === filename) {
        _covState.overrideConfigs[coin] = cfg;
      }
      return cfg;
    })
    .catch(function(error) {
      var current = _covState.overrides[coin];
      if (generation === _covState.loadGeneration && configName === _covState.configName && current && current.override_config_path === filename) {
        _covState.overrideConfigs[coin] = { __pbgui_load_error__: (error && error.message) || 'Override file could not be loaded' };
      }
      return _covState.overrideConfigs[coin];
    });
}

/** Filter an override config dict to only allowed bot.long/bot.short params. */
function _covFilterOverrideConfig(cfg) {
  var allowed = _covState.allowedParams;
  if (!cfg || !allowed || !allowed.bot) return cfg;
  var result = {};
  var sides = ['long', 'short'];
  for (var i = 0; i < sides.length; i++) {
    var side = sides[i];
    var src = (cfg.bot && cfg.bot[side]) ? cfg.bot[side] : null;
    if (!src) continue;
    /* unwrap: if a side contains a full passivbot config (has bot.long/bot.short)
       extract the actual side params from within */
    if (src.bot && typeof src.bot === 'object' && src.bot[side]) {
      src = src.bot[side];
    }
    var keys = (allowed.bot[side]) ? allowed.bot[side] : {};
    var flatSource = _covFlattenForAllowed(src, keys);
    var filtered = {};
    for (var k in flatSource) {
      if (flatSource.hasOwnProperty(k) && keys.hasOwnProperty(k)) {
        _covSetDotted(filtered, k, flatSource[k]);
      }
    }
    if (Object.keys(filtered).length > 0) {
      if (!result.bot) result.bot = {};
      result.bot[side] = filtered;
    }
  }
  return result;
}

/* ── Collect → config ───────────────────────────────────────── */
function coinOvCollect(config) {
  if (_covState.editCoin && _covSaveEdit() === false) {
    throw new Error('Coin override values are invalid');
  }
  _covSyncPb9Scope(config);
  var ov = _covState.overrides;
  if (Object.keys(ov).length === 0) return {};
  return { coin_overrides: JSON.parse(JSON.stringify(ov)) };
}

function coinOvFlushPendingFiles(configName) {
  if (!_covState.deferConfigFileWrites) return Promise.resolve({ ok: true });
  var targetName = configName || _covState.configName;
  var pending = _covState.pendingConfigFileWrites || {};
  var coins = Object.keys(pending);
  if (!targetName || !coins.length) return Promise.resolve({ ok: true });
  var writes = coins.map(function(coin) {
    var item = pending[coin];
    return _covRequest('/override-config/' + encodeURIComponent(targetName) + '/' + encodeURIComponent(item.filename), {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(item.config)
    });
  });
  return Promise.all(writes).then(function() {
    coins.forEach(function(coin) { delete _covState.pendingConfigFileWrites[coin]; });
    return { ok: true };
  });
}

function coinOvSnapshotPendingFiles() {
  var pending = _covState.pendingConfigFileWrites || {};
  var snapshot = { files: {}, entries: {} };
  Object.keys(pending).forEach(function(coin) {
    var item = pending[coin];
    if (!item || !item.filename || !item.config) return;
    if (snapshot.files[item.filename] !== undefined) {
      throw new Error('Multiple coin overrides use ' + item.filename);
    }
    snapshot.files[item.filename] = JSON.parse(JSON.stringify(item.config));
    snapshot.entries[coin] = JSON.parse(JSON.stringify(item));
  });
  return snapshot;
}

function coinOvAcknowledgePendingFiles(snapshot) {
  var entries = (snapshot && snapshot.entries) || {};
  Object.keys(entries).forEach(function(coin) {
    var current = _covState.pendingConfigFileWrites[coin];
    if (current && JSON.stringify(current) === JSON.stringify(entries[coin])) {
      delete _covState.pendingConfigFileWrites[coin];
    }
  });
}

function coinOvSnapshotAllFiles() {
  var coins = Object.keys(_covState.overrides || {}).filter(function(coin) {
    return !!((_covState.overrides[coin] || {}).override_config_path);
  });
  return Promise.all(coins.map(function(coin) {
    return _covLoadOverrideFile(coin).then(function(payload) {
      var override = _covState.overrides[coin] || {};
      if (!payload || !override.override_config_path) {
        throw new Error('Override file for ' + coin + ' is unavailable');
      }
      return { filename: override.override_config_path, config: payload };
    });
  })).then(function(items) {
    var files = {};
    items.forEach(function(item) {
      if (files[item.filename] !== undefined) throw new Error('Multiple coin overrides use ' + item.filename);
      files[item.filename] = JSON.parse(JSON.stringify(item.config));
    });
    return files;
  });
}

/* ── Render ──────────────────────────────────────────────────── */
function _covRender() {
  var el = document.getElementById(_covState.containerId);
  if (!el) return;
  var ov = _covState.overrides;
  var count = Object.keys(ov).length;
  var isOpen = count > 0 ? ' open' : '';

  var h = '\x3Cdiv class="expander' + isOpen + '" id="exp-coin-ov">';
  h += '\x3Cdiv class="expander-header" onclick="toggleExpander(\'exp-coin-ov\')">';
  h += '\x3Cspan class="arrow">\u25B6\x3C/span> Coin Overrides';
  if (count > 0) {
    h += ' \x3Cspan style="color:var(--text-dim);font-size:var(--fs-xs);margin-left:6px">(' +
         count + ' coin' + (count > 1 ? 's' : '') + ')\x3C/span>';
  }
  h += '\x3C/div>';
  h += '\x3Cdiv class="expander-body">';

  /* Summary table */
  if (count > 0) {
    h += '\x3Ctable class="tbl" style="font-size:var(--fs-sm)">';
    h += '\x3Cthead>\x3Ctr>\x3Cth>Coin\x3C/th>\x3Cth>Overrides\x3C/th>\x3Cth style="width:100px">Actions\x3C/th>\x3C/tr>\x3C/thead>';
    h += '\x3Ctbody>';
    var coins = Object.keys(ov).sort();
    for (var i = 0; i < coins.length; i++) {
      var c = coins[i];
      var isEditing = (_covState.editCoin === c);
      var badge = _covBadge(ov[c]);
      var tooltipHtml = _covTooltipHtml(ov[c]);
      h += '\x3Ctr' + (isEditing ? ' style="background:rgba(77,166,255,.06)"' : '') + '>';
      h += '\x3Ctd style="font-weight:600" title="' + esc(c) + '">' + esc(_covState.marketLabels[c] || c) + '\x3C/td>';
      h += '\x3Ctd>\x3Cspan class="cov-badge" data-tooltip="' + tooltipHtml.replace(/"/g, '&quot;') + '">' + badge + '\x3C/span>\x3C/td>';
      h += '\x3Ctd>';
      h += '\x3Cbutton type="button" class="act-btn" onclick="coinOvEditAt(' + i + ')">' +
           (isEditing ? 'Editing' : 'Edit') + '\x3C/button> ';
      h += '\x3Cbutton type="button" class="act-btn act-btn-danger" onclick="coinOvRemoveAt(' + i + ')">\u00d7\x3C/button>';
      h += '\x3C/td>\x3C/tr>';
    }
    h += '\x3C/tbody>\x3C/table>';
  }

  /* Add coin — searchable dropdown (same as approved_coins) */
  h += '\x3Cdiv class="form-group" style="margin-top:var(--sp-sm);max-width:300px">';
  h += '\x3Clabel>\x3Cspan data-tip="Select a coin to add per-coin overrides.\nType to search the list.">Add coin\x3C/span>\x3C/label>';
  h += '\x3Cdiv class="ms-wrap" id="cov-coin-picker">';
  h += '\x3Cinput class="ms-input" id="cov-coin-input" placeholder="Type to search\u2026">';
  h += '\x3Cdiv class="ms-dropdown" id="cov-coin-dd">\x3C/div>';
  h += '\x3C/div>\x3C/div>';

  /* Edit area */
  if (_covState.editCoin) {
    h += _covEditHtml(_covState.editCoin);
  }

  h += '\x3C/div>\x3C/div>';
  el.innerHTML = h;

  /* Wire up coin picker search dropdown */
  _covWireCoinPicker();
  /* Wire up param picker search dropdowns */
  _covWireParamPickers();
  /* Auto-resize config file textareas if visible */
  ['cov-cfg-long','cov-cfg-short'].forEach(function(id) {
    var ta = document.getElementById(id);
    if (ta && ta.offsetParent !== null) covAutoResizeCfgTa(ta);
  });
  _covBindCfgJsonValidation();
}

/* ── Coin picker: searchable dropdown ────────────────────────── */
function _covWireCoinPicker() {
  var input = document.getElementById('cov-coin-input');
  var dd = document.getElementById('cov-coin-dd');
  if (!input || !dd) return;
  var hiIdx = -1;

  input.addEventListener('focus', function() { _covShowCoinDd(''); });
  input.addEventListener('input', function() { hiIdx = -1; _covShowCoinDd(this.value); });
  input.addEventListener('blur', function() {
    setTimeout(function() { dd.classList.remove('open'); hiIdx = -1; }, 150);
  });
  input.addEventListener('keydown', function(e) {
    if (!dd.classList.contains('open')) return;
    var items = dd.querySelectorAll('.ms-option');
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      if (!items.length) return;
      if (e.key === 'ArrowDown') hiIdx = hiIdx < items.length - 1 ? hiIdx + 1 : 0;
      else hiIdx = hiIdx > 0 ? hiIdx - 1 : items.length - 1;
      items.forEach(function(el, i) {
        if (i === hiIdx) { el.classList.add('highlighted'); el.scrollIntoView({block:'nearest'}); }
        else el.classList.remove('highlighted');
      });
    } else if (e.key === 'Enter') {
      e.preventDefault();
      var val = null;
      if (items.length === 1) val = items[0].getAttribute('data-val');
      else if (hiIdx >= 0 && hiIdx < items.length) val = items[hiIdx].getAttribute('data-val');
      if (val) _covPickCoin(val);
    }
  });
}

function _covShowCoinDd(filter) {
  var dd = document.getElementById('cov-coin-dd');
  if (!dd) return;
  var ov = _covState.overrides;
  var rawFilter = String(filter || '').trim();
  var f = rawFilter.toUpperCase();
  var html = '';
  var avail = _covState.availableCoins;
  // Also allow coins not in available list (typed custom coins already added don't repeat)
  var shown = 0;
  for (var i = 0; i < avail.length; i++) {
    var c = avail[i];
    if (ov[c]) continue; // already has overrides
    if (f && c.toUpperCase().indexOf(f) < 0) continue;
    html += '\x3Cdiv class="ms-option" data-val="' + esc(c) + '">' + esc(_covState.marketLabels[c] || c) + '\x3C/div>';
    shown++;
    if (shown > 200) break;
  }
  if (shown === 0 && f) {
    // Allow adding custom coin if typed and not already present
    var custom = _covState.preserveMarketIdentifiers ? rawFilter : f;
    if (!ov[custom]) {
      html += '\x3Cdiv class="ms-option" data-val="' + esc(custom) + '">' + esc(custom) + ' (custom)\x3C/div>';
    }
  }
  dd.innerHTML = html;
  dd.classList.add('open');
  dd.querySelectorAll('.ms-option').forEach(function(el) {
    el.addEventListener('mousedown', function(e) {
      e.preventDefault();
      _covPickCoin(this.getAttribute('data-val'));
    });
  });
}

function _covPickCoin(coin) {
  if (!coin) return;
  if (_covState.overrides[coin]) { toast(coin + ' already has overrides', 'err'); return; }
  _covState.overrides[coin] = {};
  _covState.editCoin = coin;
  _covRender();
  _covNotifyStructuredSync();
}

/* ── Param picker: searchable dropdowns per section ──────────── */
var _covParamPickerState = {}; // secId → { selected: '' }

function _covWireParamPickers() {
  var secIds = ['bot-long', 'bot-short', 'live'];
  for (var i = 0; i < secIds.length; i++) {
    _covWireOneParamPicker(secIds[i]);
  }
}

function _covWireOneParamPicker(secId) {
  var input = document.getElementById('cov-ps-' + secId + '-input');
  var dd = document.getElementById('cov-ps-' + secId + '-dd');
  if (!input || !dd) return;
  _covParamPickerState[secId] = { selected: '', hiIdx: -1 };

  input.addEventListener('focus', function() { _covShowParamDd(secId, ''); });
  input.addEventListener('input', function() {
    _covParamPickerState[secId].hiIdx = -1;
    _covParamPickerState[secId].selected = '';
    _covShowParamDd(secId, this.value);
  });
  input.addEventListener('blur', function() {
    setTimeout(function() { dd.classList.remove('open'); }, 150);
  });
  input.addEventListener('keydown', function(e) {
    if (!dd.classList.contains('open')) return;
    var items = dd.querySelectorAll('.ms-option');
    var st = _covParamPickerState[secId];
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      if (!items.length) return;
      if (e.key === 'ArrowDown') st.hiIdx = st.hiIdx < items.length - 1 ? st.hiIdx + 1 : 0;
      else st.hiIdx = st.hiIdx > 0 ? st.hiIdx - 1 : items.length - 1;
      items.forEach(function(el, i) {
        if (i === st.hiIdx) { el.classList.add('highlighted'); el.scrollIntoView({block:'nearest'}); }
        else el.classList.remove('highlighted');
      });
    } else if (e.key === 'Enter') {
      e.preventDefault();
      var val = null;
      if (items.length === 1) val = items[0].getAttribute('data-val');
      else if (st.hiIdx >= 0 && st.hiIdx < items.length) val = items[st.hiIdx].getAttribute('data-val');
      if (val) _covSelectParam(secId, val);
    }
  });
}

function _covShowParamDd(secId, filter) {
  var dd = document.getElementById('cov-ps-' + secId + '-dd');
  if (!dd) return;
  var coin = _covState.editCoin;
  if (!coin) return;
  var allowed = _covState.allowedParams || {};
  // Map secId back to path
  var akey = secId === 'live' ? ['live'] : ['bot', secId.replace('bot-', '')];
  var secAllowed = _covGetNested(allowed, akey) || {};
  var data = _covState.overrides[coin] || {};
  var secData = _covFlattenForAllowed(_covGetNested(data, akey) || {}, secAllowed);
  var f = (filter || '').toUpperCase();
  var html = '';
  var paramKeys = Object.keys(secAllowed).filter(function(k) { return _covParamIsAllowed(secAllowed[k]); }).sort();
  var st = _covParamPickerState[secId] || { hiIdx: -1 };
  var visIdx = 0;
  for (var i = 0; i < paramKeys.length; i++) {
    var pk = paramKeys[i];
    if (secData.hasOwnProperty(pk)) continue; // already added
    if (f && pk.toUpperCase().indexOf(f) < 0) continue;
    var isHi = (visIdx === st.hiIdx);
    var isSel = (st.selected === pk);
    var cls = 'ms-option' + (isHi ? ' highlighted' : '') + (isSel ? ' selected' : '');
    html += '\x3Cdiv class="' + cls + '" data-val="' + esc(pk) + '">' + esc(pk) + '\x3C/div>';
    visIdx++;
  }
  dd.innerHTML = html;
  dd.classList.add('open');
  dd.querySelectorAll('.ms-option').forEach(function(el) {
    el.addEventListener('mousedown', function(e) {
      e.preventDefault();
      _covSelectParam(secId, this.getAttribute('data-val'));
    });
  });
}

function _covSelectParam(secId, param) {
  if (!param) return;
  var input = document.getElementById('cov-ps-' + secId + '-input');
  if (input) { input.value = param; }
  _covParamPickerState[secId] = { selected: param, hiIdx: -1 };
  var dd = document.getElementById('cov-ps-' + secId + '-dd');
  if (dd) dd.classList.remove('open');
  // Focus the value input
  var valInput = document.getElementById('cov-pv-' + secId);
  if (valInput) valInput.focus();
}

/* ── Describe overrides for summary ──────────────────────────── */
function _covDescribe(data) {
  var parts = [];
  if (data.bot) {
    if (data.bot.long) {
      var lk = Object.keys(_covFlattenLeaves(data.bot.long));
      if (lk.length) parts.push('long: ' + lk.join(', '));
    }
    if (data.bot.short) {
      var sk = Object.keys(_covFlattenLeaves(data.bot.short));
      if (sk.length) parts.push('short: ' + sk.join(', '));
    }
  }
  if (data.live) {
    var lvk = Object.keys(_covFlattenLeaves(data.live));
    if (lvk.length) parts.push('live: ' + lvk.join(', '));
  }
  if (data.override_config_path) {
    parts.push('file: ' + data.override_config_path);
  }
  return parts.join(' | ') || '(empty)';
}

/* Returns a compact badge string: "long: 12" or "long: 5 · short: 3" etc. */
function _covBadge(data) {
  var parts = [];
  if (data.bot) {
    if (data.bot.long && Object.keys(_covFlattenLeaves(data.bot.long)).length)
      parts.push('long\u00a0' + Object.keys(_covFlattenLeaves(data.bot.long)).length);
    if (data.bot.short && Object.keys(_covFlattenLeaves(data.bot.short)).length)
      parts.push('short\u00a0' + Object.keys(_covFlattenLeaves(data.bot.short)).length);
  }
  if (data.live && Object.keys(_covFlattenLeaves(data.live)).length)
    parts.push('live\u00a0' + Object.keys(_covFlattenLeaves(data.live)).length);
  if (data.override_config_path) parts.push('file');
  if (!parts.length) return '(empty)';
  return parts.join('\u2002·\u2002');
}

/* Returns an HTML string for the tooltip table (param | value rows per section). */
function _covTooltipHtml(data) {
  var rows = [];
  function addSection(label, obj) {
    var flat = _covFlattenLeaves(obj || {});
    if (!Object.keys(flat).length) return;
    var keys = Object.keys(flat).sort();
    rows.push('<tr class="cov-tt-hdr"><td colspan="2">' + label + '</td></tr>');
    for (var i = 0; i < keys.length; i++) {
      var v = flat[keys[i]];
      var vs = (typeof v === 'object' && v !== null) ? JSON.stringify(v) : String(v);
      rows.push('<tr><td>' + escHtml(keys[i]) + '</td><td>' + escHtml(vs) + '</td></tr>');
    }
  }
  if (data.bot) {
    addSection('long', data.bot.long);
    addSection('short', data.bot.short);
  }
  addSection('live', data.live);
  if (data.override_config_path) {
    rows.push('<tr class="cov-tt-hdr"><td colspan="2">file</td></tr>');
    rows.push('<tr><td colspan="2">' + escHtml(data.override_config_path) + '</td></tr>');
  }
  if (!rows.length) return '(empty)';
  return '<table class="cov-tt-tbl">' + rows.join('') + '</table>';
}

function escHtml(s) {
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}

function _covDefaultOverrideFilename(coin) {
  if (!_covState.preserveMarketIdentifiers) return coin + '.json';
  var value = String(coin || 'market');
  var safe = value.replace(/[^A-Za-z0-9._-]+/g, '_').replace(/^\.+/, '').slice(0, 80) || 'market';
  var hash = 2166136261;
  for (var i = 0; i < value.length; i++) {
    hash ^= value.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return safe + '-' + (hash >>> 0).toString(16).padStart(8, '0') + '.json';
}

/* ── Remove coin ─────────────────────────────────────────────── */
function coinOvRemove(coin) {
  if (_covState.editCoin && _covState.editCoin !== coin && _covSaveEdit() === false) return;
  delete _covState.overrides[coin];
  delete _covState.overrideConfigs[coin];
  delete _covState.pendingConfigFileWrites[coin];
  if (_covState.editCoin === coin) _covState.editCoin = null;
  _covRender();
  _covNotifyStructuredSync();
}

function coinOvRemoveAt(index) {
  var coin = Object.keys(_covState.overrides).sort()[index];
  if (coin !== undefined) coinOvRemove(coin);
}

/* ── Edit coin ───────────────────────────────────────────────── */
function coinOvEdit(coin) {
  if (_covState.editCoin && _covState.editCoin !== coin && _covSaveEdit() === false) return;
  if (_covState.editCoin === coin) {
    if (_covSaveEdit() === false) return;
    _covState.editCoin = null;
    _covRender();
    return;
  }
  _covState.editCoin = coin;
  // If coin has override_config_path, load the file before rendering
  var data = _covState.overrides[coin] || {};
  if (data.override_config_path && _covState.configName && !_covState.overrideConfigs[coin]) {
    _covLoadOverrideFile(coin).then(function() { _covRender(); });
  } else {
    _covRender();
  }
}

function coinOvEditAt(index) {
  var coin = Object.keys(_covState.overrides).sort()[index];
  if (coin !== undefined) coinOvEdit(coin);
}

/* ── Build edit HTML ─────────────────────────────────────────── */
function _covEditHtml(coin) {
  var data = _covState.overrides[coin] || {};
  var allowed = _covState.allowedParams || {};

  var h = '\x3Cdiv style="border:1px solid var(--accent);border-radius:6px;padding:var(--sp-md);margin-top:var(--sp-sm);background:rgba(77,166,255,.03)">';
  h += '\x3Cdiv style="display:flex;justify-content:space-between;align-items:center;margin-bottom:var(--sp-sm)">';
  h += '\x3Cspan style="font-size:var(--fs-sm);font-weight:600;color:var(--accent)">Edit: ' + esc(coin) + '\x3C/span>';
  h += '\x3Cbutton type="button" class="act-btn" onclick="coinOvCloseEdit()">Done\x3C/button>';
  h += '\x3C/div>';

  if (_covState.allowedParams === null) {
    h += '\x3Cdiv style="margin-bottom:var(--sp-sm);color:var(--text-dim);font-size:var(--fs-sm)">Loading override parameters...\x3C/div>';
  } else if (_covState.allowedParamsError) {
    h += '\x3Cdiv style="margin-bottom:var(--sp-sm);color:var(--red);font-size:var(--fs-sm)">Override parameters unavailable: ' +
      esc(_covState.allowedParamsError) + '\x3C/div>';
  } else if (_covAllowedParamCount(allowed) === 0) {
    h += '\x3Cdiv style="margin-bottom:var(--sp-sm);color:var(--text-dim);font-size:var(--fs-sm)">No inline override parameters were reported by this Passivbot runtime.\x3C/div>';
  }
  var unsupported = _covUnsupportedInlineParams(data, allowed);
  if (unsupported.length) {
    h += '\x3Cdiv style="margin-bottom:var(--sp-sm);color:var(--red);font-size:var(--fs-sm)">Unsupported inline override values are preserved but ' +
      esc(_covState.runtimeLabel || 'PB8') + ' will reject them: ' +
      esc(unsupported.join(', ')) + '\x3C/div>';
  }

  /* Bot Long / Bot Short / Live sections — inline parameter overrides */
  var sections = [
    { key: 'bot.long', label: 'Bot Long', color: 'var(--green)', akey: ['bot','long'] },
    { key: 'bot.short', label: 'Bot Short', color: 'var(--red)', akey: ['bot','short'] },
    { key: 'live', label: 'Live', color: 'var(--blue)', akey: ['live'] },
  ];

  for (var s = 0; s < sections.length; s++) {
    var sec = sections[s];
    var secAllowed = _covGetNested(allowed, sec.akey) || {};
    var secData = _covFlattenForAllowed(_covGetNested(data, sec.akey) || {}, secAllowed);
    var paramKeys = Object.keys(secAllowed).filter(function(k) { return _covParamIsAllowed(secAllowed[k]); }).sort();

    h += '\x3Cdiv style="margin-bottom:var(--sp-sm);padding-bottom:var(--sp-sm);border-bottom:1px solid var(--border)">';
    h += '\x3Cdiv style="display:flex;align-items:center;justify-content:space-between;margin-bottom:var(--sp-xs)">';
    h += '\x3Cspan style="font-weight:600;font-size:var(--fs-sm);color:' + sec.color + '">' + sec.label + '\x3C/span>';
    h += '\x3C/div>';

    /* Existing overrides as table */
    var existingKeys = Object.keys(secData).sort();
    if (existingKeys.length > 0) {
      h += '\x3Ctable class="tbl" style="font-size:var(--fs-xs);margin-bottom:var(--sp-xs)">';
      h += '\x3Cthead>\x3Ctr>\x3Cth>Parameter\x3C/th>\x3Cth>Value\x3C/th>\x3Cth style="width:40px">\x3C/th>\x3C/tr>\x3C/thead>';
      h += '\x3Ctbody>';
      for (var e = 0; e < existingKeys.length; e++) {
        var pk = existingKeys[e];
        var pv = secData[pk];
        var inputId = 'cov-' + sec.key.replace('.', '-') + '-' + pk;
        h += '\x3Ctr>';
        h += '\x3Ctd>' + esc(pk) + '\x3C/td>';
        h += '\x3Ctd>' + _covInputHtml(inputId, pk, pv, secAllowed[pk]) + '\x3C/td>';
        h += '\x3Ctd>\x3Cbutton type="button" class="act-btn act-btn-danger" onclick="covRemoveCurrentParam(\'' +
             sec.key + '\',\'' + esc(pk) + '\')">\u00d7\x3C/button>\x3C/td>';
        h += '\x3C/tr>';
      }
      h += '\x3C/tbody>\x3C/table>';
    }

    /* Add parameter row — searchable dropdown + value input */
    var unusedParams = paramKeys.filter(function(k) { return !secData.hasOwnProperty(k); });
    if (unusedParams.length > 0) {
      var secId = sec.key.replace('.', '-');
      h += '\x3Cdiv class="form-row cols-4" style="align-items:end;margin-bottom:0">';
      h += '\x3Cdiv class="form-group" style="grid-column:span 2">\x3Clabel>Parameter\x3C/label>';
      h += '\x3Cdiv class="ms-wrap" id="cov-ps-' + secId + '">';
      h += '\x3Cinput class="ms-input" id="cov-ps-' + secId + '-input" placeholder="Type to search\u2026">';
      h += '\x3Cdiv class="ms-dropdown" id="cov-ps-' + secId + '-dd">\x3C/div>';
      h += '\x3C/div>\x3C/div>';
      h += '\x3Cdiv class="form-group">\x3Clabel>Value\x3C/label>';
      h += '\x3Cinput type="text" id="cov-pv-' + secId + '" placeholder="0.5">\x3C/div>';
      h += '\x3Cdiv class="form-group">';
      h += '\x3Cbutton type="button" class="act-btn" onclick="covAddCurrentParam(\'' + sec.key + '\')" ' +
           'style="height:var(--input-h)">Add\x3C/button>';
      h += '\x3C/div>\x3C/div>';
    }

    h += '\x3C/div>';
  }

  if (_covState.inlineOnly) {
    h += '\x3C/div>';
    return h;
  }

  /* Config File — long/short JSON textareas that map directly to COIN.json on disk */
  /* Shows ONLY the file content (override_config_path), NOT merged with base config. */
  /* Passivbot merge order: base config → file overrides → inline overrides (inline wins). */
  var ovFile = _covState.overrideConfigs[coin];
  var fileLoadError = ovFile && ovFile.__pbgui_load_error__;
  var fileLong = (ovFile && ovFile.bot && ovFile.bot.long) ? ovFile.bot.long : {};
  var fileShort = (ovFile && ovFile.bot && ovFile.bot.short) ? ovFile.bot.short : {};
  var fileLongJson = JSON.stringify(fileLong, null, 4);
  var fileShortJson = JSON.stringify(fileShort, null, 4);
  var hasFile = ovFile && (Object.keys(fileLong).length > 0 || Object.keys(fileShort).length > 0);
  if (fileLoadError) {
    h += '\x3Cdiv style="margin-top:var(--sp-xs);color:var(--red);font-size:var(--fs-sm)">Override file unavailable: ' + esc(fileLoadError) + '\x3C/div>';
  }

  h += '\x3Cdiv style="margin-top:var(--sp-xs)">';
  h += '\x3Cdiv style="display:flex;align-items:center;gap:var(--sp-sm);margin-bottom:var(--sp-xs);cursor:pointer" onclick="covToggleConfig()">';
  h += '\x3Cspan id="cov-cfg-arrow" style="font-size:var(--fs-xs);color:var(--text-dim);transition:transform .15s;display:inline-block' +
       (hasFile ? ';transform:rotate(90deg)' : '') + '">\u25B6\x3C/span>';
  h += '\x3Cspan style="font-size:var(--fs-sm);font-weight:600;color:var(--text-dim)">Config File\x3C/span>';
  h += '\x3Cspan style="font-size:var(--fs-xs);color:var(--text-dim)">(' + esc(coin) + '.json \u2014 bot.long/bot.short overrides as JSON file)\x3C/span>';
  h += '\x3C/div>';
  h += '\x3Cdiv id="cov-cfg-area" style="display:' + (hasFile ? 'block' : 'none') + '">';
  h += '\x3Cdiv style="display:grid;grid-template-columns:1fr 1fr;gap:var(--sp-sm)">';
  /* Long textarea */
  h += '\x3Cdiv class="form-group">';
  h += '\x3Clabel style="color:var(--green)">long\x3C/label>';
  h += '\x3Ctextarea id="cov-cfg-long" rows="12" ' +
       'style="font-family:monospace;font-size:var(--fs-xs);resize:vertical;overflow:hidden" ' +
       'oninput="covAutoResizeCfgTa(this)" onpaste="covFilterCfgPaste(event,\'long\')">' + esc(fileLongJson) + '\x3C/textarea>';
    h += '\x3Cdiv id="cov-cfg-long-status" class="cov-json-status" aria-live="polite">\x3C/div>';
  h += '\x3C/div>';
  /* Short textarea */
  h += '\x3Cdiv class="form-group">';
  h += '\x3Clabel style="color:var(--red)">short\x3C/label>';
  h += '\x3Ctextarea id="cov-cfg-short" rows="12" ' +
       'style="font-family:monospace;font-size:var(--fs-xs);resize:vertical;overflow:hidden" ' +
       'oninput="covAutoResizeCfgTa(this)" onpaste="covFilterCfgPaste(event,\'short\')">' + esc(fileShortJson) + '\x3C/textarea>';
    h += '\x3Cdiv id="cov-cfg-short-status" class="cov-json-status" aria-live="polite">\x3C/div>';
  h += '\x3C/div>';
  h += '\x3C/div>';
  h += '\x3Cspan style="font-size:var(--fs-xs);color:var(--text-dim);margin-top:2px;display:block">' +
       'Saved as ' + esc(coin) + '.json alongside backtest.json. Passivbot applies these after the base config. ' +
       'Inline overrides above take precedence over file values.\x3C/span>';
  h += '\x3C/div>';
  h += '\x3C/div>';

  h += '\x3C/div>';
  return h;
}

/* ── Input HTML for a parameter ──────────────────────────────── */
var _covInputStyle = 'height:24px;font-size:var(--fs-xs);background:var(--bg2);color:var(--text);border:1px solid var(--border);border-radius:4px;padding:0 var(--sp-xs);outline:none;font-family:var(--font)';

function _covParamIsAllowed(metadata) {
  return metadata === true || !!(metadata && typeof metadata === 'object');
}

function _covAllowedParamCount(value) {
  if (value === true) return 1;
  if (!value || typeof value !== 'object' || Array.isArray(value)) return 0;
  if (value.type || Object.prototype.hasOwnProperty.call(value, 'default')) return 1;
  return Object.keys(value).reduce(function(total, key) {
    return total + _covAllowedParamCount(value[key]);
  }, 0);
}

function _covParamType(metadata, value) {
  if (metadata && typeof metadata === 'object' && metadata.type) return String(metadata.type);
  if (typeof value === 'boolean') return 'boolean';
  if (typeof value === 'number') return 'number';
  if (value && typeof value === 'object') return 'json';
  return 'string';
}

function _covParseParamValue(rawValue, metadata, key) {
  var type = _covParamType(metadata, metadata && metadata.default);
  var raw = String(rawValue == null ? '' : rawValue).trim();
  if (key === 'forced_mode_long' || key === 'forced_mode_short') return raw || 'normal';
  if (!raw && metadata && typeof metadata === 'object' && metadata.hasOwnProperty('default')) return metadata.default;
  if (!raw && key === 'leverage') return 7;
  if (type === 'boolean') {
    var boolRaw = raw.toLowerCase();
    if (boolRaw === 'true') return true;
    if (boolRaw === 'false') return false;
    throw new Error('must be true or false');
  }
  if (type === 'number' || type === 'number_or_null') {
    if (type === 'number_or_null' && (!raw || raw === 'null')) return null;
    if (!raw) throw new Error('must be a number');
    var number = Number(raw);
    if (!Number.isFinite(number)) throw new Error('must be a number');
    return number;
  }
  if (type === 'null' && (!raw || raw === 'null')) return null;
  if (type === 'array' || type === 'json') {
    try { return JSON.parse(raw); } catch (_) { throw new Error('must be valid JSON'); }
  }
  if (metadata === true && raw !== '' && !isNaN(Number(raw))) return Number(raw);
  return raw;
}

function _covAttr(value) {
  return String(value == null ? '' : value).replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function _covInputHtml(id, key, value, metadata) {
  if (key === 'forced_mode_long' || key === 'forced_mode_short') {
    var modes = ['normal', 'graceful_stop', 'manual', 'panic', 'tp_only'];
    var h = '\x3Cselect id="' + id + '" style="' + _covInputStyle + ';width:140px">';
    for (var m = 0; m < modes.length; m++) {
      h += '\x3Coption value="' + modes[m] + '"' + (value === modes[m] ? ' selected' : '') + '>' + modes[m] + '\x3C/option>';
    }
    h += '\x3C/select>';
    return h;
  }
  var type = _covParamType(metadata, value);
  if (type === 'boolean') {
    return '\x3Cselect id="' + id + '" style="' + _covInputStyle + ';width:100px">' +
      '\x3Coption value="true"' + (value === true ? ' selected' : '') + '>true\x3C/option>' +
      '\x3Coption value="false"' + (value === false ? ' selected' : '') + '>false\x3C/option>\x3C/select>';
  }
  var v = value !== undefined && value !== null
    ? (typeof value === 'object' ? JSON.stringify(value) : String(value))
    : '';
  return '\x3Cinput type="text" id="' + id + '" value="' + _covAttr(v) + '" ' +
         'style="' + _covInputStyle + ';width:100px">';
}

/* ── Add/remove parameter actions ────────────────────────────── */
function covAddParam(coin, secKey) {
  if (_covSaveEdit() === false) return;
  var secId = secKey.replace('.', '-');
  var st = _covParamPickerState[secId];
  var param = (st && st.selected) ? st.selected : '';
  // Fallback: read directly from the input field
  if (!param) {
    var inp = document.getElementById('cov-ps-' + secId + '-input');
    if (inp) param = inp.value.trim();
  }
  if (!param) { toast('Select a parameter first', 'err'); return; }
  var valInput = document.getElementById('cov-pv-' + secId);
  var rawVal = valInput ? valInput.value.trim() : '';
  var data = _covState.overrides[coin];
  if (!data) return;
  var parts = secKey.split('.');
  var allowed = _covGetNested(_covState.allowedParams || {}, parts) || {};
  if (!Object.prototype.hasOwnProperty.call(allowed, param)) {
    toast('Select an allowed parameter', 'err');
    return;
  }
  var target = _covEnsureNested(data, parts);
  try {
    _covSetDotted(target, param, _covParseParamValue(rawVal, allowed[param], param));
  } catch (e) {
    toast('Invalid value for ' + param + ': ' + ((e && e.message) || e), 'err');
    if (valInput) valInput.focus();
    return;
  }
  _covRender();
  _covNotifyStructuredSync();
}

function covAddCurrentParam(secKey) {
  if (_covState.editCoin) covAddParam(_covState.editCoin, secKey);
}

function covRemoveParam(coin, secKey, param) {
  _covSaveEdit();
  var data = _covState.overrides[coin];
  if (!data) return;
  var parts = secKey.split('.');
  var target = _covGetNested(data, parts);
  if (target) {
    _covDeleteDotted(target, param);
    // Clean up empty nested objects
    _covCleanEmpty(data);
  }
  _covRender();
  _covNotifyStructuredSync();
}

function covRemoveCurrentParam(secKey, param) {
  if (_covState.editCoin) covRemoveParam(_covState.editCoin, secKey, param);
}

/* ── Save edit form values back to state ─────────────────────── */
function _covSaveEdit() {
  var coin = _covState.editCoin;
  if (!coin) return true;
  var data = _covState.overrides[coin];
  if (!data) return true;

  // Read all section values from inline inputs
  var sections = [
    { key: 'bot.long', akey: ['bot','long'] },
    { key: 'bot.short', akey: ['bot','short'] },
    { key: 'live', akey: ['live'] },
  ];
  for (var s = 0; s < sections.length; s++) {
    var sec = sections[s];
    var target = _covGetNested(data, sec.akey);
    if (!target) continue;
    var allowed = _covGetNested(_covState.allowedParams || {}, sec.akey) || {};
    var values = _covFlattenForAllowed(target, allowed);
    var keys = Object.keys(values);
    for (var k = 0; k < keys.length; k++) {
      var param = keys[k];
      var inputId = 'cov-' + sec.key.replace('.', '-') + '-' + param;
      var el = document.getElementById(inputId);
      if (!el) continue;
      try {
        var metadata = allowed[param];
        if (!metadata && _covState.pb9Fields) {
          // An unsupported value must survive opening and closing the editor unchanged.
          var original = values[param];
          var shown = original == null ? '' : typeof original === 'object' ? JSON.stringify(original) : String(original);
          if (el.value === shown) continue;
          metadata = {type: _covParamType(null, original)};
        }
        _covSetDotted(target, param, _covParseParamValue(el.value, metadata, param));
      } catch (e) {
        toast('Invalid value for ' + param + ': ' + ((e && e.message) || e), 'err');
        el.focus();
        return false;
      }
    }
  }

  // Config File textareas → save to COIN.json via API (NOT merged into inline overrides)
  if (_covSaveConfigFile(coin) === false) return false;

  _covCleanEmpty(data);
  _covNotifyStructuredSync();
  return true;
}

/** Save the Config File textareas to COIN.json via the API. */
function _covSaveConfigFile(coin) {
  if (_covState.inlineOnly) return true;
  var cfgArea = document.getElementById('cov-cfg-area');
  if (!cfgArea) return true;
  var data = _covState.overrides[coin];
  if (!data) return true;

  var existingFile = _covState.overrideConfigs[coin];
  if (existingFile && existingFile.__pbgui_load_error__) {
    toast('Override file could not be loaded. It was not changed.', 'err');
    return false;
  }
  var fileContent = existingFile && typeof existingFile === 'object'
    ? JSON.parse(JSON.stringify(existingFile))
    : {};
  if (fileContent.bot && typeof fileContent.bot === 'object') {
    delete fileContent.bot.long;
    delete fileContent.bot.short;
    if (!Object.keys(fileContent.bot).length) delete fileContent.bot;
  }
  var hasContent = false;
  var sides = ['long', 'short'];
  for (var i = 0; i < sides.length; i++) {
    var side = sides[i];
    var ta = document.getElementById('cov-cfg-' + side);
    if (!ta) continue;
    var raw = ta.value.trim();
    if (!raw || raw === '{}') continue;
    var parsed;
    var validation = _covValidateCfgJsonField(side);
    if (validation.error) {
      covRevealCfgJsonError(side);
      toast('Invalid JSON in ' + side + '. Fix it before closing.', 'err');
      return false;
    }
    var parsed = validation.parsed;
    if (typeof parsed === 'object' && parsed !== null && Object.keys(parsed).length > 0) {
      if (!fileContent.bot) fileContent.bot = {};
      fileContent.bot[side] = parsed;
      hasContent = true;
    }
  }

  hasContent = hasContent || Object.keys(fileContent).length > 0;
  var filename = data.override_config_path || _covDefaultOverrideFilename(coin);
  if (hasContent) {
    // Set override_config_path and save file
    data.override_config_path = filename;
    // Update cache
    _covState.overrideConfigs[coin] = fileContent;
    if (_covState.deferConfigFileWrites) {
      _covState.pendingConfigFileWrites[coin] = {
        filename: filename,
        config: JSON.parse(JSON.stringify(fileContent))
      };
      return true;
    }
    // Save via API if config name is known
    if (_covState.configName) {
      _covRequest('/override-config/' + encodeURIComponent(_covState.configName) + '/' + encodeURIComponent(filename), {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(fileContent)
      }).catch(function(e) { toast('Save ' + filename + ' failed: ' + e.message, 'err'); });
    }
  } else {
    // No file content → remove override_config_path
    delete data.override_config_path;
    delete _covState.overrideConfigs[coin];
    delete _covState.pendingConfigFileWrites[coin];
  }
  return true;
}

/* ── Config JSON toggle + auto-resize + save from textareas ── */
function covToggleConfig() {
  var area = document.getElementById('cov-cfg-area');
  var arrow = document.getElementById('cov-cfg-arrow');
  if (!area) return;
  var open = area.style.display !== 'none';
  area.style.display = open ? 'none' : 'block';
  if (arrow) arrow.style.transform = open ? '' : 'rotate(90deg)';
  if (!open) {
    // Auto-resize textareas on open
    ['cov-cfg-long','cov-cfg-short'].forEach(function(id) {
      var ta = document.getElementById(id);
      if (ta) covAutoResizeCfgTa(ta);
    });
  }
}

function covAutoResizeCfgTa(el) {
  el.style.height = 'auto';
  el.style.height = Math.max(el.scrollHeight, 100) + 'px';
}

/** On paste into Config File textarea: auto-filter to allowed override params.
 *  Detects config structure and extracts the relevant side:
 *    { bot: { long: {...}, short: {...} } }  → extract bot[side]
 *    { long: {...}, short: {...} }           → extract [side]
 *    { close_grid_markup_end: ... }          → flat override params (use as-is)
 *  Then filters to only allowed override parameters. */
function covFilterCfgPaste(evt, side) {
  var clip = (evt.clipboardData || window.clipboardData);
  if (!clip) return;
  var text = clip.getData('text');
  if (!text || text.trim().length < 2) return;
  var trimmed = text.trim();
  if (trimmed[0] !== '{') return;
  var parsed;
  try { parsed = JSON.parse(trimmed); } catch (_) {
    var fixed = trimmed
      .replace(/,(\s*[}\]])/g, '$1')
      .replace(/:\s*(\d+),(\d+)/g, ':$1.$2');
    try { parsed = JSON.parse(fixed); } catch (_2) { return; }
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return;
  var allowed = _covState.allowedParams;
  var keys = (allowed && allowed.bot && allowed.bot[side]) ? allowed.bot[side] : null;
  if (!keys) return;
  /* Detect structured configs and extract the relevant side */
  var flat = parsed;
  if (parsed.bot && typeof parsed.bot === 'object' && parsed.bot[side] && typeof parsed.bot[side] === 'object') {
    flat = parsed.bot[side]; /* { bot: { long: {...}, short: {...} } } */
  } else if (parsed[side] && typeof parsed[side] === 'object' && !Array.isArray(parsed[side])) {
    flat = parsed[side]; /* { long: {...}, short: {...} } */
  }
  flat = _covFlattenForAllowed(flat, keys);
  /* Only filter if the paste contains non-override keys */
  var hasNonOverride = false;
  for (var k in flat) {
    if (flat.hasOwnProperty(k) && !keys.hasOwnProperty(k)) { hasNonOverride = true; break; }
  }
  if (!hasNonOverride && flat === parsed) return; /* already clean flat — let default paste */
  var filtered = {};
  var removed = [];
  for (var k in flat) {
    if (!flat.hasOwnProperty(k)) continue;
    if (keys.hasOwnProperty(k)) {
      _covSetDotted(filtered, k, flat[k]);
    } else {
      removed.push(k);
    }
  }
  evt.preventDefault();
  var ta = evt.target;
  ta.value = JSON.stringify(filtered, null, 4);
  covAutoResizeCfgTa(ta);
  _covNotifyStructuredSync();
  var msg = flat !== parsed ? 'Extracted ' + side + ' side' : '';
  if (removed.length > 0) {
    msg += (msg ? ', filtered ' : 'Filtered ') + removed.length + ' non-override param(s)';
  }
  if (msg) toast(msg, 'info');
}

/* ── Close edit ──────────────────────────────────────────────── */
function coinOvCloseEdit() {
  if (_covSaveEdit() === false) return;
  _covState.editCoin = null;
  _covRender();
}

/* ── Helpers ─────────────────────────────────────────────────── */

function _covGetNested(obj, path) {
  var cur = obj;
  for (var i = 0; i < path.length; i++) {
    if (!cur || typeof cur !== 'object') return undefined;
    cur = cur[path[i]];
  }
  return cur;
}

function _covUnsupportedInlineParams(data, allowed) {
  var unsupported = [];
  [['bot', 'long'], ['bot', 'short'], ['live']].forEach(function(path) {
    var prefix = path.join('.');
    var values = _covFlattenLeaves(_covGetNested(data, path) || {});
    var accepted = _covGetNested(allowed, path) || {};
    Object.keys(values).forEach(function(key) {
      if (!Object.prototype.hasOwnProperty.call(accepted, key)) unsupported.push(prefix + '.' + key);
    });
  });
  return unsupported.sort();
}

function _covEnsureNested(obj, path) {
  var cur = obj;
  for (var i = 0; i < path.length; i++) {
    if (!cur[path[i]] || typeof cur[path[i]] !== 'object') {
      cur[path[i]] = {};
    }
    cur = cur[path[i]];
  }
  return cur;
}

function _covFlattenLeaves(obj, prefix, result) {
  prefix = prefix || '';
  result = result || {};
  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return result;
  Object.keys(obj).forEach(function(key) {
    var path = prefix ? prefix + '.' + key : key;
    var value = obj[key];
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      _covFlattenLeaves(value, path, result);
    } else {
      result[path] = value;
    }
  });
  return result;
}

function _covFlattenForAllowed(obj, allowed, prefix, result) {
  prefix = prefix || '';
  result = result || {};
  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return result;
  Object.keys(obj).forEach(function(key) {
    var path = prefix ? prefix + '.' + key : key;
    var value = obj[key];
    if (allowed && allowed.hasOwnProperty(path)) {
      result[path] = value;
    } else if (value && typeof value === 'object' && !Array.isArray(value)) {
      _covFlattenForAllowed(value, allowed, path, result);
    } else {
      result[path] = value;
    }
  });
  return result;
}

function _covSetDotted(obj, path, value) {
  var parts = String(path || '').split('.').filter(Boolean);
  if (!parts.length) return;
  var target = _covEnsureNested(obj, parts.slice(0, -1));
  target[parts[parts.length - 1]] = value;
}

function _covDeleteDotted(obj, path) {
  var parts = String(path || '').split('.').filter(Boolean);
  if (!parts.length) return;
  var target = _covGetNested(obj, parts.slice(0, -1));
  if (target && typeof target === 'object') delete target[parts[parts.length - 1]];
}

function _covCleanEmpty(data) {
  function clean(value) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) return;
    Object.keys(value).forEach(function(key) {
      clean(value[key]);
      if (value[key] && typeof value[key] === 'object' && !Array.isArray(value[key]) && Object.keys(value[key]).length === 0) {
        delete value[key];
      }
    });
  }
  clean(data);
  // Retain the explicit top-level cleanup for existing V7 data shapes.
  if (data.bot) {
    if (data.bot.long && Object.keys(data.bot.long).length === 0) delete data.bot.long;
    if (data.bot.short && Object.keys(data.bot.short).length === 0) delete data.bot.short;
    if (Object.keys(data.bot).length === 0) delete data.bot;
  }
  if (data.live && Object.keys(data.live).length === 0) delete data.live;
}
