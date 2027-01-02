(function () {
  'use strict';
  var apiBase = window.location.origin + (window.PBGUI_BASE_PREFIX || window.BASE_PREFIX || '') + '/api/ai';
  if (document.currentScript && document.currentScript.src) apiBase = new URL('../../api/ai', document.currentScript.src).href;
  var state = {
    open: false,
    settingsOpen: false,
    imageDrafts: {},
    imageEpochs: {},
    retryImages: {},
    imageReads: Promise.resolve(),
    sending: false,
    sendGeneration: 0,
    sendOwner: 0,
    conversations: [],
    current: '',
    providers: {},
    profile: 'default',
    usageTimer: null,
    usageGeneration: 0,
    models: {},
    poll: null,
    pollGeneration: 0,
    requestGeneration: 0,
    modelGeneration: 0,
    modelsLoading: false,
    selectionDirty: false,
    savedSelection: null,
    selectionWrite: Promise.resolve(),
    selectionSaveError: '',
    listGeneration: 0,
    proposalGeneration: 0,
    history: false,
    busy: false,
    loopPromptSending: false,
    workTimer: null,
    workSince: 0,
    workIdentity: '',
    resizing: false,
    drawerWidth: 460,
    drawerPinned: false,
    drawerPinnedDirty: false,
    drawerWidthDirty: false,
    preferencesReady: null,
    drawerPreferenceWrite: Promise.resolve(),
    retryMessages: {},
    messageSnapshots: {},
    messageSignature: '',
    messageConversationId: '',
    resolvingProposalIds: new Set(),
    uiActionIds: new Set(),
    uiActionAcks: new Map(),
    contextTimer: null,
    contextSignature: '',
    usageDisplayKey: '',
    usageSignature: ''
  };
  var root;
  var activityNode;

  function el(tag, className, text) {
    var node = document.createElement(tag);
    if (className) node.className = className;
    if (text != null) node.textContent = String(text);
    return node;
  }

  async function api(path, options) {
    var response = await fetch(apiBase + path, Object.assign({ credentials: 'same-origin', cache: 'no-store' }, options || {}));
    var data = {};
    try { data = await response.json(); } catch (_) {}
    if (!response.ok) {
      var detail = data.detail;
      if (Array.isArray(detail)) detail = detail.map(function (item) { return item && typeof item.msg === 'string' ? item.msg : ''; }).filter(Boolean).join('; ');
      else if (detail && typeof detail === 'object') detail = detail.message || detail.msg;
      throw new Error(typeof detail === 'string' && detail ? detail.slice(0, 500) : 'AI request failed');
    }
    return data;
  }

  async function confirmAction(options) {
    if (window.PBGuiDialogs && typeof window.PBGuiDialogs.confirm === 'function') {
      return window.PBGuiDialogs.confirm(options);
    }
    if (typeof window.PBGuiConfirm === 'function') return window.PBGuiConfirm(options);
    setStatus('Confirmation dialog is unavailable. Reload PBGui and try again.', true);
    return false;
  }

  var selectionReady;

  function build() {
    if (root) return;
    root = el('aside');
    root.id = 'pbgui-ai-drawer';
    root.setAttribute('aria-hidden', 'true');
    var resize = el('div', 'pai-resize');
    resize.setAttribute('role', 'separator');
    resize.setAttribute('aria-orientation', 'vertical');
    resize.setAttribute('aria-label', 'Resize AI drawer');
    root.appendChild(resize);
    bindResize(resize);

    var head = el('div', 'pai-head');
    var working = el('span', 'pai-working');
    working.hidden = true;
    working.appendChild(el('span', 'pai-working-dot'));
    working.appendChild(el('span', '', 'AI working'));
    var elapsed = el('span', 'pai-working-time', '0:00');
    elapsed.setAttribute('aria-label', 'Elapsed processing time');
    working.appendChild(elapsed);
    var history = el('button', '', 'History');
    history.type = 'button';
    history.addEventListener('click', function () {
      state.history = !state.history;
      root.querySelector('.pai-body').classList.toggle('history-open', state.history);
    });
    head.appendChild(history);
    var title = el('div', 'pai-title');
    title.appendChild(el('span', '', 'PBGui AI'));
    var stateLine = el('div', 'pai-state-line');
    stateLine.appendChild(working);
    var contextMeter = el('span', 'pai-context-meter', '—');
    contextMeter.setAttribute('role', 'img');
    contextMeter.setAttribute('aria-label', 'Context usage unavailable');
    contextMeter.title = 'Context usage unavailable';
    stateLine.appendChild(contextMeter);
    title.appendChild(stateLine);
    head.appendChild(title);
    var pin = el('button', 'pai-pin', '\uD83D\uDCCC');
    pin.type = 'button';
    pin.setAttribute('aria-label', 'Place AI beside PBGui');
    pin.setAttribute('aria-pressed', 'false');
    pin.addEventListener('click', togglePinned);
    head.appendChild(pin);
    var full = el('button', '', 'Setup');
    full.type = 'button';
    full.title = 'Open AI Setup';
    full.addEventListener('click', function () { window.location.assign(apiBase + '/main_page'); });
    head.appendChild(full);
    var remove = el('button', '', 'Delete');
    remove.type = 'button';
    remove.addEventListener('click', deleteConversation);
    head.appendChild(remove);
    var close = el('button', '', 'X');
    close.type = 'button';
    close.setAttribute('aria-label', 'Collapse AI assistant');
    close.addEventListener('click', closeDrawer);
    head.appendChild(close);
    root.appendChild(head);

    var settingsBar = el('div', 'pai-settings-bar');
    var settingsToggle = el('button', 'pai-settings-toggle');
    settingsToggle.type = 'button';
    settingsToggle.setAttribute('aria-label', 'Chat settings');
    settingsToggle.setAttribute('aria-controls', 'pai-settings-panel');
    settingsToggle.appendChild(el('span', 'pai-settings-arrow', '\u25B6'));
    settingsToggle.appendChild(el('span', 'pai-settings-label', 'Chat settings'));
    settingsToggle.appendChild(el('span', 'pai-settings-summary', 'Choose a model'));
    settingsToggle.addEventListener('click', function () { setSettingsOpen(!state.settingsOpen); });
    settingsBar.appendChild(settingsToggle);
    root.appendChild(settingsBar);
    var settingsPanel = el('div', 'pai-settings-panel');
    settingsPanel.id = 'pai-settings-panel';
    settingsPanel.setAttribute('role', 'region');
    settingsPanel.setAttribute('aria-label', 'Chat settings');
    root.appendChild(settingsPanel);
    try { state.settingsOpen = localStorage.getItem('pbgui.ai.settings.open') === 'true'; } catch (_) {}
    setSettingsOpen(state.settingsOpen, false);

    var toolbar = el('div', 'pai-toolbar');
    var provider = el('select');
    provider.id = 'pai-provider';
    provider.addEventListener('change', function () {
      dictation?.cancel();
      state.pendingSetupSelection = null;delete window.PBGuiAI.pendingTestedSelection;
      var profile = selectedProfile();
      if (selectedProvider() === 'chatgpt' && profile !== state.profile) {
        stopPoll();
        ++state.requestGeneration;
        state.current = '';
        state.profile = profile;
        renderMessages([]);
        renderHistory();
      }
      state.selectionDirty = true;
      selectionReady = loadModels().then(function (loaded) { if (loaded) return persistSelection(); });
    });
    toolbar.appendChild(provider);
    var modelFilter = el('input');
    modelFilter.id = 'pai-model-search';
    modelFilter.type = 'search';
    modelFilter.placeholder = 'Search models';
    modelFilter.setAttribute('aria-label', 'Search models');
    modelFilter.hidden = true;
    toolbar.appendChild(modelFilter);
    var model = el('select');
    model.id = 'pai-model';
    model.addEventListener('change', function () { dictation?.cancel(); state.pendingSetupSelection = null;delete window.PBGuiAI.pendingTestedSelection;state.selectionDirty = true; rebuildEfforts(); rebuildSpeeds(); persistSelection(); setSettingsOpen(false); });
    toolbar.appendChild(model);
    if (window.PBGuiAIModelSearch) state.modelSearch = window.PBGuiAIModelSearch.attach(model, modelFilter, 'pbgui.ai.modelSearch');
    var effort = el('select');
    effort.id = 'pai-effort';
    effort.addEventListener('change', function () { state.selectionDirty = true; persistSelection(); });
    toolbar.appendChild(effort);
    var speed = el('select');
    speed.id = 'pai-speed';
    speed.setAttribute('aria-label', 'Speed');
    speed.title = 'Fast mode uses more ChatGPT credits';
    speed.hidden = true;
    speed.addEventListener('change', function () { state.selectionDirty = true; persistSelection(); });
    toolbar.appendChild(speed);
    toolbar.addEventListener('change', updateSettingsSummary);
    var fresh = el('button', 'pai-new', 'New');
    fresh.type = 'button';
    fresh.addEventListener('click', newConversation);
    var providerRow = el('div', 'pai-provider-row');
    providerRow.appendChild(provider);
    settingsBar.appendChild(fresh);
    toolbar.prepend(providerRow);
    settingsPanel.appendChild(toolbar);
    var price = el('div', 'pai-usage');price.id='pai-model-cost';price.hidden=true;settingsPanel.appendChild(price);
    var usage = el('div', 'pai-usage');
    usage.id = 'pai-usage';
    settingsPanel.appendChild(usage);
    var tokens = el('div', 'pai-usage');tokens.id='pai-token-usage';tokens.hidden=true;
    settingsPanel.appendChild(tokens);

    var context = el('div', 'pai-context');
    var contextToggle = el('label', 'pai-context-toggle');
    var include = document.createElement('input');
    include.type = 'checkbox';
    include.checked = true;
    include.id = 'pai-context-toggle';
    contextToggle.appendChild(include);
    contextToggle.appendChild(el('span', '', 'Include page context'));
    var contextOptions = el('div', 'pai-settings-context');
    contextOptions.appendChild(contextToggle);
    settingsPanel.appendChild(contextOptions);
    var approvalRow = el('div', 'pai-approval-mode');
    var approvalButton = el('button', 'pai-approval-toggle', 'Auto: OFF');
    approvalButton.type = 'button';
    approvalButton.setAttribute('aria-label', 'Approve for me');
    approvalButton.setAttribute('aria-pressed', 'false');
    approvalButton.dataset.saved = 'ask';
    approvalButton.disabled = true;
    approvalButton.addEventListener('click', async function () {
      var requested = approvalButton.dataset.saved === 'auto' ? 'ask' : 'auto';
      approvalButton.disabled = true;
      try {
        var saved = await api('/preferences', {method: 'PUT', headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({approval_mode: requested})});
        if (saved.approval_mode !== requested) throw new Error('Approval mode was not saved. Update PBGui and restart the API.');
        approvalButton.dataset.saved = saved.approval_mode;
        if (approvalButton.dataset.error && root.querySelector('.pai-status').textContent === approvalButton.dataset.error) setStatus('', false);
        delete approvalButton.dataset.error;
      } catch (error) {
        approvalButton.dataset.error = String(error.message || 'Could not save approval mode');
        setStatus(approvalButton.dataset.error, true);
      } finally { approvalButton.disabled = false; updateApprovalMode(); }
    });
    approvalRow.appendChild(approvalButton);

    context.appendChild(el('div', 'pai-context-chips'));
    root.appendChild(context);

    var statusRow = el('div', 'pai-status-row');
    statusRow.appendChild(el('div', 'pai-status'));
    var retry = el('button', 'pai-retry', 'Retry');
    retry.type = 'button';
    retry.hidden = true;
    retry.addEventListener('click', retryTurn);
    statusRow.appendChild(retry);

    var body = el('div', 'pai-body');
    var historyPane = el('div', 'pai-history');
    historyPane.appendChild(el('div', 'pai-history-list'));
    body.appendChild(historyPane);
    var chat = el('div', 'pai-chat');
    chat.appendChild(el('div', 'pai-messages'));
    chat.appendChild(el('div', 'pai-proposals'));
    var reasoning = el('details', 'pai-reasoning'); reasoning.hidden = true; reasoning.appendChild(el('summary', '', 'Reasoning summary')); reasoning.appendChild(el('pre', 'pai-reasoning-text')); chat.appendChild(reasoning);
    activityNode = el('details', 'pai-activity'); activityNode.hidden = true; activityNode.appendChild(el('summary', '', 'Activity')); activityNode.appendChild(el('div', 'pai-activity-history')); chat.querySelector('.pai-messages').appendChild(activityNode);
    chat.appendChild(statusRow);
    var compose = el('div', 'pai-compose');
    var prompt = document.createElement('textarea');
    prompt.maxLength = 12000;
    prompt.placeholder = 'Type a message, paste an image, or drop images here...';
    prompt.addEventListener('keydown', function (event) {
      if (event.key === 'Enter' && !event.shiftKey) { event.preventDefault(); sendMessage(); }
    });
    compose.appendChild(prompt);
    var images = el('div', 'pai-image-drafts');
    images.setAttribute('aria-label', 'Attached images');
    images.hidden = true;
    compose.appendChild(images);
    prompt.addEventListener('paste', function (event) {
      var files = Array.from(event.clipboardData && event.clipboardData.files || []);
      if (!files.length) return;
      event.preventDefault();
      addChatImages(files);
    });
    chat.addEventListener('dragover', function (event) {
      if (Array.from(event.dataTransfer && event.dataTransfer.types || []).indexOf('Files') < 0) return;
      event.preventDefault();
      if (!state.busy) compose.classList.add('pai-image-drop');
    });
    chat.addEventListener('dragleave', function (event) {
      if (!chat.contains(event.relatedTarget)) compose.classList.remove('pai-image-drop');
    });
    chat.addEventListener('drop', function (event) {
      if (!event.dataTransfer || !event.dataTransfer.files.length) return;
      event.preventDefault();
      compose.classList.remove('pai-image-drop');
      addChatImages(Array.from(event.dataTransfer.files));
    });
    var send = el('button', 'primary', 'Send');
    send.type = 'button';
    send.addEventListener('click', function () { sendMessage(); });
    compose.appendChild(send);
    var stop = el('button', 'danger', 'Stop');
    stop.type = 'button';
    stop.hidden = true;
    stop.addEventListener('click', stopTurn);
    compose.appendChild(stop);
    dictation = bindDictation(compose, prompt, send);
    var composeActions = el('div', 'pai-compose-actions');
    composeActions.append(send, compose.querySelector('.pai-mic'), stop, approvalRow);
    compose.insertBefore(composeActions, compose.querySelector('.pai-voice-options'));
    bindComposeResize(compose, prompt);
    chat.appendChild(compose);
    body.appendChild(chat);
    root.appendChild(body);
    document.body.appendChild(root);
    document.body.appendChild(buildReviewOverlay());
    renderContext(collectDisplayContext());
    if (window.PBGuiAI.pendingTestedSelection) state.pendingSetupSelection = window.PBGuiAI.pendingTestedSelection;
    selectionReady = refreshAll().then(function () {
      if (emptyChatForTestSelection()) return applyPendingSetupSelection();
      if (state.pendingSetupSelection) setStatus('Tested model is ready for New chat.', false);
    });
  }

  function readChatImage(file) {
    return new Promise(function (resolve, reject) {
      var reader = new FileReader();
      reader.onerror = function () { reject(new Error('Could not read image.')); };
      reader.onload = function () { resolve({ media_type: file.type, data_base64: String(reader.result).split(',')[1] }); };
      reader.readAsDataURL(file);
    });
  }

  function addChatImages(files) {
    if (state.busy || state.sending) { setStatus('Wait for this response before adding images.', true); return; }
    var imageModel = selectedModelInfo();
    if (imageModel.decision) { setStatus('Jev does not accept images. Select ChatGPT or an image-capable OpenCode model.', true); return; }
    if (imageModel.provider === 'openrouter' && !imageModel.image_input) { setStatus('Selected OpenRouter model does not accept images. Select an image-capable model.', true); return; }
    var key = state.current, epoch = state.imageEpochs[key] || 0;
    state.imageReads = state.imageReads.then(async function () {
      if ((state.imageEpochs[key] || 0) !== epoch) return;
      var previous = state.imageDrafts[key] || [];
      if (previous.length + files.length > 5) throw new Error('Attach at most five images per message.');
      if (files.some(function (file) { return ['image/png', 'image/jpeg', 'image/webp'].indexOf(file.type) < 0 || !file.size || file.size > 4 * 1024 * 1024; })) {
        throw new Error('Use PNG, JPEG or WebP images up to 4 MiB each.');
      }
      var added = await Promise.all(files.map(readChatImage));
      if ((state.imageEpochs[key] || 0) !== epoch) return;
      state.imageDrafts[key] = previous.concat(added);
      if (key === state.current) { renderChatImageDrafts(); setStatus('', false); }
    }).catch(function (error) { if (key === state.current) setStatus(error.message, true); });
  }

  function clearChatImages(key) {
    state.imageEpochs[key] = (state.imageEpochs[key] || 0) + 1;
    delete state.imageDrafts[key];
    renderChatImageDrafts();
  }

  function renderChatImageDrafts() {
    if (!root) return;
    var box = root.querySelector('.pai-image-drafts');
    if (!box) return;
    box.replaceChildren();
    var key = state.current, images = state.imageDrafts[key] || [];
    box.hidden = !images.length;
    images.forEach(function (image, index) {
      var item = el('div', 'pai-image-draft');
      var preview = document.createElement('img');
      preview.alt = 'Attached image ' + (index + 1);
      preview.src = 'data:' + image.media_type + ';base64,' + image.data_base64;
      item.appendChild(preview);
      var remove = el('button', '', 'Remove'); remove.type = 'button'; remove.disabled = state.busy || state.sending;
      remove.setAttribute('aria-label', 'Remove image ' + (index + 1));
      remove.addEventListener('click', function () {
        state.imageEpochs[key] = (state.imageEpochs[key] || 0) + 1;
        state.imageDrafts[key] = images.filter(function (_, current) { return current !== index; });
        renderChatImageDrafts();
      });
      item.appendChild(remove); box.appendChild(item);
    });
  }

  function chatImageUrl(conversationId, image) {
    return apiBase + '/conversations/' + encodeURIComponent(conversationId) + '/images/' + encodeURIComponent(image.id);
  }

  // Speech is a draft until the user sends it or explicitly enables the spoken shortcut.
  var dictation = null;
  function bindDictation(compose, prompt, send) {
    const mic = el('button', 'pai-mic');
    mic.type = 'button';
    const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('viewBox', '0 0 24 24');
    svg.setAttribute('aria-hidden', 'true');
    const path = document.createElementNS(svg.namespaceURI, 'path');
    path.setAttribute('d', 'M9 5a3 3 0 0 1 6 0v7a3 3 0 0 1-6 0z M5 11v1a7 7 0 0 0 14 0v-1 M12 19v3 M9 22h6');
    svg.appendChild(path);
    mic.appendChild(svg);
    compose.insertBefore(mic, send);
    const options = el('div', 'pai-voice-options');
    const status = el('span', 'pai-voice-status');
    status.setAttribute('role', 'status');
    const language = el('select');
    language.setAttribute('aria-label', 'Dictation language');
    language.add(new Option('DE', 'de'));
    language.add(new Option('EN', 'en'));
    language.add(new Option('Auto', 'auto'));
    let overrideLanguage = false;
    language.value = navigator.language.toLowerCase().startsWith('de') ? 'de' : 'en';
    if (!language.value) language.value = 'de';
    const label = el('label');
    const handsFree = el('input');
    handsFree.type = 'checkbox';
    const hint = el('span');
    label.append(handsFree, hint);
    const device = el('select', 'pai-voice-device');
    device.setAttribute('aria-label', 'Microphone');
    device.hidden = true;
    const level = el('meter', 'pai-voice-level');
    level.setAttribute('aria-label', 'Microphone level');
    level.min = -60;
    level.max = 0;
    level.value = -60;
    options.append(status, language, label, device, level);
    compose.appendChild(options);
    let active = null;

    function render() {
      const recording = active && !active.stopping;
      mic.setAttribute('aria-pressed', String(!!recording));
      mic.title = recording ? 'Stop dictation' : active ? 'Cancel transcription' : 'Dictate using AI Setup → Voice';
      mic.setAttribute('aria-label', mic.title);
      mic.disabled = state.busy;
      options.hidden = !active;
      language.disabled = !!active?.pending;
      device.disabled = !recording || !active.stream || !!active.pending;
      if (!recording) level.value = -60;
      hint.textContent = language.value === 'auto' ? 'DE / EN' : language.value === 'de' ? '„Nachricht senden“' : '“Send message”';
      label.title = 'Enable spoken sending. Pause, then say only this phrase.';
      status.textContent = active?.pending ? 'Transcribing…' : active?.stream ? 'Listening…' : 'Starting…';
      if (active?.settings?.engine === 'openai') status.textContent += active.settings.share_hosts ? ' OpenAI + VPS names' : ' OpenAI';
      if (active?.verifying) status.textContent += ' ' + active.hosts[0] + '? ' + (language.value === 'de' ? 'Ziffern einzeln sagen oder manuell senden.' : 'Say digits separately or send manually.');
      if (active?.verified) status.textContent += ' ' + active.verified + ' ✓';
      if (active?.manual) status.textContent += ' Check targets and send manually.';
    }

    function release(session) {
      clearTimeout(session.timer);
      session.stream?.getTracks().forEach(track => track.stop());
      session.node?.disconnect();
      session.context?.close().catch(() => {});
      session.stream = session.node = session.context = null;
    }

    function cancel() {
      if (!active) return;
      const session = active;
      active = null;
      session.controller.abort();
      release(session);
      handsFree.checked = false;
      render();
      if (!state.busy) setBusy(false);
    }

    function finish(session) {
      if (active !== session || session.stopping) return;
      session.stopping = true;
      release(session);
      flush(session);
      if (!session.pending) cancel();
      else render();
    }

    function verifyHost(session, phrase) {
      const words = ['null eins zwei drei vier fünf sechs sieben acht neun', 'zero one two three four five six seven eight nine'];
      const digits = phrase.split(/[ ,.-]+/).map(word => {
        if (/^[0-9]+$/.test(word)) return word;
        for (const list of words) {
          const index = list.split(' ').indexOf(word);
          if (index >= 0) return String(index);
        }
        return '?';
      }).join('');
      const names = session.hosts;
      const target = names.find(name => name.toLowerCase() === phrase || name.match(/[0-9]+$/)?.[0] === digits);
      if (!target || prompt.value !== session.draft || session.stopping) return;
      const start = session.draft.toLowerCase().lastIndexOf(names[0].toLowerCase());
      if (start < 0) return;
      prompt.value = session.draft = session.draft.slice(0,start) + target + session.draft.slice(start + names[0].length);
      prompt.dispatchEvent(new Event('input',{bubbles:true}));
      session.verifying = false;
      session.hosts = null;
      session.verified = target;
    }
    function flush(session) {
      const frames = session.frames;
      const voiced = session.voiced;
      session.frames = [];
      session.voiced = session.silence = 0;
      if (voiced < 2) return;
      const pcm = new Int16Array(frames.length * 1600);
      frames.forEach((frame, i) => pcm.set(frame, i * 1600));
      const lang = language.value;
      const allowSend = handsFree.checked;
      session.pending++;
      render();
      session.queue = session.queue.then(async () => {
        if (active !== session) return;
        const {engine,model,device,share_hosts} = session.settings;
        const query = new URLSearchParams({language:lang,engine,model,device,share_hosts});
        const data = await api('/dictation?' + query, {
          method:'POST', headers:{'Content-Type':'application/octet-stream'}, body:pcm, signal:session.controller.signal
        });
        if (active !== session || session.chat !== state.current) return;
        if (typeof data.text !== 'string') throw new Error('Dictation unavailable. Check your PBGui session.');
        const text = data.text.trim();
        if (!text) return;
        const phrase = text.toLowerCase().replace(/[.!?]+$/, '');
        const command = (lang !== 'en' && phrase === 'nachricht senden') || (lang !== 'de' && phrase === 'send message');
        if (session.verifying && allowSend && handsFree.checked) {
          verifyHost(session, phrase);
          return;
        }
        if (allowSend && handsFree.checked && command) {
          if (session.dictated && !session.stopping && session.pending === 1 && !session.voiced &&
              prompt.value.trim() && prompt.value === session.draft && !document.hidden) {
            if (session.manual) return;
            if (session.hosts) { session.verifying = true; return; }
            cancel();
            if (!send.disabled) sendMessage();
          }
          return;
        }
        const separator = prompt.value && !/\s$/.test(prompt.value) ? ' ' : '';
        const next = prompt.value + separator + text;
        if (next.length > prompt.maxLength) throw new Error('Message is full. Dictation stopped.');
        prompt.value = session.draft = next;
        session.dictated = true;
        if (data.multiple_hosts || data.single_host || data.host_choices?.length) {
          if (session.hasTarget || data.multiple_hosts) session.manual = true;
          session.hasTarget = true;
          session.hosts = data.host_choices;
        }
        prompt.scrollTop = prompt.scrollHeight;
        prompt.dispatchEvent(new Event('input', {bubbles:true}));
      }).catch(error => {
        if (active !== session) return;
        cancel();
        setStatus(error.message, true);
      }).finally(() => {
        if (active !== session) return;
        session.pending--;
        if (session.stopping && !session.pending) cancel();
        else render();
      });
    }

    function frame(session, samples) {
      if (active !== session || session.stopping) return;
      let power = 0;
      for (const sample of samples) power += sample * sample;
      session.frames.push(samples);
      const rms = Math.sqrt(power / samples.length);
      level.value = 20 * Math.log10(Math.max(1, rms) / 32768);
      if (rms > 120) {
        session.voiced++;
        session.silence = 0;
      } else if (!session.voiced) {
        if (session.frames.length > 3) session.frames.shift();
      } else session.silence++;
      if (session.silence >= 10 || session.frames.length >= 240) flush(session);
    }

    async function listMicrophones(session, track) {
      if (!navigator.mediaDevices.enumerateDevices) return;
      try {
        const devices = await navigator.mediaDevices.enumerateDevices();
        if (session !== active || !session.stream) return;
        const selected = track.getSettings?.().deviceId;
        device.replaceChildren();
        for (const input of devices.filter(item => item.kind === 'audioinput' && item.deviceId)) {
          device.add(new Option(input.label || 'Microphone ' + (device.length + 1), input.deviceId));
        }
        if (selected) device.value = selected;
        device.hidden = !device.length;
      } catch (_) { device.hidden = true; }
    }

    async function start() {
      if (state.busy || state.sending || !state.open || document.hidden) return;
      if (!window.isSecureContext || !navigator.mediaDevices?.getUserMedia || !window.AudioWorkletNode) {
        setStatus('Dictation needs HTTPS or localhost and a browser with microphone support.', true);
        return;
      }
      const session = active = {chat:state.current, frames:[], voiced:0, silence:0, pending:0,
        controller:new AbortController(), queue:Promise.resolve()};
      setBusy(false);
      render();
      try {
        const context = session.context = new AudioContext({sampleRate:16000});
        if (context.sampleRate !== 16000) throw new Error('Unsupported audio sampling rate');
        await context.resume();
        if (active !== session) return;
        session.loadingSettings = true;
        session.settings = await api('/voice',{signal:session.controller.signal});
        if (!['local','openai'].includes(session.settings.engine)) throw new Error();
        session.loadingSettings = false;
        if (active !== session) return;
        if (language.options.length === 3 && session.settings.languages) {
          const labels = new Intl.DisplayNames([navigator.language,'en'],{type:'language'});
          for (const code of session.settings.languages) {
            if (['auto','de','en'].includes(code)) continue;
            const entry = new Option(code.toUpperCase(),code);
            entry.title = labels.of(code);
            language.add(entry);
          }
        }
        if (!overrideLanguage) language.value = session.settings.language;
        await context.audioWorklet.addModule(new URL('../../app/js/ai_voice_worklet.js?v=1', apiBase + '/'));
        if (active !== session) return;
        const audio = {channelCount:1, noiseSuppression:true, echoCancellation:true, autoGainControl:true};
        if (device.value) audio.deviceId = {exact:device.value};
        const stream = await navigator.mediaDevices.getUserMedia({audio});
        if (active !== session) { stream.getTracks().forEach(track => track.stop()); return; }
        session.stream = stream;
        const node = session.node = new AudioWorkletNode(context, 'pbgui-dictation');
        node.port.onmessage = event => frame(session, event.data);
        node.onprocessorerror = () => finish(session);
        const track = stream.getAudioTracks()[0];
        track.onended = () => finish(session);
        listMicrophones(session, track);
        context.createMediaStreamSource(stream).connect(node).connect(context.destination);
        session.timer = setTimeout(() => finish(session), 120000);
        render();
      } catch (error) {
        if (active !== session) return;
        cancel();
        if (session.loadingSettings) return setStatus('Voice settings unavailable.',true);
        if (error.name === 'OverconstrainedError') device.replaceChildren();
        setStatus(error.name === 'NotAllowedError' ? 'Allow microphone access in your browser to dictate.' :
          'Microphone unavailable. Check the input device and browser settings.', true);
      }
    }

    handsFree.addEventListener('change', () => {
      if (active && !handsFree.checked) { active.verifying = false; render(); }
    });
    device.addEventListener('change', () => {
      if (!active || device.disabled) return;
      cancel();
      start();
    });
    language.addEventListener('change', () => {overrideLanguage = true; render();});
    mic.addEventListener('click', () => {
      if (active?.stopping) cancel();
      else if (active) finish(active);
      else start();
    });
    document.addEventListener('visibilitychange', () => { if (document.hidden) cancel(); });
    render();
    return {cancel, render, recording:() => !!active};
  }

  function bindComposeResize(compose, prompt) {
    var key = 'pbgui.ai.compose.height', preferred = 64, drag = null;
    try { preferred = Number(localStorage.getItem(key)) || preferred; } catch (_) {}
    var handle = el('div', 'pai-compose-resize');
    handle.tabIndex = 0;
    handle.setAttribute('role', 'separator');
    handle.setAttribute('aria-orientation', 'horizontal');
    handle.setAttribute('aria-label', 'Resize message input');
    handle.title = 'Drag up or down to resize message input';
    compose.prepend(handle);
    function apply() {
      var maximum = Math.max(44, Math.min(500, Math.floor(window.innerHeight * 0.45)));
      var height = Math.max(44, Math.min(maximum, preferred));
      prompt.style.height = height + 'px';
      handle.setAttribute('aria-valuemin', '44');
      handle.setAttribute('aria-valuemax', String(maximum));
      handle.setAttribute('aria-valuenow', String(height));
    }
    function save() { try { localStorage.setItem(key, String(Math.round(prompt.getBoundingClientRect().height))); } catch (_) {} }
    function finish(event) {
      if (!drag || (event.pointerId != null && event.pointerId !== drag.id)) return;
      drag = null;
      handle.classList.remove('active');
      save();
    }
    handle.addEventListener('pointerdown', function (event) {
      if (event.button !== 0 || drag) return;
      event.preventDefault();
      drag = {id:event.pointerId, y:event.clientY, height:prompt.getBoundingClientRect().height};
      handle.setPointerCapture(event.pointerId);
      handle.classList.add('active');
    });
    handle.addEventListener('pointermove', function (event) {
      if (!drag || event.pointerId !== drag.id) return;
      preferred = Math.max(44, Math.min(500, window.innerHeight * 0.45, drag.height + drag.y - event.clientY));
      apply();
    });
    ['pointerup', 'pointercancel', 'lostpointercapture'].forEach(function (type) { handle.addEventListener(type, finish); });
    handle.addEventListener('keydown', function (event) {
      if (!['ArrowUp','ArrowDown','Home','End'].includes(event.key)) return;
      event.preventDefault();
      preferred = Number(handle.getAttribute('aria-valuenow')) + (event.key === 'ArrowUp' ? 20 : -20);
      if (event.key === 'Home') preferred = 44;
      if (event.key === 'End') preferred = Number(handle.getAttribute('aria-valuemax'));
      apply(); save();
    });
    window.addEventListener('blur', finish);
    window.addEventListener('resize', apply);
    apply();
  }

  function collectContext(options) {
    return window.PBGuiAI && typeof window.PBGuiAI.collectContext === 'function' ? window.PBGuiAI.collectContext(options) : {};
  }

  function collectDisplayContext() {
    return collectContext({ include_controls: false });
  }

  function renderContext(context) {
    if (!root) return;
    context = context || {};
    var values = [];
    if (context.title || context.page_key) values.push(context.title || context.page_key);
    if (context.section) values.push('Section: ' + context.section);
    if (context.selected_optimizer_run_count != null) {
      var total = context.selected_optimizer_run_count;
      var included = (context.entities || []).length;
      values.push('Optimizer runs: ' + (included < total ? included + ' of ' : '') + total + ' selected');
    } else (context.entities || []).slice(0, 4).forEach(function (entity) {
      if (entity.kind === 'strategy_explorer') return; // Internal tab binding, already shown by page title.
      values.push(String(entity.kind || 'item') + ': ' + String(entity.name || ''));
    });
    (context.evidence || []).slice(0, 2).forEach(function (item) {
      var lineCount = String(item.content || '').split('\n').filter(Boolean).length;
      values.push(String(item.title || 'Visible evidence') + ': ' + lineCount + ' lines');
    });
    if (context.focused_field) values.push('Field: ' + String(context.focused_field.label || context.focused_field.path || ''));
    if (!values.length) values.push('Current page');
    var signature = JSON.stringify(values);
    if (signature === state.contextSignature) return;
    state.contextSignature = signature;
    var chips = root.querySelector('.pai-context-chips');
    chips.textContent = '';
    values.forEach(function (value) { chips.appendChild(el('span', 'pai-context-chip', value)); });
  }

  function refreshLiveContext() {
    var context = collectDisplayContext();
    renderContext(context);
  }

  function updateJevAvailability(provider, container) {
    var disconnected = provider && provider !== 'openrouter'
      && state.providers.openrouter && state.providers.openrouter.connected === false;
    var note = container.querySelector('.pai-jev-availability');
    if (!disconnected) {
      if (note) note.remove();
      return;
    }
    if (!note) {
      note = el('div', 'pai-jev-availability');
      container.appendChild(note);
    }
    note.textContent = 'Jev unavailable: connect OpenRouter in AI Setup.';
  }

  async function refreshUsage() {
    var generation = ++state.usageGeneration;
    if (state.usageTimer) clearTimeout(state.usageTimer);
    state.usageTimer = null;
    var container = root.querySelector('#pai-usage');
    var provider = selectedProvider(), profile = selectedProfile();
    var displayKey = provider + '|' + profile;
    if (displayKey !== state.usageDisplayKey) {
      state.usageDisplayKey = displayKey;
      state.usageSignature = '';
      container.textContent = 'Loading usage…';
    }
    if (!provider || !state.open) { container.textContent = ''; return; }
    try {
      var usage = await api('/usage?provider=' + encodeURIComponent(provider) + '&profile=' + encodeURIComponent(profile));
      if (generation !== state.usageGeneration || !state.open || provider !== selectedProvider() || profile !== selectedProfile()) return;
      var signature = JSON.stringify(usage);
      if (signature !== state.usageSignature) {
        state.usageSignature = signature;
        if (provider === 'openrouter') window.PBGuiAIUsage.renderOpenRouter(container, usage);
        else if (provider === 'deepseek') window.PBGuiAIUsage.renderDeepSeek(container, usage);
        else if (provider === 'claude-code') container.textContent = 'Subscription usage limits unavailable';
        else window.PBGuiAIUsage.render(container, usage);
      }
    } catch (error) {
      if (generation === state.usageGeneration) {
        state.usageSignature = '';
        container.textContent = 'Usage currently unavailable';
      }
    } finally {
      if (generation === state.usageGeneration && state.open) {
        updateJevAvailability(provider, container);
        api('/status').then(function (status) {
          if (generation !== state.usageGeneration || !state.open || provider !== selectedProvider()) return;
          var previous = state.providers['claude-code'] || {};
          state.providers = status.providers || {};
          updateJevAvailability(provider, container);
          var current = state.providers['claude-code'] || {};
          if (JSON.stringify([previous.available,previous.connected,previous.catalog]) !== JSON.stringify([current.available,current.connected,current.catalog])) state.claudeInventoryPending = true;
          if (!state.busy && state.claudeInventoryPending) {
            state.claudeInventoryPending = false;
            var selected = root.querySelector('#pai-provider').value;
            var model = root.querySelector('#pai-model').value;
            var effort = root.querySelector('#pai-effort').value;
            var speed = root.querySelector('#pai-speed').value;
            var rebuilding = rebuildProviders(selected, model, true);
            var catalogGeneration = state.modelGeneration;
            rebuilding.then(function (loaded) {
              if (loaded && catalogGeneration === state.modelGeneration && selected === root.querySelector('#pai-provider').value && model === root.querySelector('#pai-model').value) {
                rebuildEfforts(effort); rebuildSpeeds(speed);
              }
            });
          }
        }).catch(function () {});
        state.usageTimer = setTimeout(refreshUsage, 30000);
      }
    }
  }

  function startContextWatch() {
    stopContextWatch();
    refreshLiveContext();
    refreshUsage();
    state.contextTimer = window.setInterval(refreshLiveContext, 500);
  }

  function stopContextWatch() {
    ++state.usageGeneration;
    if (state.usageTimer) clearTimeout(state.usageTimer);
    state.usageTimer = null;
    if (state.contextTimer) window.clearInterval(state.contextTimer);
    state.contextTimer = null;
  }

  function setStatus(text, error) {
    var node = root.querySelector('.pai-status');
    node.textContent = text || '';
    node.classList.toggle('error', !!error);
  }

  function updateWorkingIndicator(conversation) {
    if (state.workTimer) clearInterval(state.workTimer);
    state.workTimer = null;
    var node = root.querySelector('.pai-working');
    node.hidden = !state.busy;
    if (!state.busy) { state.workSince = 0; state.workIdentity = ''; return; }
    var identity = conversation ? state.current + ':' + (conversation.active_turn_id || 'pending')
      : (state.workIdentity.startsWith(state.current + ':') ? state.workIdentity : state.current + ':pending');
    if (!state.workSince || state.workIdentity !== identity) {
      state.workSince = Date.now();
      state.workIdentity = identity;
    }
    var history = (conversation || {}).activity_history || [];
    var started = Number((history[0] || {}).timestamp) * 1000;
    if (Number.isFinite(started) && started > 0 && started <= Date.now()) state.workSince = Math.min(state.workSince, started);
    function tick() {
      var seconds = Math.max(0, Math.floor((Date.now() - state.workSince) / 1000));
      var hours = Math.floor(seconds / 3600);
      var minutes = Math.floor(seconds / 60) % 60;
      node.querySelector('.pai-working-time').textContent = (hours ? hours + ':' + String(minutes).padStart(2, '0') : String(minutes)) + ':' + String(seconds % 60).padStart(2, '0');
    }
    tick();
    if (state.open) state.workTimer = setInterval(tick, 1000);
  }

  function setBusy(busy, conversation) {
    var finished = state.busy && !busy;
    state.busy = !!busy;
    if (busy) dictation?.cancel();
    dictation?.render();
    if (finished && state.open && selectedProvider() === 'deepseek') refreshUsage();
    var claudeBlocked = selectedProvider() === 'claude-code' && !(state.providers['claude-code'] || {}).connected;
    updateWorkingIndicator(conversation);
    if (conversation) state.lastUsage = {
      key: conversation.conversation_id + '|' + conversation.provider + '|' + conversation.model,
      context_usage: conversation.context_usage, token_usage: conversation.token_usage
    };
    var usageKey = state.current + '|' + selectedProvider() + '|' + root.querySelector('#pai-model').value;
    var reported = state.lastUsage && state.lastUsage.key === usageKey ? state.lastUsage : {};
    var usage = reported.context_usage;
    var tokens = root.querySelector('#pai-token-usage');
    if (tokens && window.PBGuiAIUsage.renderTokens) window.PBGuiAIUsage.renderTokens(tokens, reported.token_usage);
    var meter = root.querySelector('.pai-context-meter');
    var available = usage && Number.isFinite(usage.used_tokens) && usage.used_tokens >= 0 && Number.isFinite(usage.limit_tokens) && usage.limit_tokens > 0;
    var percent = available ? Math.min(100, Math.round(100 * usage.used_tokens / usage.limit_tokens)) : null;
    meter.textContent = available ? percent + '%' : '—';
    meter.style.setProperty('--pai-context-percent', (percent || 0) + '%');
    meter.classList.toggle('unavailable', !available);
    meter.title = available ? 'Context: ' + usage.used_tokens.toLocaleString() + ' / ' + usage.limit_tokens.toLocaleString() + ' tokens (last reported)' : 'Context usage unavailable from this provider';
    meter.setAttribute('aria-label', meter.title);
    root.querySelector('.primary').hidden = busy;
    root.querySelector('.primary').disabled = !busy && (state.sending || claudeBlocked || state.modelsLoading || dictation?.recording());
    root.querySelector('.danger').hidden = !busy;
    root.querySelector('textarea').disabled = busy;
    renderChatImageDrafts();
    root.querySelector('.pai-retry').disabled = busy || claudeBlocked;
    root.querySelector('#pai-provider').disabled = busy || !root.querySelector('#pai-provider').options.length;
    root.querySelector('#pai-model').disabled = busy || state.modelsLoading || !Object.keys(state.models).length;
    root.querySelector('#pai-effort').disabled = busy || state.modelsLoading || root.querySelector('#pai-effort').hidden;
    root.querySelector('#pai-speed').disabled = busy || state.modelsLoading || root.querySelector('#pai-speed').hidden;
    root.querySelector('.pai-new').disabled = busy || claudeBlocked || state.modelsLoading;
    updateSettingsSummary();
  }

  async function refreshAll() {
    try {
      state.preferencesReady = api('/preferences');
      var preferences = await state.preferencesReady;
      var approvalButton = root.querySelector('.pai-approval-toggle');
      approvalButton.dataset.saved = preferences.approval_mode === 'auto' ? 'auto' : 'ask';
      approvalButton.disabled = false;
      updateApprovalMode();

      if (!state.drawerPinnedDirty) state.drawerPinned = preferences.drawer_pinned === true;
      if (!state.resizing && !state.drawerWidthDirty) applyWidth(preferences.drawer_width);
      else applyDrawerLayout();
      notifyLayoutChange();
      var status = await api('/status');
      state.providers = status.providers || {};
      var saved = !state.selectionDirty && preferences.selection;
      if (saved) {
        state.savedSelection = saved;
        state.selectionDirty = true;
        state.profile = saved.profile || 'default';
        var restoring = rebuildProviders(saved.provider === 'chatgpt' ? 'chatgpt:' + state.profile : saved.provider, saved.model, 'saved');
        var restoreGeneration = state.modelGeneration;
        var restored = await restoring;
        if (restoreGeneration === state.modelGeneration && state.savedSelection === saved) {
          rebuildEfforts(saved.effort || '');
          rebuildSpeeds(saved.service_tier || '');
          var selected = currentSelection();
          if (restored && saved.provider === 'claude-code' && selected.provider === saved.provider &&
              selected.model && selected.model !== saved.model && state.models[selected.model]) {
            var notice = el('div', 'pai-usage');
            notice.id = 'pai-model-notice';
            notice.setAttribute('role', 'status');
            notice.textContent = saved.model + ' is no longer listed. Selected ' + state.models[selected.model].name + '.';
            root.querySelector('#pai-model-cost').before(notice);
            function clearNotice() {
              notice.remove();
              root.querySelector('#pai-model').removeEventListener('change', clearNotice);
              root.querySelector('#pai-provider').removeEventListener('change', clearNotice);
            }
            root.querySelector('#pai-model').addEventListener('change', clearNotice);
            root.querySelector('#pai-provider').addEventListener('change', clearNotice);
            await persistSelection();
          }
        }
      } else {
        await rebuildProviders();
      }
      await loadConversations();
    } catch (error) { setStatus(error.message, true); }
  }

  function applyWidth(value) {
    state.drawerWidth = Math.max(180, Number(value || 460));
    applyDrawerLayout();
  }

  function applyDrawerLayout() {
    var desktop = window.innerWidth > 760;
    var maxWidth = state.drawerPinned && desktop ? Math.max(180, window.innerWidth - 360) : window.innerWidth;
    var width = Math.round(Math.min(state.drawerWidth, maxWidth));
    var pinned = !!(root && state.open && state.drawerPinned && desktop);
    if (root && desktop) root.style.width = width + 'px';
    document.documentElement.style.setProperty('--pbgui-ai-drawer-width', width + 'px');
    document.documentElement.classList.toggle('pbgui-ai-drawer-pinned', pinned);
    if (!root) return;
    root.classList.toggle('pinned', state.drawerPinned);
    var pin = root.querySelector('.pai-pin');
    if (!pin) return;
    pin.setAttribute('aria-pressed', state.drawerPinned ? 'true' : 'false');
    pin.setAttribute('aria-label', state.drawerPinned ? 'Overlay AI over PBGui' : 'Place AI beside PBGui');
    pin.title = state.drawerPinned ? 'Overlay AI over PBGui' : 'Place AI beside PBGui';
  }

  function notifyLayoutChange() {
    window.requestAnimationFrame(function () {
      if (!window.Plotly || !Plotly.Plots || typeof Plotly.Plots.resize !== 'function') return;
      document.querySelectorAll('.js-plotly-plot').forEach(function (plot) {
        if (plot.offsetParent !== null) Plotly.Plots.resize(plot);
      });
    });
  }

  async function togglePinned() {
    state.drawerPinnedDirty = true;
    state.drawerPinned = !state.drawerPinned;
    applyDrawerLayout();
    notifyLayoutChange();
    try {
      await saveDrawerPreferences();
    } catch (error) { setStatus(error.message, true); }
  }

  async function saveDrawerPreferences(drawerOpen) {
    // Opening during restoration must not overwrite the stored width with 460px.
    await state.preferencesReady;
    var payload = {
      drawer_width: Math.round(state.drawerWidth),
      drawer_open: drawerOpen == null ? state.open : !!drawerOpen,
      drawer_pinned: state.drawerPinned
    };
    state.drawerPreferenceWrite = state.drawerPreferenceWrite.catch(function () {}).then(function () {
      return api('/preferences', {
        method: 'PUT', keepalive: true,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
    });
    return state.drawerPreferenceWrite;
  }

  function currentSelection() {
    return {provider: selectedProvider(), profile: selectedProfile() || 'default',
      model: root.querySelector('#pai-model').value, effort: root.querySelector('#pai-effort').value,
      service_tier: root.querySelector('#pai-speed').hidden ? '' : root.querySelector('#pai-speed').value};
  }

  function persistSelection() {
    if (state.modelsLoading) return state.selectionWrite;
    var selection = currentSelection();
    if (!selection.model || !state.models[selection.model]) return state.selectionWrite;
    state.savedSelection = selection;
    // Serialize snapshots so older writes cannot overwrite a newer choice.
    state.selectionWrite = state.selectionWrite.then(function () {
      return api('/preferences', {method: 'PUT', keepalive: true,
        headers: {'Content-Type': 'application/json'}, body: JSON.stringify({selection: selection})});
    }).then(function () { state.selectionSaveError = ''; }, function (error) {
      state.selectionSaveError = 'AI selection could not be saved: ' + error.message;
      setStatus(state.selectionSaveError, true);
    });
    return state.selectionWrite;
  }

  function bindResize(handle) {
    handle.addEventListener('mousedown', function (event) {
      if (window.innerWidth <= 760 || event.button !== 0 || state.resizing) return;
      event.preventDefault();
      event.stopPropagation();
      state.resizing = true;
      handle.classList.add('active');
      var shield = el('div', 'pai-resize-shield');
      shield.style.cssText = 'position:fixed;inset:0;z-index:2399;cursor:ew-resize;background:transparent;';
      document.body.appendChild(shield);
      var previousUserSelect = document.body.style.userSelect;
      document.body.style.userSelect = 'none';
      var finished = false;
      function move(moveEvent) { state.drawerWidthDirty = true; applyWidth(window.innerWidth - moveEvent.clientX); }
      async function finish() {
        if (finished) return;
        finished = true;
        document.removeEventListener('mousemove', move);
        document.removeEventListener('mouseup', finish);
        window.removeEventListener('blur', finish);
        shield.remove();
        document.body.style.userSelect = previousUserSelect;
        state.resizing = false;
        handle.classList.remove('active');
        notifyLayoutChange();
        try {
          await saveDrawerPreferences();
        } catch (error) { setStatus(error.message, true); }
      }
      document.addEventListener('mousemove', move);
      document.addEventListener('mouseup', finish);
      window.addEventListener('blur', finish);
    });
  }

  function selectedProvider() {
    var value = root.querySelector('#pai-provider').value;
    return value.startsWith('chatgpt:') ? 'chatgpt' : value;
  }

  function selectedProfile() {
    var value = root.querySelector('#pai-provider').value;
    return value.startsWith('chatgpt:') ? value.slice(8) : state.profile;
  }

  function rebuildProviders(preferred, preferredModel, strictModel) {
    var select = root.querySelector('#pai-provider');
    var current = preferred || select.value;
    select.textContent = '';
    var chatgpt = state.providers.chatgpt || {};
    (chatgpt.profiles || (chatgpt.connected ? [{id: 'default', name: 'Default'}] : [])).forEach(function (profile) {
      var option = el('option', '', 'ChatGPT · ' + profile.name);
      option.value = 'chatgpt:' + profile.id;
      select.appendChild(option);
    });
    [ ['opencode-zen', 'OpenCode Zen'], ['opencode-go', 'OpenCode Go'], ['claude-code', 'Claude Agent'], ['openrouter', 'OpenRouter'], ['deepseek', 'DeepSeek'] ].forEach(function (provider) {
      if (!(state.providers[provider[0]] || {}).connected) return;
      var option = el('option', '', provider[1]);
      option.value = provider[0];
      select.appendChild(option);
    });
    if (current && !Array.from(select.options).some(function (option) { return option.value === current; })) {
      var missing = el('option', '', 'Unavailable profile/provider');
      missing.value = current;
      select.appendChild(missing);
    }
    if (current) select.value = current;
    return loadModels(preferredModel, strictModel);
  }

  function newerClaudeModel(saved, models) {
    // Compare numeric versions only. Unknown aliases and variants need an explicit choice.
    var pattern = /^claude-([a-z][a-z0-9]*)-(\d+)(?:-(\d{1,2}))?(?:-\d{8})?$/;
    var best = pattern.exec(saved);
    if (!best) return '';
    var result = '';
    models.forEach(function (model) {
      var candidate = pattern.exec(model.id);
      if (!candidate || candidate[1] !== best[1]) return;
      if (Number(candidate[2]) > Number(best[2]) ||
          (Number(candidate[2]) === Number(best[2]) && Number(candidate[3] || 0) > Number(best[3] || 0))) {
        best = candidate;
        result = model.id;
      }
    });
    return result;
  }

  async function loadModels(preferred, strictModel) {
    var provider = selectedProvider();
    var profile = selectedProfile();
    refreshUsage();
    var select = root.querySelector('#pai-model');
    var current = preferred || select.value;
    var generation = ++state.modelGeneration;
    var effort = root.querySelector('#pai-effort');
    var speed = root.querySelector('#pai-speed');
    state.modelsLoading = true;
    state.models = {};
    select.textContent = '';
    var loading = el('option', '', 'Loading models...');
    loading.value = '';
    loading.disabled = true;
    loading.selected = true;
    select.appendChild(loading);
    select.disabled = true;
    effort.disabled = true;
    speed.hidden = true;
    speed.disabled = true;
    if (provider === 'claude-code' && !(state.providers[provider] || {}).connected) {
      select.replaceChildren();
      var historical = el('option', '', (current || 'Model') + ' · unavailable');
      historical.value = current || '';
      select.appendChild(historical);
      state.modelsLoading = false;
      setBusy(state.busy);
      return;
    }
    if (!provider) {
      state.modelsLoading = false;
      setBusy(state.busy);
      return;
    }
    try {
      var data = await api('/models?provider=' + encodeURIComponent(provider) + '&profile=' + encodeURIComponent(profile));
      if (generation !== state.modelGeneration || provider !== selectedProvider() || profile !== selectedProfile()) return;
      select.textContent = '';
      (data.models || []).forEach(function (model) {
        state.models[model.id] = model;
        var healthStatus = model.health && model.health.status ? ' - ' + String(model.health.status).replace(/_/g, ' ') : '';
        var option = el('option', '', model.name + (model.free ? ' - Free' : '') + (model.decision ? ' - Decision' : '') + (model.provider === 'openrouter' && model.image_input ? ' - Images' : '') + healthStatus);
        option.value = model.id;
        if (model.default) option.selected = true;
        select.appendChild(option);
      });
      if (!select.options.length) {
        var empty = el('option', '', 'No models available');
        empty.value = '';
        empty.disabled = true;
        select.appendChild(empty);
      }
      if (provider === 'claude-code' && strictModel === 'saved' && preferred && !state.models[preferred]) {
        current = newerClaudeModel(preferred, data.models || []) || preferred;
      }
      if (current && Array.from(select.options).some(function (option) { return option.value === current; })) select.value = current;
      else if (current && (strictModel || (provider === 'openrouter' && preferred))) {
        var missing = el('option', '', 'Unavailable model: ' + current);
        missing.value = current;
        select.appendChild(missing);
        select.value = current;
        setStatus('The saved AI model is unavailable. Select a connected model.', true);
      }
      rebuildEfforts();
      rebuildSpeeds();
      state.modelsLoading = false;
      setBusy(state.busy);
      var catalogProblem = (data.models || []).find(function (model) { return model.catalog_error; });
      if (catalogProblem) setStatus(catalogProblem.catalog_error, true);
      return true;
    } catch (error) {
      if (generation !== state.modelGeneration || provider !== selectedProvider() || profile !== selectedProfile()) return;
      state.models = {};
      select.textContent = '';
      var unavailable = el('option', '', 'Models unavailable');
      unavailable.value = '';
      unavailable.disabled = true;
      select.appendChild(unavailable);
      state.modelsLoading = false;
      setBusy(state.busy);
      setStatus(error.message, true);
    }
  }

  function setSettingsOpen(open, persist) {
    state.settingsOpen = !!open;
    root.querySelector('#pai-settings-panel').hidden = !state.settingsOpen;
    root.querySelector('.pai-settings-toggle').setAttribute('aria-expanded', String(state.settingsOpen));
    root.querySelector('.pai-settings-arrow').textContent = state.settingsOpen ? '\u25BC' : '\u25B6';
    if (persist !== false) {
      try { localStorage.setItem('pbgui.ai.settings.open', String(state.settingsOpen)); } catch (_) {}
    }
  }

  function updateSettingsSummary() {
    if (!root) return;
    var model = root.querySelector('#pai-model');
    var effort = root.querySelector('#pai-effort');
    var speed = root.querySelector('#pai-speed');
    var info = selectedModelInfo();
    var option = model.options[model.selectedIndex];
    var name = info.name || (option && option.textContent) || 'Choose a model';
    name = name.replace(/\s+-\s+available$/i, '');
    var parts = [name];
    if (!effort.hidden && effort.options[effort.selectedIndex]) parts.push(effort.options[effort.selectedIndex].textContent);
    if (!speed.hidden && speed.value && speed.options[speed.selectedIndex]) parts.push(speed.options[speed.selectedIndex].textContent);
    var summary = root.querySelector('.pai-settings-summary');
    summary.textContent = parts.join(' · ');
    summary.title = summary.textContent;
  }

  function updateApprovalMode() {
    var button = root.querySelector('.pai-approval-toggle');
    var active = button.dataset.saved === 'auto';
    button.setAttribute('aria-pressed', String(active));
    button.textContent = active ? '\u2713 Auto: ON' : 'Auto: OFF';
    button.title = 'Approve for me';
    button.closest('.pai-approval-mode').classList.toggle('is-auto', active);
  }

  function selectedModelInfo() {
    return state.models[root.querySelector('#pai-model').value] || {};
  }

  function rebuildEfforts(preferred) {
    var model = selectedModelInfo();
    var price = root.querySelector('#pai-model-cost');
    if (state.modelSearch) state.modelSearch.refresh(state.models);
    price.hidden = selectedProvider() !== 'openrouter' || root.querySelector('#pai-model').hidden;
    price.textContent = selectedProvider() === 'openrouter' ? window.PBGuiAIModelSearch.priceText(model) : '';
    root.querySelector('.pai-compose textarea').placeholder = model.decision
      ? 'Ask Jev to choose, rate, or judge yes/no from supplied data.'
      : 'Type a message, paste an image, or drop images here...';
    var select = root.querySelector('#pai-effort');
    var current = preferred == null ? select.value : preferred;
    select.textContent = '';
    var standard = el('option', '', 'Standard' + (model.default_effort ? ' - ' + model.default_effort : ''));
    standard.value = '';
    select.appendChild(standard);
    (model.reasoning_variants || []).forEach(function (variant) {
      var option = el('option', '', variant.label || variant.id);
      option.value = variant.id;
      option.title = variant.description || '';
      select.appendChild(option);
    });
    if (current && Array.from(select.options).some(function (option) { return option.value === current; })) select.value = current;
    select.hidden = select.options.length < 2;
  }

  function rebuildSpeeds(preferred) {
    var model = state.models[root.querySelector('#pai-model').value] || {};
    var select = root.querySelector('#pai-speed');
    var current = preferred == null ? select.value : preferred;
    var tiers = selectedProvider() === 'chatgpt' && Array.isArray(model.service_tiers) ? model.service_tiers : [];
    select.textContent = '';
    var defaultTier = tiers.find(function (tier) { return tier && tier.id === model.default_service_tier; });
    var defaultName = defaultTier ? 'Default (' + String(defaultTier.label || defaultTier.id) + ')' : 'Default speed';
    var modelDefault = el('option', '', defaultName);
    modelDefault.value = '';
    select.appendChild(modelDefault);
    var standard = el('option', '', 'Standard');
    standard.value = 'default';
    select.appendChild(standard);
    tiers.forEach(function (tier) {
      if (!tier || typeof tier.id !== 'string' || !tier.id) return;
      var option = el('option', '', tier.label || tier.id);
      option.value = tier.id;
      option.title = tier.description || 'Fast mode uses more ChatGPT credits';
      select.appendChild(option);
    });
    if (current && Array.from(select.options).some(function (option) { return option.value === current; })) select.value = current;
    select.hidden = !tiers.length;
    select.disabled = state.busy || state.modelsLoading || select.hidden;
  }

  async function loadConversations(preferredId) {
    var generation = ++state.listGeneration;
    try {
      var data = await api('/conversations');
      if (generation !== state.listGeneration) return;
      state.conversations = data.conversations || [];
      var requestedId = preferredId || state.current || window.PBGuiAI.compareChat;
      delete window.PBGuiAI.compareChat;
      var available = state.conversations.some(function (item) { return item.conversation_id === requestedId; });
      var removed = !!requestedId && !available;
      const nextId = available ? requestedId : (state.conversations.length ? state.conversations[0].conversation_id : '');
      if (nextId !== state.current) dictation?.cancel();
      state.current = nextId;
      renderHistory();
      if (state.current) {
        var selectedId = state.current;
        await loadConversation(selectedId);
        if (generation !== state.listGeneration || selectedId !== state.current) return;
        if (removed) setStatus('Selected conversation is no longer available. Showing the nearest available chat.', false);
      } else {
        stopPoll();
        renderMessages([]);
        renderReasoningSummary('');
        renderActivityHistory([]);
        renderProposals([]);
        renderContext(collectDisplayContext());
        setBusy(false);
        setStatus(removed ? 'Selected conversation is no longer available. No saved chats remain.' : '', false);
      }
    } catch (error) { if (generation === state.listGeneration) setStatus(error.message, true); }
  }

  function renderHistory() {
    var list = root.querySelector('.pai-history-list');
    list.textContent = '';
    state.conversations.forEach(function (conversation) {
      var button = el('button', conversation.conversation_id === state.current ? 'selected' : '');
      button.type = 'button';
      button.appendChild(el('span', '', conversation.title || 'New chat'));
      var meta = conversation.model || '';
      if (conversation.busy) meta += ' - working';
      else if (conversation.last_error) meta += ' - needs attention';
      button.appendChild(el('small', '', meta));
      button.addEventListener('click', function () {
        state.selectionDirty = false;
        dictation?.cancel();
        state.current = conversation.conversation_id;
        renderHistory();
        loadConversation(state.current);
      });
      list.appendChild(button);
    });
  }

  async function loadConversation(id) {
    var generation = ++state.requestGeneration;
    try {
      var conversation = await api('/conversations/' + encodeURIComponent(id));
      if (id !== state.current || generation !== state.requestGeneration) return;
      var messages = Array.isArray(conversation.messages) ? conversation.messages : [];
      if (conversation.busy && !messages.length && Array.isArray(state.messageSnapshots[id])) {
        messages = state.messageSnapshots[id];
      } else if (messages.length || !conversation.busy) {
        state.messageSnapshots[id] = messages.slice();
      }
      var box = root.querySelector('.pai-messages');
      var savedScroll = window.PBGuiAIMessageView.capture(box, state.messageConversationId !== id);
      if (state.messageConversationId !== id) {
        state.messageConversationId = id;
        state.messageSignature = '';
      }
      renderMessages(messages, !!conversation.busy);
      renderMigrationChart(box, conversation.migration_chart, conversation.analysis_only);
      if (window.PBGuiAIResearch) window.PBGuiAIResearch.render(root.querySelector('.pai-messages'), conversation, apiBase);
      renderReasoningSummary(conversation.reasoning_summary || '');
      renderActivityHistory(conversation.activity_history || [], !!conversation.busy, conversation.streaming_messages || []);
      var uiActions = conversation.analysis_only ? [] : (conversation.ui_actions || []);
      dispatchUiActions(id, uiActions, !!conversation.busy);
      if (!conversation.analysis_only && conversation.migration_chart) {
        const pairs = conversation.migration_chart.markets || [conversation.migration_chart];
        const pending = window.PBGuiAI.pendingMigrationCompare?.(id);
        const pair = pairs.find(p => p.proposal_id && p.proposal_id === pending?.proposal &&
          (!pending.market || pending.market === p.exchange));
        if (pair && state.open) {
          if (uiActions.some(a => a.type === 'backtest.compare_results')) window.PBGuiAI.pendingMigrationCompare?.(id, null);
          else openMigrationCompare(id, pair);
        }
      }
      window.PBGuiAIMessageView.restore(box, savedScroll);
      if (conversation.retry_message) state.retryMessages[id] = conversation.retry_message;
      state.retryImages[id] = conversation.retry_images || [];
      renderContext(collectDisplayContext());
      setBusy(!!conversation.busy, conversation);
      var retry = root.querySelector('.pai-retry');
      retry.hidden = !conversation.last_error || !state.retryMessages[id] || conversation.busy;
      setStatus(state.selectionSaveError || conversation.last_error || (!conversation.busy && conversation.pending_jobs ? 'Waiting for jobs. This chat will continue automatically.' : '') || (!conversation.busy && conversation.analysis_only ? 'Analysis only' : ''), !!state.selectionSaveError || !!conversation.last_error);
      if (!state.selectionDirty && !state.savedSelection) {
        state.profile = conversation.chatgpt_profile || 'default';
        var providerValue = conversation.provider === 'chatgpt' ? 'chatgpt:' + state.profile : conversation.provider;
        if (root.querySelector('#pai-provider').value !== providerValue) {
          await rebuildProviders(providerValue, conversation.model, true);
        } else if (root.querySelector('#pai-model').value !== conversation.model) {
          await loadModels(conversation.model);
        }
      }
      if (id !== state.current || generation !== state.requestGeneration) return;
      if (!state.selectionDirty && !state.savedSelection) {
        rebuildEfforts(conversation.effort || '');
        rebuildSpeeds(conversation.service_tier || '');
      }
      await reconcileProposals(id, generation, conversation);
      if (id !== state.current || generation !== state.requestGeneration) return;
      var pendingPageAction = uiActions.some(function (action) {
        return action && (action.type === 'page.perform_action' || action.type === 'backtest.compare_results' || state.uiActionAcks.has(action.action_id));
      });
      if (conversation.busy || pendingPageAction) schedulePoll(id);
      else if (conversation.pending_jobs) scheduleJobPoll(id, conversation.revision);
      else stopPoll();
      if (!conversation.busy && !conversation.last_error) delete state.retryMessages[id];
      var summary = state.conversations.find(function (item) { return item.conversation_id === id; });
      if (summary) Object.assign(summary, conversation);
      renderHistory();
    } catch (error) {
      if (id === state.current && generation === state.requestGeneration) setStatus(error.message, true);
    }
  }

  function acknowledgeHandledUiAction(actionId) {
    var receipt = state.uiActionAcks.get(actionId);
    if (!receipt || receipt.inFlight || Date.now() < receipt.retryAt) return;
    receipt.inFlight = true;
    return api('/conversations/' + encodeURIComponent(receipt.conversationId) + '/ui-actions/' + encodeURIComponent(actionId) + '/ack', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(receipt.compareStatus ? {compare_status:receipt.compareStatus, context:receipt.context} :
        { context: receipt.context || collectContext(), explorer_result: receipt.explorerResult })
    }).then(function () {
      state.uiActionAcks.delete(actionId);
      if (window.PBGuiAI && typeof window.PBGuiAI.completePageActionNavigation === 'function') {
        window.PBGuiAI.completePageActionNavigation(actionId);
      }
    }).catch(function (error) {
      // The click already completed. Retry only its receipt, never the action.
      receipt.retryAt = Date.now() + 2000;
      if (state.current === receipt.conversationId) {
        setStatus(error && error.message ? error.message : 'PBGui action confirmation failed.', true);
        if (state.open) schedulePoll(receipt.conversationId);
      }
    }).finally(function () { receipt.inFlight = false; });
  }

  function dispatchUiActions(conversationId, actions, busy) {
    var pendingIds = new Set((actions || []).map(function (action) { return String((action || {}).action_id || ''); }));
    state.uiActionAcks.forEach(function (receipt, actionId) {
      if (receipt.conversationId === conversationId && !pendingIds.has(actionId)) state.uiActionAcks.delete(actionId);
    });
    if (busy || !(actions || []).some(function (action) { return action && action.type === 'chat.quick_replies'; })) {
      Array.from(root.querySelectorAll('.pai-quick-replies')).forEach(function (item) { item.remove(); });
    }
    // Only one Compare can own the Results load. Wait for its receipt before starting another.
    var firstCompare = (actions || []).find(a => a.type === 'backtest.compare_results');
    var drafts = (actions || []).filter(a => a.type === 'chat.backtest_drafts');
    if (drafts.length || root.querySelector('.pai-backtest-drafts')) renderBacktestDrafts(conversationId, drafts);
    (actions || []).forEach(function (action) {
      if (action.type === 'chat.backtest_drafts') return;
      if (action.type === 'page.perform_action' && Number.isFinite(action.expires_at)
          && Date.now() >= action.expires_at * 1000) return;
      var compare = action.type === 'backtest.compare_results';
      if (compare && action !== firstCompare) return;
      var actionId = String((action || {}).action_id || '');
      if (!actionId) return;
      if (state.uiActionIds.has(actionId)) { acknowledgeHandledUiAction(actionId); return; }
      if (action.type === 'chat.quick_replies') {
        if (!busy) renderQuickReplies(conversationId, action);
        return;
      }
      function failCompare(error) {
        state.uiActionIds.add(actionId);
        state.uiActionAcks.set(actionId, {conversationId:conversationId, retryAt:0, compareStatus:'failed'});
        acknowledgeHandledUiAction(actionId);
        if (state.current === conversationId) setStatus(error?.message || 'Backtest comparison failed.', true);
      }
      if (compare) action.conversationId = conversationId;
      var explorerAction = action.type === 'page.perform_action' && action.payload?.entity?.kind === 'strategy_explorer';
      if (explorerAction) {
        // Never navigate another open tab to repeat a calculation or export.
        var current = collectContext({include_controls: false});
        if (current.page_key !== action.target.page_key || !(current.entities || []).some(function(item) {
          return item.kind === 'strategy_explorer' && item.name.split('_')[1] === action.payload.entity.name.split('_')[1];
        })) return;
        if (!current.entities.some(function(item) { return item.kind === 'strategy_explorer' && item.name === action.payload.entity.name; })) {
          state.uiActionIds.add(actionId);
          state.uiActionAcks.set(actionId, {conversationId: conversationId, retryAt: 0,
            context: current, explorerResult: {ok:false, error:'stale'}});
          acknowledgeHandledUiAction(actionId);
          return;
        }
      }
      var event = new CustomEvent('pbgui:ai-ui-action', {
        cancelable: true,
        detail: action
      });
      window.dispatchEvent(event);
      if (!event.defaultPrevented) {
        if (compare) return failCompare(action.browser_error);
        if (action.browser_error) setStatus(action.browser_error.message || 'PBGui page action failed.', true);
        return;
      }
      state.uiActionIds.add(actionId);
      if (action.browser_navigation) return; // Destination acknowledges after navigation.
      Promise.resolve(action.browser_completion).then(function (result) {
        var receipt = { conversationId: conversationId, inFlight: false, retryAt: 0 };
        if (compare) {
          receipt.compareStatus = result === 'selected' ? 'selected' : 'compared';
          receipt.context = collectContext({include_controls:false});
        }
        if (explorerAction) {
          receipt.context = collectContext({include_controls:false});
          receipt.explorerResult = result || {ok:false, error:'unavailable'};
        }
        state.uiActionAcks.set(actionId, receipt);
        return acknowledgeHandledUiAction(actionId);
      }).catch(function (error) {
        if (compare) return failCompare(error);
        state.uiActionIds.delete(actionId);
        setStatus(error && error.message ? error.message : 'PBGui page action failed.', true);
      });
    });
  }

  function renderBacktestDrafts(conversationId, actions) {
    const box = root.querySelector('.pai-messages');
    const existing = box.querySelector('.pai-backtest-drafts');
    const signature = actions.map(item => item.action_id).join(',');
    if (existing && existing.dataset.signature === signature) return;
    existing?.remove();
    if (!actions.length) return;
    const row = el('div', 'pai-message assistant pai-backtest-drafts');
    row.dataset.signature = signature;
    const content = el('div', 'pai-bubble');
    content.appendChild(el('div', 'pai-quick-question', 'Unsaved PB9 drafts · Open within 10 minutes'));
    const options = el('div', 'pai-quick-options');
    for (const action of actions) {
      for (const draft of action.payload.drafts) {
        if (!/^[a-f0-9-]{36}$/.test(draft.draft_id)) continue;
        const button = el('button', '', 'Open ' + draft.exchanges + ' · ' + draft.name.slice(-8));
        button.title = draft.name;
        button.type = 'button';
        button.addEventListener('click', function () {
          if (conversationId !== state.current || !row.isConnected) return;
          if (Date.now() > (action.created_at + 600) * 1000) {
            setStatus('Draft expired. Ask for a new draft.', true);
            return;
          }
          const url = new URL('backtest-v9/main_page', apiBase);
          url.searchParams.set('opt_draft_id', draft.draft_id);
          url.searchParams.set('draft_name', draft.name);
          window.open(url.href, '_blank', 'noopener');
        });
        options.appendChild(button);
      }
    }
    content.appendChild(options);
    row.appendChild(content);
    box.appendChild(row);
  }

  function renderQuickReplies(conversationId, action) {
    var payload = action && action.payload && typeof action.payload === 'object' ? action.payload : {};
    var choices = Array.isArray(payload.choices) ? payload.choices : [];
    if (!choices.length) return;
    var box = root.querySelector('.pai-messages');
    var existing = box.querySelector('.pai-quick-replies');
    if (existing) existing.remove();
    var row = el('div', 'pai-message assistant pai-quick-replies');
    var content = el('div', 'pai-bubble');
    content.appendChild(el('div', 'pai-quick-question', String(payload.question || 'Choose an option:')));
    var options = el('div', 'pai-quick-options');
    choices.forEach(function (choice) {
      var button = el('button', '', String((choice || {}).label || ''));
      button.type = 'button';
      button.addEventListener('click', function () {
        var value = String((choice || {}).value || '').trim();
        if (!value || conversationId !== state.current || !row.isConnected) return;
        Array.from(options.querySelectorAll('button')).forEach(function (item) { item.disabled = true; });
        Promise.resolve(sendMessage(value)).finally(function () {
          if (row.isConnected && !state.busy) Array.from(options.querySelectorAll('button')).forEach(function (item) { item.disabled = false; });
        });
      });
      options.appendChild(button);
    });
    var custom = el('button', '', 'Write your own answer…'); custom.type = 'button';
    custom.addEventListener('click', function () { root.querySelector('textarea').focus(); });
    options.appendChild(custom);
    content.appendChild(options);
    row.appendChild(content);
    box.appendChild(row);
    box.scrollTop = box.scrollHeight;
  }

  function renderMessages(messages, busy) {
    var box = root.querySelector('.pai-messages');
    var signature = JSON.stringify([messages, !!busy]);
    if (signature === state.messageSignature) return;
    state.messageSignature = signature;
    box.textContent = '';
    if (!messages.length) {
      activityNode.hidden = true;
      box.appendChild(activityNode);
      box.appendChild(el('div', 'pai-empty', 'Ask about the current PBGui page, selected resource, or installed Passivbot source.'));
      return;
    }
    var lastUser = -1;
    messages.forEach(function (message, index) { if (message.role === 'user') lastUser = index; });
    // Approval continuations have a hidden user turn: the last visible message
    // is the previous assistant answer. New activity belongs below that answer.
    // Once complete, keep its collapsed history immediately before the new answer.
    var activityAfter = busy ? messages.length - 1 : lastUser;
    if (!busy && messages[messages.length - 1].role === 'assistant') activityAfter = messages.length - 2;
    if (activityAfter < 0) box.appendChild(activityNode);
    messages.forEach(function (message, index) {
      var row = el('div', 'pai-message ' + (message.role === 'user' ? 'user' : 'assistant'));
      row.dataset.messageIndex = String(index);
      var bubble = el('div', 'pai-bubble', message.content || '');
      if (message.role !== 'user') window.PBGuiAIMessageView.render(bubble, message.content || '');
      (message.images || []).forEach(function (image, imageIndex) {
        var preview = document.createElement('img');
        preview.className = 'pai-chat-image'; preview.alt = 'Attached image ' + (imageIndex + 1);
        preview.loading = 'lazy'; preview.src = chatImageUrl(state.current, image);
        bubble.appendChild(preview);
      });
      row.appendChild(bubble);
      var actions = el('div', 'pai-message-actions');
      var copy = el('button', '', 'Copy'); copy.type = 'button'; copy.addEventListener('click', function () { copyMessage(message.content || ''); }); actions.appendChild(copy);
      if (message.role === 'user') {
        var rewind = el('button', '', 'Rewind'); rewind.type = 'button'; rewind.addEventListener('click', function () { rewindMessage(index); }); actions.appendChild(rewind);
      }
      row.appendChild(actions);
      box.appendChild(row);
      if (index === activityAfter) box.appendChild(activityNode);
    });
    box.scrollTop = box.scrollHeight;
  }

  // Store only the intent. Resolve the result selectors from the owning chat on arrival.
  async function openMigrationCompare(id, pair) {
    if (id !== state.current || !Array.isArray(pair.selectors)) return;
    setStatus('', false);
    const action = {type:'backtest.compare_results', conversationId:id,
      target:{version:pair.target, page_key:pair.target + '_backtest'},
      payload:{mode:'replace', selectors:pair.selectors}};
    try {
      window.PBGuiAI.pendingMigrationCompare?.(id, {proposal:pair.proposal_id, market:pair.exchange});
      const event = new CustomEvent('pbgui:ai-ui-action', {cancelable:true, detail:action});
      window.dispatchEvent(event);
      if (action.browser_navigation) return;
      window.PBGuiAI.pendingMigrationCompare?.(id, null);
      if (!event.defaultPrevented) throw action.browser_error || new Error('Results Compare is unavailable.');
      await action.browser_completion;
    } catch (error) {
      if (state.current === id) setStatus(error.message, true);
    }
  }

  function renderMigrationChart(box, chart, analysisOnly) {
    const rows = box.querySelectorAll(':scope > .pai-message');
    const index = chart && chart.message_index;
    const anchor = Number.isInteger(index) ? rows[index] : rows[rows.length - 1];
    const signature = chart && JSON.stringify([chart, analysisOnly]);
    if (anchor && signature && anchor.nextElementSibling?.migrationSignature === signature) return;
    box.querySelectorAll('.pai-migration-chart').forEach(node => node.remove());
    if (!chart || !anchor) return;
    const fragment = document.createDocumentFragment();
    if (Array.isArray(chart.markets)) {
      const title = el('strong', 'pai-migration-chart', 'Overall closest match: ' + chart.name +
        ' · mean score ' + Number(chart.score).toFixed(4) + ' (lower is closer)');
      fragment.appendChild(title);
      chart.markets.forEach(pair => appendMigrationChart(fragment, pair, analysisOnly));
    } else appendMigrationChart(fragment, chart, analysisOnly);
    if (chart.run_offer) {
      const offer = chart.run_offer, conversation = state.current;
      const button = el('button', 'pai-btn', 'Create disabled PB' + offer.version.slice(1) + ' Run');
      button.type = 'button';
      button.onclick = async function () {
        if (button.disabled || state.current !== conversation) return;
        button.disabled = true;
        try {
          if (!await confirmAction({title:'Create disabled Run',
            message:'Save ' + offer.winner + ' as ' + offer.account + ' (' + offer.version + ')? Existing bots stay unchanged. The copy will remain disabled.',
            confirmText:'Create disabled Run'})) return;
          if (state.current !== conversation || !button.isConnected) return;
          await api('/conversations/' + encodeURIComponent(conversation) + '/migration-run', {
            method:'POST', headers:{'Content-Type':'application/json'},
            body:JSON.stringify({proposal_id:offer.proposal_id,winner:offer.winner,confirmed:true})
          });
          if (state.current === conversation) await loadConversation(conversation);
        } catch (error) {
          if (state.current === conversation) setStatus(error.message, true);
        } finally { button.disabled = false; }
      };
      let actions = !Array.isArray(chart.markets) && fragment.querySelector('.pai-migration-actions');
      if (!actions) {
        actions = el('div', 'pai-migration-chart pai-migration-actions');
        fragment.appendChild(actions);
      }
      actions.appendChild(button);
    }
    if (fragment.firstElementChild) {
      fragment.firstElementChild.migrationSignature = signature;
      anchor.after(fragment);
    }
  }

  function appendMigrationChart(box, chart, analysisOnly) {
    if (!chart || !Array.isArray(chart.points) || chart.points.length < 2 ||
        chart.points.length > 240 || !chart.points.every(pair => Array.isArray(pair) &&
          pair.length === 2 && pair.every(Number.isFinite))) return;
    const panel = el('div', 'pai-migration-chart');
    panel.style.cssText = 'padding:12px;flex:none;overflow-wrap:anywhere';
    panel.appendChild(el('strong', '', (chart.exchange || 'AI Migration') + ' · ' + chart.status + ' · ' + chart.completed + ' compared' +
      (chart.disqualified ? ' · ' + chart.disqualified + ' disqualified' : '')));
    if (chart.original) panel.appendChild(el('div', '', 'Original: ' + chart.original));
    panel.appendChild(el('div', '', (chart.exchange ? 'Compared result: ' : 'Closest match: ') + chart.name));
    const values = chart.points.flat(), min = Math.min(...values), max = Math.max(...values);
    const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('viewBox', '0 0 480 134');
    svg.setAttribute('width', '100%');
    svg.setAttribute('role', 'img');
    svg.setAttribute('aria-label', 'Equity indexed to 100 from ' + chart.first + ' to ' + chart.last);
    [max, min].forEach((value, i) => {
      const text = document.createElementNS(svg.namespaceURI, 'text');
      text.setAttribute('y', i ? '130' : '13');
      text.setAttribute('fill', 'currentColor');
      text.setAttribute('font-size', '12');
      text.textContent = value.toPrecision(4);
      svg.appendChild(text);
    });
    panel.appendChild(svg);
    [chart.source, chart.target].forEach((version, i) => {
      const line = document.createElementNS(svg.namespaceURI, 'polyline');
      const color = i ? '#65dca9' : '#ffae55';
      line.setAttribute('points', chart.points.map((pair, j) =>
        (68 + j*408/(chart.points.length-1)) + ',' + (126 - 118*(pair[i]-min)/(max-min || 1))).join(' '));
      line.setAttribute('stroke', color);
      line.setAttribute('stroke-width', i ? '2' : '3');
      if (i) line.setAttribute('stroke-dasharray', '6 3');
      line.setAttribute('fill', 'none');
      svg.appendChild(line);
      const legend = el('span', '', 'PB' + version.slice(1) + (i ? ' candidate' : ' reference') +
        ' · ' + chart.points[chart.points.length-1][i].toFixed(2) + '  ');
      legend.style.color = color;
      panel.appendChild(legend);
    });
    panel.appendChild(el('div', '', 'Equity (start = 100) · ' + chart.first + ' – ' + chart.last));
    if (chart.final && chart.gain && chart.drawdown) {
      const wrap = el('div', '');
      wrap.style.overflowX = 'auto';
      const table = el('table', '');
      table.style.cssText = 'width:100%;white-space:nowrap;text-align:right';
      const header = table.createTHead().insertRow();
      ['Metric', 'Original PB' + chart.source.slice(1), 'Match PB' + chart.target.slice(1)].forEach(label => {
        header.appendChild(el('th', '', label));
      });
      header.cells[0].style.textAlign = 'left';
      const body = table.createTBody();
      const percent = value => (value * 100).toFixed(2) + '%';
      function metric(label, pair, format) {
        const row = body.insertRow();
        row.appendChild(el('th', '', label)).style.textAlign = 'left';
        pair.forEach(value => { row.insertCell().textContent = Number.isFinite(value) ? format(value) : '\u2014'; });
      }
      metric('Final equity', chart.final, value => value.toFixed(2));
      metric('Return (shared days)', chart.gain, value => percent(value - 1));
      metric('Max drawdown', chart.drawdown, percent);
      metric('HSL triggers', chart.hsl, String);
      Object.entries(chart.windows || {}).forEach(([days, values]) => {
        metric(days + 'd return', [values.reference, values.candidate], percent);
      });
      wrap.appendChild(table);
      panel.appendChild(wrap);
    }
    if (!analysisOnly && chart.selectors?.length >= 2) {
      const id = state.current;
      const button = el('button', 'pai-btn', 'Open Compare');
      button.type = 'button';
      button.onclick = async () => {
        button.disabled = true;
        try { await openMigrationCompare(id, chart); }
        finally { button.disabled = false; }
      };
      const actions = el('div', 'pai-migration-actions');
      actions.appendChild(button);
      panel.appendChild(actions);
    }
    if (chart.disabled_run) panel.appendChild(el('div', '', 'Run created (disabled): ' + chart.disabled_run));
    box.appendChild(panel);
  }

  function renderReasoningSummary(summary) {
    var details = root.querySelector('.pai-reasoning');
    var text = root.querySelector('.pai-reasoning-text');
    text.textContent = String(summary || '');
    details.hidden = !text.textContent;
  }

  function renderActivityHistory(items, busy, streamingMessages) {
    var details = activityNode;
    var text = details.querySelector('.pai-activity-history');
    var timeline = (items || []).map(function (item) { return { timestamp: Number(item.timestamp) || 0, message: String(item.message || '') }; });
    (streamingMessages || []).forEach(function (item) { timeline.push({ timestamp: Number(item.timestamp) || 0, content: String(item.content || '') }); });
    timeline.sort(function (left, right) { return left.timestamp - right.timestamp; });
    var signature = JSON.stringify(timeline);
    if (text.dataset.signature !== signature) {
      text.dataset.signature = signature;
      text.textContent = '';
      timeline.forEach(function (item) {
        if (item.content) {
          var row = el('div', 'pai-message assistant pai-streaming-message');
          var bubble = el('div', 'pai-bubble');
          window.PBGuiAIMessageView.render(bubble, item.content);
          row.appendChild(bubble); text.appendChild(row);
        } else if (item.message) text.appendChild(el('div', 'pai-activity-step', item.message));
      });
    }
    if (details.dataset.conversation !== state.current || details.dataset.busy !== String(!!busy)) details.open = !!busy;
    details.dataset.conversation = state.current;
    details.dataset.busy = String(!!busy);
    details.classList.toggle('running', !!busy);
    details.hidden = !text.textContent;
  }

  async function copyMessage(text) {
    try { await navigator.clipboard.writeText(String(text || '')); setStatus('Message copied.', false); }
    catch (_) { setStatus('Clipboard access was denied by the browser.', true); }
  }

  async function rewindMessage(messageIndex) {
    dictation?.cancel();
    if (!state.current) return;
    var confirmed = await confirmAction({ title: 'Rewind AI chat', message: 'Remove this message and every response after it?', confirmText: 'Rewind' });
    if (!confirmed) return;
    try {
      var result = await api('/conversations/' + encodeURIComponent(state.current) + '/rewind', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ message_index: messageIndex }) });
      root.querySelector('textarea').value = String(result.restored_prompt || '');
      delete state.retryMessages[state.current];
      state.selectionDirty = true;
      await loadConversation(state.current);
      setStatus('Chat rewound. Edit or resend the restored prompt.', false);
    } catch (error) { setStatus(error.message, true); }
  }

  function suggestedReplies(conversation) {
    // A quoted invitation in the final answer is only a chat reply, never an approval.
    if (!conversation || conversation.analysis_only || conversation.busy || conversation.last_error ||
        conversation.pending_jobs || (conversation.ui_actions || []).some(a => a.type !== 'chat.backtest_drafts')) return null;
    const last = (conversation.messages || []).at(-1);
    if (last?.role !== 'assistant' || last.failed) return null;
    const text = String(last.content || '').trim();
    const closing = text.split(/\n\s*\n/).pop().slice(-600);
    if (/^\s*>/m.test(closing) || closing.includes('~~~') || closing.includes('\x60\x60\x60')) return null;
    const invite = closing.match(/\b(schreib(?:e)?|antworte|sag(?:e)?|tippe|type|write|reply(?: with)?|say)\s+(?:(?:einfach|mir|nur|mit|just)\s+){0,2}[*_: ]*[„“"«‘‚'\x60]([\p{L}\p{N}][\p{L}\p{N} .,+%!?()_–-]{0,79})[“”"»’‘'\x60]/iu);
    const offer = closing.match(/\b(soll ich|shall i|would you like me to)\b[^?\n]{1,300}\?[*_]*$/i);
    if (!invite && (!offer || /\b(oder|or)\b/i.test(offer[0]))) return null;
    const german = /^(schreib|antworte|sag|tippe|soll)/i.test((invite || offer)[1]);
    const label = invite ? invite[2].trim() : (german ? 'Ja, bitte vorbereiten' : 'Yes, please prepare it');
    const choices = [{label:label, value:label}];
    if ((conversation.context?.page_key === 'v9_backtest' || /\bPBv?9\b/i.test(text)) &&
        /test|variant|stabilit/i.test(closing)) {
      choices.push({
        label: german ? 'Autonome Testreihe vorbereiten' : 'Prepare autonomous study',
        value: german
          ? 'Bereite für den vorgeschlagenen Kandidaten auf der besprochenen Börse eine adaptive PB9-Testreihe zur einmaligen Freigabe vor. Bis zu 12 lokale Backtests inklusive nötigem Referenztest. Keine Config speichern, kein Live- oder Cloud-Start.'
          : 'Prepare one review for an adaptive PB9 study of the suggested candidate on the discussed exchange. Up to 12 local backtests including any new baseline. No config saves, live or cloud jobs.'
      });
    }
    if (!invite) {
      const decline = german ? 'Nein, danke' : 'No, thanks';
      choices.push({label:decline, value:decline});
    }
    return {payload:{question:german ? 'Nächster Schritt' : 'Next step', choices:choices}};
  }

  async function reconcileProposals(conversationId, generation, conversation) {
    var proposalGeneration = ++state.proposalGeneration;
    if (state.busy) { renderProposals([]); return; }
    try {
      var data = await api('/proposals?conversation_id=' + encodeURIComponent(conversationId));
      if (proposalGeneration !== state.proposalGeneration || conversationId !== state.current || state.busy || (generation != null && generation !== state.requestGeneration)) return;
      renderProposals(data.proposals || []);
      if (Array.isArray(data.proposals) && !data.proposals.length) {
        const suggestion = suggestedReplies(conversation);
        if (suggestion) {
          const box = root.querySelector('.pai-messages');
          const scroll = window.PBGuiAIMessageView.capture(box, false);
          renderQuickReplies(conversationId, suggestion);
          window.PBGuiAIMessageView.restore(box, scroll);
        }
      }
    } catch (error) {
      if (conversationId === state.current) setStatus(error.message, true);
    }
  }

  function proposalActionLabel(action, version, kind) {
    if (action === 'run_vast_optimizer' && kind === 'holdout_experiment') return 'Run PB9 rotating holdouts';
    if (action === 'publish_github_issue') return 'Publish GitHub issue';
    if (action === 'save_ai_loop_config') return 'Save AI Loop definition';
    if (action === 'run_ai_loop') return 'Run AI Loop';
    if (action === 'run_vast_optimizer') return 'Run normal Vast.ai optimizer';
    if (action === 'replace_ai_loop_gpu') return 'Replace GPU and continue loop';
    if (action === 'save_vast_preferences') return 'Change Vast.ai rental preferences';
    if (action === 'vast_host_block') return 'Change Vast.ai host exclusion';
    if (action === 'reviewed_config_change') return 'Review config change';
    if (action === 'save') return 'Save PB8 optimizer config';
    if (action === 'save_and_queue') return 'Save PB8 config and add to queue';
    if (action === 'queue') return 'Add PB8 config to optimizer queue';
    if (action === 'start_optimize_queue') return 'Start local PB8 optimizer queue jobs';
    if (action === 'download_market_data') return 'Download public market data';
    if (action === 'configure_coin_refresh') return 'Configure Coin Refresh';
    if (action === 'start_backtest_queue') return 'Start local PB9 backtest';
    if (action === 'queue_backtests') return version === 'v9' ? 'Queue PB9 backtests' : 'Queue PB8 backtests';
    if (action === 'create_dashboard') return 'Create PBGui dashboard';
    if (action === 'save_dashboard_layout') return 'Save PBGui dashboard layout';
    if (action === 'python_analysis') return 'Run sandboxed Python analysis';
    if (action === 'jev_analysis') return 'Ask Jev about optimizer results';
    return 'PBGui action';
  }

  function proposalDetail(preview) {
    if (preview.action === 'configure_coin_refresh') return String(preview.exchange || '') + ' · ' + String(preview.effect || '');
    if (preview.action === 'download_market_data') return String(preview.exchange || '') + ' · ' +
      (preview.coins || []).join(', ') + ' · ' + (preview.start_date || 'All supported history') +
      ' – ' + String(preview.end_date || '') + ' · Existing data retained';
    if (preview.action === 'start_backtest_queue') return String(preview.effect || '') + ' · ' + String(preview.name || '');
    if (preview.action === 'run_vast_optimizer' && preview.kind === 'holdout_experiment') {
      return preview.job_count + ' paid Vast.ai runs · USD ' + preview.total_budget + ' total maximum · ' +
        preview.gpu_name + ' · USD ' + preview.budget + ' per run · up to USD ' + preview.max_price_per_hour +
        '/h · ' + preview.hours + ' h each · up to ' + preview.max_rentals + ' concurrent rentals · ' +
        preview.exchanges.join(', ') + ' · up to ' + preview.max_local_backtests + ' local checks · ' +
        (preview.local_autostart ? 'local autostart on' : 'local autostart off, checks will wait in the queue') +
        ' · Holdouts ' + preview.holdouts.map(function (period, index) {
          return '#' + (index + 1) + ' ' + period.start_date + ' → ' + period.end_date;
        }).join(' · ');
    }
    if (preview.action === 'run_vast_optimizer') return (preview.version === 'v9' ? 'PB9' : 'PB8') + ' · Vast.ai · 1 normal optimizer · ' + String(preview.iterations || '') + ' iterations · ' + String(preview.gpu_name || '') + ' · up to USD ' + String(preview.max_price_per_hour) + '/h · USD ' + String(preview.budget) + ' budget · ' + String(preview.hours) + ' hours maximum · ' + ((preview.convergence || {}).convergence_enabled ? 'stop when no improvement' : 'iteration limit') + ' · paid rental and automatic cleanup; no AI Loop';
    if (preview.action === 'vast_host_block') return 'Machine ' + String(preview.machine_id) + ' · Job ' + String(preview.job_id) + ' · ' + String(preview.effect || '');
    if (preview.action === 'publish_github_issue') return String(preview.target || '') + ' · ' + String(preview.login || '') + (preview.encrypted_attachment ? ' · encrypted diagnostic attachment' : '') + (preview.reconcile_only ? ' · check previous publication only' : ' · public');
    if (['save_ai_loop_config', 'run_ai_loop', 'save_vast_preferences', 'replace_ai_loop_gpu'].includes(preview.action)) return String(preview.effect || '') + ' · ' + String(preview.changed_count || 0) + ' changes';
    if (preview.action === 'reviewed_config_change') {
      var detail = String(preview.version || '') + ' · ' + String(preview.kind || '') + ' · ' + String(preview.effect || '') + ' · ' + String(preview.changed_count || 0) + ' changes';
      if (preview.validation && preview.validation.valid === true && preview.version === 'v9') detail += ' · PB9 validation passed';
      var plan = preview.generated_scenario_template;
      if (plan) {
        var windows = (plan.parameters || {}).windows;
        var trainingCount = Array.isArray(windows) ? windows.filter(function (row) { return row.role === 'training'; }).length : Number((plan.parameters || {}).training_windows || 0);
        detail += ' · ' + trainingCount + ' training windows · ' + (plan.holdout_scenarios || []).length + ' holdout windows (excluded from training)';
      }
      return detail;
    }
    if (preview.action === 'jev_analysis') return String(preview.version || '') + ' ' + String(preview.run_name || '') + ' - ' + String(preview.candidate_count || 0) + ' candidates assessed - ' + (preview.max_candidates == null ? 'Jev decides how many to mark' : 'mark at most ' + String(preview.max_candidates)) + ' - USD ' + String(preview.max_cost_usd || '') + ' maximum';
    if (preview.action === 'python_analysis') return String(preview.code_bytes || 0) + ' bytes of code - ' + String((preview.input_summary || {}).bytes || 0) + ' bytes of sanitized JSON input';
    if (preview.action === 'queue_backtests') {
      if (preview.kind === 'strategy_study') {
        const migration = preview.reference_job !== undefined;
        return (migration ? preview.source_version.toUpperCase() + ' → ' + preview.version.toUpperCase() + ' · ' : '') +
          preview.source_name + (preview.source_version === 'v9' ? ' · ' + preview.exchanges.join(', ') +
            ' · ' + preview.start_date + ' – ' + preview.end_date : '') +
          (preview.target_reference ? ' · up to ' + preview.total_jobs +
            ' jobs total including the unchanged baseline first' : '') + (preview.markets ? ' · ' + preview.markets.map(m =>
            m + ' ' + preview.periods[m].start_date + ' – ' + preview.periods[m].end_date).join(' · ') +
            ' · up to ' + preview.total_jobs + ' local backtests including one original per exchange · equal weighting' +
            (preview.reference_autostart ? '' : ' (reference autostart off)') : (migration ? ' · ' + (preview.exchanges || []).join(', ') +
            ' · ' + preview.start_date + ' – ' + preview.end_date : '') + (preview.reference_job ? ' · one additional local reference' +
            (preview.reference_autostart ? '' : ' (autostart off)') : '')) +
          (preview.create_run ? ' · CREATE DISABLED RUN for the same account, no overwrite or start' : '') +
          (preview.approximation ? ' · approximate grid conversion' : '') +
          ' · up to ' + preview.max_backtests + (preview.version === 'v8' ? ' local PB8 validation backtest' : ' local PB9 variants in adaptive rounds') + (preview.markets ? ' per exchange' : '') +
          (preview.advisor ? ' · up to ' + preview.advisor.max_calls + ' additional ' +
            [preview.advisor.provider, preview.advisor.model,
              preview.advisor.profile && preview.advisor.profile !== 'default' ? preview.advisor.profile : '',
              preview.advisor.effort, preview.advisor.service_tier].filter(Boolean).join(' / ') +
            ' calls using provider quota or API billing · ' + preview.advisor.focus_days + 'd focus · share result summaries' +
            ' · may vary numeric strategy fields beyond initial values, including entries and exits' : '') +
          ' · save up to ' + preview.save_top + ' new backtest configs' +
          (preview.may_start_immediately ? ' · may start immediately' : ' · queue autostart off');
      }
      if (preview.kind === 'training_baseline') {
        return preview.source_name + ' · 1 local CPU suite · ' + preview.training_windows.length +
          ' training windows from ' + preview.optimizer_name + ' · no Holdout or Full Time Range' +
          (preview.may_start_immediately ? ' · may start immediately' : ' · queue autostart off');
      }
      if (preview.version === 'v9' && preview.variants) {
        var warnings = preview.variants.filter(function(item) { return item.warning; }).length;
        return preview.source_name + ' · ' + preview.job_count + ' local variants vs original' +
          (warnings ? ' · Warning: ' + warnings + ' outside optimizer bounds' : '') +
          (preview.may_start_immediately ? ' · may start immediately' : ' · queue autostart off');
      }
      if (preview.per_exchange) {
        var period = preview.start_date ? preview.start_date + ' → ' + preview.end_date : 'Dates per source';
        return preview.candidates.length + ' sources × ' + preview.exchanges.join(', ') + ' · ' +
          preview.job_count + ' separate local jobs · ' + period + ' · Suite off' +
          (preview.may_start_immediately ? ' · may start immediately' : ' · queue autostart off');
      }
      if (preview.source_resource) return String(preview.source_name || 'Backtest result') + ' · ' +
        String(preview.start_date || '') + ' → ' + String(preview.end_date || '') + ' · ' +
        String(preview.job_count || 0) + ' separate jobs · ' + (preview.exchanges || []).join(', ') +
        (preview.may_start_immediately ? ' - may start immediately' : '');
      var validationMode = String(preview.validation_mode || 'configured');
      if (validationMode !== 'configured') return String(preview.job_count || 0) + ' ' + validationMode.replace(/_/g, ' ') + ' validation jobs' + (preview.may_start_immediately ? ' - may start immediately' : '');
      return String(preview.job_count || 0) + ' backtest jobs across ' + String((preview.exchanges || []).length) + ' exchanges' + (preview.may_start_immediately ? ' - may start immediately' : '');
    }
    if (preview.action === 'start_optimize_queue') return 'Local PBGui host · ' + String(preview.job_count || 0) + ' exact queued PB8 optimizer jobs - starts immediately';
    if (preview.action === 'create_dashboard') return 'Create from template ' + String(preview.template || '');
    if (preview.bulk_add_strategy_chart) return preview.changed_count + ' Strategy Charts · ' + preview.skipped.length + ' skipped';
    if (preview.action === 'save_dashboard_layout') return String((preview.layout || {}).rows || 0) + ' rows x ' + String((preview.layout || {}).columns || 0) + ' columns - ' + String(preview.changed_count || 0) + ' changes';
    return String(preview.changed_count || 0) + ' changes' + (preview.may_start_immediately ? ' - may start immediately' : '');
  }

  function proposalReviewText(proposal) {
    var preview = proposal.preview || {};
    if (preview.action === 'python_analysis') {
      var inputReview = preview.input_resource
        ? 'Bound PBGui input resource:\n' + JSON.stringify(preview.input_resource, null, 2)
        : 'Sanitized JSON input:\n' + JSON.stringify(preview.input_data, null, 2);
      return 'Code:\n' + String(preview.code || '') + '\n\nInput summary:\n' + JSON.stringify(preview.input_summary || {}, null, 2) + '\n\n' + inputReview + '\n\nPayload digest:\n' + String(proposal.payload_digest || '');
    }
    return JSON.stringify({ preview: preview, payload_digest: proposal.payload_digest || '' }, null, 2);
  }

  function diffValue(value) {
    if (value === undefined) return 'Not set';
    if (value === null) return 'None';
    if (typeof value === 'string') return value;
    try { return JSON.stringify(value, null, 2); } catch (_) { return String(value); }
  }

  function humanizeDiffName(value) {
    var abbreviations = { adg: 'ADG', eq: 'equity', pct: '%', usd: 'USD', id: 'ID', w: 'weighted' };
    return String(value == null ? '' : value).replace(/_/g, ' ').split(' ').filter(Boolean).map(function (part) {
      return abbreviations[part.toLowerCase()] || part;
    }).join(' ').replace(/^./, function (letter) { return letter.toUpperCase(); });
  }

  function diffPathParts(path) {
    var raw = String(path || 'config');
    var sectionMatch = raw.match(/^[^.[]+/);
    var section = sectionMatch ? sectionMatch[0] : 'config';
    var detail = raw.slice(section.length).replace(/^\./, '');
    var labels = [];
    detail.split('.').filter(Boolean).forEach(function (part) {
      var base = part.replace(/\[[^\]]+\]/g, '');
      if (base) labels.push(humanizeDiffName(base));
      var matches = part.matchAll(/\[([^\]]+)\]/g);
      Array.from(matches).forEach(function (match) { labels.push(humanizeDiffName(match[1])); });
    });
    return { section: detail ? humanizeDiffName(section) : 'Settings', label: labels.join(' / ') || humanizeDiffName(section) };
  }

  function changeKind(change) {
    if (change.kind === 'added' || change.kind === 'removed' || change.kind === 'changed') return change.kind;
    if (!Object.prototype.hasOwnProperty.call(change, 'before') || change.before === null) return 'added';
    if (!Object.prototype.hasOwnProperty.call(change, 'after') || change.after === null) return 'removed';
    return 'changed';
  }

  function appendDiffValue(parent, value, item) {
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      var fields = el('dl', 'pai-change-fields');
      Object.keys(value).forEach(function (key) {
        if (item && String(value[key]) === String(item)) return;
        fields.appendChild(el('dt', '', humanizeDiffName(key)));
        var field = el('dd', '');
        appendDiffValue(field, value[key]);
        fields.appendChild(field);
      });
      if (fields.childNodes.length) parent.appendChild(fields);
      return;
    }
    var rendered = diffValue(value);
    if (rendered.length > 600) {
      var details = el('details', 'pai-change-value');
      details.appendChild(el('summary', '', 'Show full text'));
      details.appendChild(el('div', 'pai-change-value', rendered));
      parent.appendChild(details);
      return;
    }
    parent.appendChild(el('div', 'pai-change-value', rendered));
  }

  function buildChangeCard(change) {
    var path = diffPathParts(change.path);
    var kind = changeKind(change);
    var card = el('div', 'pai-change-card ' + kind);
    var heading = el('div', 'pai-change-heading');
    var label = path.label + (change.item ? ' / ' + humanizeDiffName(change.item) : '');
    heading.appendChild(el('strong', 'pai-change-label', label));
    heading.appendChild(el('span', 'pai-change-kind', kind === 'added' ? 'Added' : kind === 'removed' ? 'Removed' : 'Changed'));
    card.appendChild(heading);
    var values = el('div', 'pai-change-values');
    if (kind === 'changed') {
      var before = el('div', 'pai-change-side before');
      before.appendChild(el('small', '', 'Before'));
      appendDiffValue(before, change.before, change.item);
      values.appendChild(before);
      values.appendChild(el('span', 'pai-change-arrow', '→'));
      var after = el('div', 'pai-change-side after');
      after.appendChild(el('small', '', 'After'));
      appendDiffValue(after, change.after, change.item);
      values.appendChild(after);
    } else {
      appendDiffValue(values, kind === 'added' ? change.after : change.before, change.item);
    }
    card.appendChild(values);
    return { section: path.section, card: card };
  }

  function buildProposalDiff(preview) {
    var diff = el('div', 'pai-diff');
    if (preview.bulk_add_strategy_chart) {
      preview.changes.forEach(function (change) {
        var c = change.after;
        diff.appendChild(el('div', 'pai-change-card added', c.name + ' · Row ' + c.row +
          (c.added_row ? ' (new)' : '') + ', column ' + c.column + ' · PB' + c.version +
          ' · ' + c.bot + ' · ' + c.side + ' · ' + c.interval));
      });
      if (preview.skipped.length) diff.appendChild(el('h4', '', 'Skipped'));
      preview.skipped.forEach(function (item) {
        diff.appendChild(el('div', 'pai-proposal-detail', item.name + ' · ' + item.reason));
      });
      return diff;
    }
    if (preview.version === 'v9' && Array.isArray(preview.variants) && preview.variants.length) {
      if (Array.isArray(preview.changes) && preview.changes.length) {
        diff.appendChild(buildProposalDiff({changes: preview.changes}));
      }
      preview.variants.forEach(function (variant, index) {
        variant = variant || {};
        var group = el('section', 'pai-change-group');
        group.appendChild(el('h4', '', 'Variant ' + (index + 1)));
        var settings = variant.backtest || {};
        var scope = [];
        if (Array.isArray(settings.exchanges)) scope.push(settings.exchanges.join(', '));
        if (settings.start_date || settings.end_date) {
          scope.push((settings.start_date || 'Source start') + ' → ' + (settings.end_date || 'Source end'));
        }
        if (settings.starting_balance != null) scope.push('Starting balance: ' + diffValue(settings.starting_balance));
        if (scope.length) group.appendChild(el('div', 'pai-proposal-detail', scope.join(' · ')));
        var changes = Array.isArray(variant.changes) ? variant.changes :
          (typeof variant.path === 'string' ? [variant] : []);
        group.appendChild(buildProposalDiff({changes: changes}));
        if (variant.warning) group.appendChild(el('div', 'pai-proposal-detail', variant.warning));
        diff.appendChild(group);
      });
      return diff;
    }
    var groups = new Map();
    (preview.changes || []).forEach(function (change) {
      var rendered = buildChangeCard(change);
      if (!groups.has(rendered.section)) groups.set(rendered.section, []);
      groups.get(rendered.section).push(rendered.card);
    });
    groups.forEach(function (cards, section) {
      var group = el('section', 'pai-change-group');
      group.appendChild(el('h4', '', section));
      var list = el('div', 'pai-change-list');
      cards.forEach(function (card) { list.appendChild(card); });
      group.appendChild(list);
      diff.appendChild(group);
    });
    if (!(preview.changes || []).length) diff.appendChild(el('div', 'pai-proposal-detail', 'No field-level differences were returned.'));
    return diff;
  }

  function buildReviewOverlay() {
    var overlay = el('div', 'pai-review-overlay'); overlay.hidden = true;
    var dialog = el('div', 'pai-review-dialog'); dialog.setAttribute('role', 'dialog'); dialog.setAttribute('aria-modal', 'true');
    var head = el('div', 'pai-review-head'); head.appendChild(el('strong', '', 'Review proposed changes'));
    var close = el('button', '', 'X'); close.type = 'button'; close.setAttribute('aria-label', 'Close proposal review'); close.addEventListener('click', closeProposalReview); head.appendChild(close); dialog.appendChild(head);
    dialog.appendChild(el('div', 'pai-review-content'));
    dialog.appendChild(el('div', 'pai-review-actions'));
    overlay.appendChild(dialog); return overlay;
  }

  function closeProposalReview() {
    var overlay = document.querySelector('.pai-review-overlay');
    if (!overlay) return;
    overlay.hidden = true; overlay.querySelector('.pai-review-content').textContent = ''; overlay.querySelector('.pai-review-actions').textContent = '';
  }

  async function openProposalReview(proposal, card) {
    var reviewToken = '';
    if ((proposal.preview || {}).action === 'reviewed_config_change') {
      var selectedConversation = state.current;
      try {
        var reviewed = await api('/proposals/' + encodeURIComponent(proposal.proposal_id) + '/review', {
          method: 'POST', headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({payload_digest: proposal.payload_digest, conversation_id: selectedConversation})
        });
        if (selectedConversation !== state.current || !card.isConnected) return;
        proposal = reviewed.proposal;
        reviewToken = reviewed.review_token;
      } catch (error) {
        if (selectedConversation === state.current && card.isConnected) {
          setStatus(error.message, true);
          reconcileProposals(selectedConversation);
        }
        return;
      }
    }
    var preview = proposal.preview || {}, overlay = document.querySelector('.pai-review-overlay'), content = overlay.querySelector('.pai-review-content'), actions = overlay.querySelector('.pai-review-actions');
    overlay.dataset.proposalId = proposal.proposal_id;
    content.textContent = ''; actions.textContent = '';
    content.appendChild(el('h3', '', proposalActionLabel(preview.action, preview.version, preview.kind) + (preview.name ? ': ' + String(preview.name) : '')));
    content.appendChild(el('div', 'pai-proposal-detail', proposalDetail(preview)));
    if (preview.action === 'publish_github_issue') {
      content.appendChild(el('h4', '', preview.title));
      content.appendChild(el('pre', 'pai-review-raw', preview.body));
      if (preview.assets_repository) content.appendChild(el('div', 'pai-proposal-detail', 'Encrypted diagnostics will be uploaded to the public asset repository ' + String(preview.assets_repository) + '. Only PBGui support can decrypt them.'));
    }
    else if (preview.action === 'python_analysis') content.appendChild(el('pre', 'pai-review-raw', proposalReviewText(proposal)));
    else {
      content.appendChild(buildProposalDiff(preview));
      var raw = el('details', 'pai-proposal-raw'); raw.appendChild(el('summary', '', 'Raw JSON')); raw.appendChild(el('pre', 'pai-review-raw', proposalReviewText(proposal))); content.appendChild(raw);
    }
    var reject = el('button', '', 'Reject'); reject.type = 'button'; reject.addEventListener('click', async function () { closeProposalReview(); await resolveProposal(proposal, false, card); }); actions.appendChild(reject);
    var approve = el('button', 'primary', preview.action === 'publish_github_issue' ? (preview.reconcile_only ? 'Check previous publication' : 'Publish issue') : preview.action === 'save_ai_loop_config' ? 'Save definition' : 'Approve'); approve.type = 'button'; approve.addEventListener('click', async function (event) { if (preview.action === 'reviewed_config_change' && !event.isTrusted) return; closeProposalReview(); await resolveProposal(proposal, true, card, reviewToken); }); actions.appendChild(approve);
    overlay.hidden = false;
    var closeButton = overlay.querySelector('[aria-label="Close proposal review"]');
    if (closeButton) closeButton.focus();
  }

  function appendAnalysisResult(result) {
    var output = result.output || {};
    var rendered = output.format === 'json' ? JSON.stringify(output.value, null, 2) : String(output.text || '');
    var stderr = String(result.stderr || '');
    var text = 'Python analysis ' + String(result.analysis_status || 'completed') + ' (exit ' + String(result.exit_code) + ').\n\n' + rendered + (stderr ? '\n\nstderr:\n' + stderr : '') + ((result.stdout_truncated || result.stderr_truncated) ? '\n\nOutput was truncated by PBGui limits.' : '');
    var box = root.querySelector('.pai-messages');
    var row = el('div', 'pai-message assistant');
    row.appendChild(el('div', 'pai-bubble', text));
    box.appendChild(row);
    box.scrollTop = box.scrollHeight;
  }

  function renderProposals(proposals) {
    clearTimeout(state.proposalExpiryTimer);
    var list = root.querySelector('.pai-proposals');
    list.textContent = '';
    (proposals || []).forEach(function (proposal) {
      if (state.resolvingProposalIds.has(String(proposal.proposal_id || ''))) return;
      var preview = proposal.preview || {};
      var card = el('div', 'pai-proposal');
      var main = el('div', 'pai-proposal-main');
      main.appendChild(el('div', 'pai-proposal-title', proposalActionLabel(preview.action, preview.version, preview.kind) + (preview.name ? ': ' + String(preview.name) : '')));
      main.appendChild(el('div', 'pai-proposal-detail', proposalDetail(preview)));
      if (preview.action === 'reviewed_config_change' && Number.isFinite(proposal.expires_in_seconds)) {
        var delay = Math.max(0, Math.ceil(proposal.expires_in_seconds * 1000));
        main.appendChild(el('div', 'pai-proposal-detail', 'Expires at ' + new Date(Date.now() + delay).toLocaleTimeString()));
        state.proposalExpiryTimer = setTimeout(function () {
          if (!state.open || state.current !== proposal.conversation_id || !card.isConnected ||
              state.resolvingProposalIds.has(proposal.proposal_id)) return;
          var message = 'Config proposal expired. Ask the assistant to prepare it again.';
          var overlay = document.querySelector('.pai-review-overlay');
          if (overlay && !overlay.hidden && overlay.dataset.proposalId === proposal.proposal_id) {
            overlay.querySelector('.pai-review-actions').textContent = message;
          }
          card.remove();
          setStatus(message, true);
          reconcileProposals(state.current);
        }, delay + 100);
      }
      card.appendChild(main);
      var actions = el('div', 'pai-proposal-actions');
      var reject = el('button', '', 'Reject');
      reject.type = 'button';
      reject.addEventListener('click', function () { resolveProposal(proposal, false, card); });
      actions.appendChild(reject);
      var approve = el('button', 'primary', 'Review changes');
      approve.type = 'button';
      approve.addEventListener('click', function (event) { if (preview.action === 'reviewed_config_change' && !event.isTrusted) return; openProposalReview(proposal, card); });
      actions.appendChild(approve);
      card.appendChild(actions);
      list.appendChild(card);
    });
  }

  async function resolveProposal(proposal, approve, card, reviewToken) {
    var conversationId = state.current;
    var preview = proposal.preview || {};
    if (approve && preview.action === 'reviewed_config_change' && !reviewToken) return;
    var proposalId = String(proposal.proposal_id || '');
    var buttons = Array.from(card.querySelectorAll('button'));
    buttons.forEach(function (button) { button.disabled = true; });
    state.resolvingProposalIds.add(proposalId);
    card.hidden = true;
    if (approve && preview.action !== 'publish_github_issue') {
      var approvalDetail = ['download_market_data', 'configure_coin_refresh', 'start_backtest_queue', 'save_ai_loop_config', 'run_ai_loop', 'run_vast_optimizer', 'save_vast_preferences', 'replace_ai_loop_gpu', 'vast_host_block'].includes(preview.action)
        ? String(preview.effect || '')
        : preview.action === 'reviewed_config_change'
        ? String(preview.effect || '') + '. This approval applies only to the displayed changes; it does not authorize jobs or rentals.'
        : preview.action === 'python_analysis'
        ? 'The reviewed code and sanitized input will run without network or host-data access. Proposal integrity is verified before execution.'
        : preview.action === 'start_optimize_queue'
          ? 'Start ' + String(preview.job_count || 0) + ' exact reviewed PB8 optimizer queue jobs immediately. Proposal integrity and current queued status are verified before execution.'
        : 'Apply ' + String(preview.changed_count || 0) + ' reviewed changes. ' + (preview.may_start_immediately ? 'Queue autostart is enabled; this may start immediately. ' : '') + 'Proposal integrity is verified before execution.';
      var confirmed = await confirmAction({
        title: 'Approve PBGui action',
        message: proposalActionLabel(preview.action, preview.version, preview.kind) + ' ' + String(preview.name || ''),
        detail: approvalDetail,
        confirmText: preview.action === 'save_ai_loop_config' ? 'Save definition' : 'Approve'
      });
      if (!confirmed) {
        card.hidden = false;
        state.resolvingProposalIds.delete(proposalId);
        buttons.forEach(function (button) { button.disabled = false; });
        await reconcileProposals(conversationId);
        return;
      }
    }
    if (!conversationId || conversationId !== state.current) {
      state.resolvingProposalIds.delete(proposalId);
      card.hidden = false;
      buttons.forEach(function (button) { button.disabled = false; });
      setStatus('Action not sent: the conversation changed. Return to the original chat to review it again.', true);
      return;
    }
    setStatus(approve ? 'Applying approved action...' : 'Rejecting proposal...', false);
    try {
      var result = await api('/proposals/' + encodeURIComponent(proposal.proposal_id) + (approve ? '/approve' : '/reject'), {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ payload_digest: proposal.payload_digest, conversation_id: conversationId, ...(reviewToken ? {review_token: reviewToken} : {}) })
      });
      if (result.status === 'executed' && result.action === 'python_analysis') appendAnalysisResult(result);
      if (result.status === 'executed') {
        if (result.action === 'publish_github_issue' && /^https:\/\/github\.com\/msei99\/pbgui\/issues\/\d+$/.test(String(result.issue_url || ''))) {
          var issueRow = el('div', 'pai-message assistant'), issueLink = el('a', '', 'Open published GitHub issue');
          issueLink.href = result.issue_url; issueLink.target = '_blank'; issueLink.rel = 'noopener noreferrer';
          issueRow.appendChild(issueLink); root.querySelector('.pai-messages').appendChild(issueRow);
        }
        if (result.kind === 'strategy_study' && proposal.preview?.reference_job !== undefined) {
          window.PBGuiAI.pendingMigrationCompare?.(conversationId, {proposal:proposal.proposal_id});
        }
        if (window.PBGuiAI && typeof window.PBGuiAI.openQueuedBacktestCompare === 'function') {
          window.PBGuiAI.openQueuedBacktestCompare(result);
        }
        window.dispatchEvent(new CustomEvent('pbgui:ai-action-completed', { detail: result }));
      }
      var continuationStatus = String((result.continuation || {}).status || '');
      if (result.kind === 'holdout_experiment' && result.unconfirmed_job_id) {
        await loadConversation(conversationId);
        setStatus('Experiment interrupted after ' + result.queued_count + ' accepted jobs. Check Vast.ai before retrying. Local checks are paused.', true);
      } else if (result.action === 'vast_host_block' && result.status !== 'executed') {
        if (continuationStatus === 'queued' || continuationStatus === 'running') await loadConversation(conversationId);
        setStatus(result.error?.message || 'Host action outcome is unconfirmed. Read its status; do not repeat approval.', true);
      } else if (continuationStatus === 'queued' || continuationStatus === 'running') {
        setStatus('Approved action completed. Continuing requested workflow...', false);
        await loadConversation(conversationId);
      } else if (continuationStatus === 'watching' || continuationStatus === 'registered') {
        await loadConversation(conversationId);
      } else if (continuationStatus === 'blocked') {
        setStatus(result.continuation.message || 'Config saved, but this chat cannot continue with actions. Use New.', true);
      } else if (continuationStatus === 'not_started') {
        setStatus('Approved action completed, but the AI continuation could not start.', true);
      } else {
        setStatus(result.status === 'executed' ? 'Approved action completed.' : (result.error?.message || 'Proposal ' + String(result.status || 'resolved') + '.'), result.status === 'failed');
      }
    } catch (error) {
      state.resolvingProposalIds.delete(proposalId);
      if (approve && preview.action === 'vast_host_block') {
        // Transport failure is not permission to repeat a write. Read the exact
        // owned proposal instead; pending alone never proves completion.
        try {
          var verified = await api('/proposals/' + encodeURIComponent(proposalId) + '/host-status?conversation_id=' + encodeURIComponent(conversationId));
          if (conversationId === state.current) {
            if (verified.status === 'executed') {
              window.dispatchEvent(new CustomEvent('pbgui:ai-action-completed', {detail: verified}));
              var currentHost = verified.current_host_state;
              setStatus('Host action completed for Machine ' + verified.machine_id + '. ' + (currentHost && typeof currentHost.blocked === 'boolean'
                ? 'Current exclusion: ' + (currentHost.blocked ? 'blocked.' : 'not blocked.')
                : 'Current exclusion could not be verified.'), !currentHost || typeof currentHost.blocked !== 'boolean');
            } else {
              setStatus(verified.error?.message || 'Host action outcome is unconfirmed. Ask the assistant to read its status; do not repeat approval.', true);
            }
          }
        } catch (verificationError) {
          if (conversationId === state.current) setStatus('Host action outcome is unconfirmed. Status read failed; do not repeat approval.', true);
        }
        return;
      }
      if (conversationId === state.current) {
        card.hidden = false;
        buttons.forEach(function (button) { button.disabled = false; });
        setStatus(error.message, true);
      }
    }
    finally {
      await reconcileProposals(conversationId);
      state.resolvingProposalIds.delete(proposalId);
    }
  }

  function emptyChatForTestSelection() {
    return root && !state.busy && !state.sending && !root.querySelector('.pai-messages .pai-message') &&
      !root.querySelector('textarea').value.trim() && !(state.imageDrafts[state.current || ''] || []).length;
  }

  async function applyPendingSetupSelection() {
    var setup = state.pendingSetupSelection;
    if (!setup) return true;
    state.profile = setup.profile || 'default';state.selectionDirty = true;
    var loaded = await rebuildProviders(setup.provider === 'chatgpt' ? 'chatgpt:' + state.profile : setup.provider, setup.model, true);
    if (!loaded || setup !== state.pendingSetupSelection) return false;
    if (!state.models[setup.model]) { setStatus('The tested model is no longer available. Select another model.', true);return false; }
    rebuildEfforts(setup.effort || '');rebuildSpeeds(setup.service_tier || '');
    state.pendingSetupSelection = null;
    if (window.PBGuiAI.pendingTestedSelection === setup) delete window.PBGuiAI.pendingTestedSelection;
    return true;
  }

  async function newConversation(sendGeneration) {
    dictation?.cancel();
    if (typeof sendGeneration !== 'number') sendGeneration = null;
    if (sendGeneration == null && state.pendingSetupSelection && !await applyPendingSetupSelection()) return;
    var provider = selectedProvider();
    var profile = selectedProfile();
    var model = root.querySelector('#pai-model').value;
    if (provider === 'claude-code' && !(state.providers[provider] || {}).connected) { setStatus('Claude is not connected', true); return; }
    if (!provider || !model) return;
    try {
      var context = root.querySelector('#pai-context-toggle').checked ? collectContext() : null;
      var data = await api('/conversations', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ provider: provider, profile: profile, model: model, effort: root.querySelector('#pai-effort').value, service_tier: root.querySelector('#pai-speed').hidden ? '' : root.querySelector('#pai-speed').value, context: context })
      });
      if (sendGeneration != null && sendGeneration !== state.sendGeneration) {
        await api('/conversations/' + encodeURIComponent(data.conversation_id), {method:'DELETE'});
        return;
      }
      state.selectionDirty = false;
      state.current = data.conversation_id;
      await loadConversations(state.current);
      root.querySelector('textarea').focus();
      return data.conversation_id;
    } catch (error) { if (sendGeneration == null || sendGeneration === state.sendGeneration) setStatus(error.message, true); }
  }

  async function sendMessage(override, retryImages) {
    if (dictation?.recording()) return;
    if (state.busy || state.sending || state.modelsLoading) return;
    if (selectedProvider() === 'claude-code' && !(state.providers['claude-code'] || {}).connected) { setStatus('Claude is not connected', true); return; }
    state.sending = true;
    var sendGeneration = ++state.sendGeneration, submitted = false;
    state.sendOwner = sendGeneration;
    try {
    var draftKey = state.current;
    await state.imageReads;
    if (draftKey !== state.current || sendGeneration !== state.sendGeneration) return;
    var images = retryImages || (override == null ? (state.imageDrafts[draftKey] || []).slice() : []);
    var prompt = root.querySelector('textarea');
    var message = String(override == null ? prompt.value : override).trim();
    if (!message && !images.length) return;
    if (!message) message = "Please inspect the attached images.";
    var turnProvider = selectedProvider();
    var turnModel = root.querySelector('#pai-model').value;
    var turnEffort = root.querySelector('#pai-effort').value;
    var turnServiceTier = root.querySelector('#pai-speed').hidden ? '' : root.querySelector('#pai-speed').value;
    setBusy(true);
    if (!state.current) await newConversation(sendGeneration);
    if (!state.current || sendGeneration !== state.sendGeneration) return;
    setBusy(true);
    var conversationId = state.current;
    if (draftKey !== conversationId && override == null) {
      if (images.length) state.imageDrafts[conversationId] = images;
      clearChatImages(draftKey);
      draftKey = conversationId;
      renderChatImageDrafts();
    }
    state.retryMessages[conversationId] = message;
    state.retryImages[conversationId] = [];
    var turnContext = root.querySelector('#pai-context-toggle').checked ? collectContext() : null;
    renderContext(turnContext || {});
    var securitySnapshot = await api('/conversations/' + encodeURIComponent(conversationId));
    if (sendGeneration !== state.sendGeneration || conversationId !== state.current) return;
    if (override == null) prompt.value = '';
    var localResult = override == null && !images.length && securitySnapshot.conversation_id === conversationId && securitySnapshot.analysis_only === false && window.PBGuiAI && typeof window.PBGuiAI.tryLocalCommand === 'function'
      ? window.PBGuiAI.tryLocalCommand(message)
      : { handled: false };
    if (localResult.handled) {
      setBusy(true);
      setStatus(localResult.message || 'PBGui action completed.', false);
      try {
        await api('/conversations/' + encodeURIComponent(conversationId) + '/local-action', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ message: message, context: turnContext })
        });
        delete state.retryMessages[conversationId];
        if (conversationId === state.current) await loadConversation(conversationId);
      } catch (error) {
        if (conversationId === state.current) {
          setBusy(false);
          setStatus('PBGui completed the action, but could not record it: ' + error.message, true);
        }
      }
      return;
    }
    setBusy(true);
    setStatus('Starting model...', false);
    var jevPreviewId = '';
    try {
      if ((state.models[turnModel] || {}).decision && window.PBGuiJevTransferPreview) {
        var review = await window.PBGuiJevTransferPreview.review({
          api: api, confirm: confirmAction, conversationId: conversationId,
          provider: turnProvider, model: turnModel, message: message, decision: true
        });
        if (review.cancelled) {
          if (conversationId === state.current) {
            if (override == null) prompt.value = message;
            setBusy(false);
            setStatus('Jev data transfer cancelled.', false);
          }
          return;
        }
        jevPreviewId = review.previewId;
      }
      if (conversationId !== state.current || sendGeneration !== state.sendGeneration) {
        if (jevPreviewId) await window.PBGuiJevTransferPreview.discard(api, conversationId, jevPreviewId);
        return;
      }
      await api('/conversations/' + encodeURIComponent(conversationId) + '/turns', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          message: message,
          context: turnContext,
          effort: turnEffort,
          service_tier: turnServiceTier,
          model: turnModel,
          provider: turnProvider,
          jev_preview_id: jevPreviewId || null,
          images: images
        })
      });
      submitted = true;
      if (sendGeneration !== state.sendGeneration) {
        await api('/conversations/' + encodeURIComponent(conversationId) + '/cancel', {method:'POST'});
        return;
      }
      if (override == null) clearChatImages(draftKey);
      state.selectionDirty = false;
      if (conversationId === state.current) {
        schedulePoll(conversationId);
        await loadConversation(conversationId);
      }
    } catch (error) {
      if (jevPreviewId && window.PBGuiJevTransferPreview) {
        await window.PBGuiJevTransferPreview.discard(api, conversationId, jevPreviewId).catch(function () {});
      }
      if (conversationId === state.current && sendGeneration === state.sendGeneration) {
        if (override == null) prompt.value = message;
        setBusy(false);
        root.querySelector('.pai-retry').hidden = false;
        setStatus(error.message, true);
      }
    }
    } catch (error) { if (sendGeneration === state.sendGeneration) setStatus(error.message, true); }
    finally {
      if (state.sendOwner === sendGeneration) {
        state.sending = false; state.sendOwner = 0;
        if (sendGeneration === state.sendGeneration && !submitted) setBusy(false);
        else setBusy(state.busy);
        renderChatImageDrafts();
      }
    }
  }

  async function retryTurn() {
    var id = state.current, message = state.retryMessages[id];
    if (!message || state.busy || state.sending) return;
    try {
      var images = await Promise.all((state.retryImages[id] || []).map(async function (image) {
        var response = await fetch(chatImageUrl(id, image), { credentials: 'same-origin', cache: 'no-store' });
        if (!response.ok) throw new Error('Could not load attached image for retry.');
        var blob = await response.blob();
        return readChatImage(blob);
      }));
      if (id === state.current) await sendMessage(message, images.length ? images : (state.imageDrafts[id] || []));
    } catch (error) { setStatus(error.message, true); }
  }

  async function stopTurn() {
    var generation = ++state.sendGeneration, conversationId = state.current;
    state.requestGeneration++; stopPoll(); setBusy(false);
    if (!conversationId) { setStatus('Request stopped.', false); return; }
    try {
      await api('/conversations/' + encodeURIComponent(conversationId) + '/cancel', { method: 'POST' });
      if (generation === state.sendGeneration && conversationId === state.current) await loadConversation(conversationId);
    } catch (error) { if (generation === state.sendGeneration) setStatus(error.message, true); }
  }

  async function deleteConversation() {
    dictation?.cancel();
    if (!state.current) return;
    var conversationId = state.current;
    var confirmed = await confirmAction({
      title: 'Delete AI chat',
      message: 'Delete this conversation and its history?',
      confirmText: 'Delete'
    });
    if (!confirmed || conversationId !== state.current) return;
    stopPoll(); state.requestGeneration++; state.sendGeneration++; state.sending = false; state.sendOwner = 0;
    try {
      await api('/conversations/' + encodeURIComponent(conversationId), { method: 'DELETE' });
      delete state.retryMessages[conversationId]; delete state.retryImages[conversationId];
      clearChatImages(conversationId);
      if (conversationId === state.current) { state.current = ''; setBusy(false); }
      await loadConversations(state.current);
    } catch (error) { setStatus(error.message, true); }
  }

  function scheduleJobPoll(id, revision) {
    stopPoll();
    var generation = state.pollGeneration;
    function current() { return state.open && id === state.current && generation === state.pollGeneration; }
    state.poll = setTimeout(async function tick() {
      if (!current()) return;
      try {
        var update = await api('/conversations/' + encodeURIComponent(id) + '/activity');
        if (!current()) return;
        if (update.busy || !update.pending_jobs || update.revision !== revision) {
          await loadConversation(id);
          return;
        }
      } catch (error) {
        if (current()) setStatus(error.message, true);
      }
      if (current()) state.poll = setTimeout(tick, 5000);
    }, 5000);
  }

  function schedulePoll(conversationId) {
    stopPoll();
    var generation = state.pollGeneration;
    state.poll = setTimeout(async function tick() {
      if (generation !== state.pollGeneration || conversationId !== state.current) return;
      await loadConversation(conversationId);
    }, 1000);
  }

  function stopPoll() {
    state.pollGeneration += 1;
    if (state.poll) clearTimeout(state.poll);
    state.poll = null;
  }

  function openDrawer() {
    build();
    state.open = true;
    updateWorkingIndicator();
    root.classList.add('open');
    root.setAttribute('aria-hidden', 'false');
    applyDrawerLayout();
    notifyLayoutChange();
    renderContext(collectDisplayContext());
    startContextWatch();
    var button = document.getElementById('pbgui-ai-btn');
    if (button) button.setAttribute('aria-expanded', 'true');
    saveDrawerPreferences(true).catch(function (error) { setStatus(error.message, true); });
    selectionReady.then(function () { return loadConversations(); }).catch(function (error) { setStatus(error.message, true); });
  }

  function closeDrawer() {
    if (!root) return;
    dictation?.cancel();
    state.open = false;
    clearTimeout(state.proposalExpiryTimer);
    if (state.workTimer) clearInterval(state.workTimer);
    state.workTimer = null;
    closeProposalReview();
    stopContextWatch();
    root.classList.remove('open');
    root.setAttribute('aria-hidden', 'true');
    applyDrawerLayout();
    notifyLayoutChange();
    var button = document.getElementById('pbgui-ai-btn');
    if (button) { button.setAttribute('aria-expanded', 'false'); button.focus(); }
    saveDrawerPreferences(false).catch(function (error) { setStatus(error.message, true); });
  }

  var facade = window.PBGuiAI || {};
  facade.getSelection = async function () {
    build();
    await selectionReady;
    var write;
    do { write = state.selectionWrite; await write; } while (write !== state.selectionWrite);
    if (state.selectionSaveError) throw new Error(state.selectionSaveError);
    if (state.modelsLoading) throw new Error('AI models are still loading. Try again shortly.');
    var model = root.querySelector('#pai-model').value;
    if (!model || !state.models[model]) throw new Error('Select a connected model in the PBGui AI assistant.');
    return currentSelection();
  };
  facade.isBusy = function () { return state.busy || state.sending || state.loopPromptSending || !!dictation?.recording(); };
  facade.sendLoopPrompt = async function (message) {
    if (typeof message !== 'string' || !message.trim() || message.length > 8000) throw new Error('Invalid Loop request.');
    if (facade.isBusy()) throw new Error('Wait for the current AI turn to finish.');
    state.loopPromptSending = true;
    try {
      await facade.getSelection();
      if (state.busy) throw new Error('Wait for the current AI turn to finish.');
      openDrawer();
      var conversationId = await newConversation();
      if (!conversationId || state.current !== conversationId) throw new Error('Could not select the new AI chat. Try again.');
      await sendMessage(message);
    } finally { state.loopPromptSending = false; }
  };
  facade.open = openDrawer;
  facade.close = closeDrawer;
  facade.toggle = function () { state.open ? closeDrawer() : openDrawer(); };
  window.PBGuiAI = facade;
  window.addEventListener('pbgui:ai-models-changed', function () {
    if (!root || selectedProvider() !== 'openrouter' || state.busy) return;
    var selectedModel = root.querySelector('#pai-model').value;
    var selectedEffort = root.querySelector('#pai-effort').value;
    loadModels(selectedModel).then(function (loaded) { if (loaded) rebuildEfforts(selectedEffort); });
  });

  window.addEventListener('pbgui:ai-model-tested', function (event) {
    var value = event.detail;
    if (!value || typeof value.provider !== 'string' || typeof value.model !== 'string') return;
    state.pendingSetupSelection = value;
    if (!root) return;
    selectionReady = selectionReady.then(async function () {
      if (value !== state.pendingSetupSelection) return;
      if (emptyChatForTestSelection()) {
        await applyPendingSetupSelection();
      } else setStatus('Tested model is ready for New chat.', false);
    }).catch(function (error) { setStatus(error.message, true); });
  });

  window.addEventListener('pbgui:ai-setup-saved', function (event) {
    var value = event.detail;
    if (value && typeof value.provider === 'string' && typeof value.model === 'string') state.pendingSetupSelection = Object.assign({}, value);
  });
  window.addEventListener('resize', function () { if (root) applyWidth(state.drawerWidth); });
  window.addEventListener('pagehide', function () {
    dictation?.cancel();
    if (state.workTimer) clearInterval(state.workTimer);
    state.workTimer = null;
    document.documentElement.classList.remove('pbgui-ai-drawer-pinned');
    stopPoll();
    stopContextWatch();
  });

}());
