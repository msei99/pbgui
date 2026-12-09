/* Host-scoped PB9 version selection. No install is triggered by resolution. */
(function () {
  'use strict';
  let active = null;

  function destroy() {
    if (!active) return;
    active.generation += 1;
    clearTimeout(active.timer);
    active.resolveAbort?.abort();
    active.catalogAbort?.abort();
    active = null;
  }

  function mount(root, options) {
    if (!root) { destroy(); return; }
    if (active && active.root === root && active.options.scope === options.scope) {
      active.options = options;
      updateStatus(active);
      if (Date.now() - active.catalogAt > 300000 && !document.hidden) loadCatalog(active);
      return;
    }
    destroy();
    root.innerHTML = `<div class="panel"><div class="panel-head"><div class="panel-title">PB9 Versions</div></div>
      <div class="panel-body stack">
        <div class="field-help" data-role="current"></div>
        <div class="field-help" data-role="saved"></div>
        <div class="notice">Recommended follows PBGui's tested source and Cloud worker. Other official versions are available for local use. Every installation verifies its Rust wheels and checks live configs before stopping bots.</div>
        <div class="field-grid">
          <div class="field"><label for="pb9-version-kind">Version source</label>
            <select id="pb9-version-kind"><option value="recommended">Recommended</option><option value="tag">Official release tag</option><option value="branch">Latest master</option><option value="commit">Exact commit</option></select></div>
          <div class="field" data-role="ref-field"><label for="pb9-version-ref">Tag or full commit</label>
            <input id="pb9-version-ref" type="text" maxlength="128" list="pb9-release-tags" autocomplete="off"><datalist id="pb9-release-tags"></datalist></div>
        </div>
        <div class="field-help" data-role="catalog" aria-live="polite"></div>
        <div class="notice" data-role="preview" aria-live="polite"></div>
        <div class="button-row"><button class="btn ok" data-role="install" type="button" disabled>Install selected PB9 version</button></div>
      </div></div>`;
    const owner = active = { root, options, generation: 0, timer: 0, catalogAt: 0,
      selection: null, resolveAbort: null, catalogAbort: null };
    owner.kind = root.querySelector('#pb9-version-kind');
    owner.ref = root.querySelector('#pb9-version-ref');
    owner.button = root.querySelector('[data-role="install"]');
    const saved = options.state.selection;
    let draft = saved || {kind: 'recommended', ref: ''};
    try {
      const value = JSON.parse(localStorage.getItem(storageKey(owner)) || 'null');
      if (value && ['recommended', 'tag', 'branch', 'commit'].includes(value.kind) && typeof value.ref === 'string' && value.ref.length <= 128) draft = value;
    } catch (_) { /* Optional navigation storage may be unavailable. */ }
    owner.kind.value = draft.kind;
    owner.ref.value = draft.ref;
    owner.kind.addEventListener('change', () => change(owner, true));
    owner.ref.addEventListener('input', () => change(owner, false));
    owner.button.addEventListener('click', () => {
      if (active !== owner || !owner.selection || !owner.options.allowed) return;
      const selection = Object.assign({}, owner.selection);
      owner.button.disabled = true;
      owner.options.install(selection);
    });
    updateStatus(owner);
    change(owner, false);
    loadCatalog(owner);
  }

  function storageKey(owner) { return 'pbgui.vps.pb9-version.' + owner.options.scope; }
  function text(owner, role, value) { owner.root.querySelector('[data-role="' + role + '"]').textContent = value; }

  function updateStatus(owner) {
    const state = owner.options.state || {};
    text(owner, 'current', 'Installed commit: ' + (state.current_commit || 'Not installed') + ' · Recommended: ' + (state.recommended_commit || 'Unavailable'));
    const saved = state.selection;
    text(owner, 'saved', state.selection_error || (saved
      ? 'Saved for this host: ' + (saved.kind === 'recommended' ? 'Recommended' : saved.ref) + ' (' + saved.commit + ')'
      : 'No custom preference reported by this host. Normal updates use Recommended unless a host-owned choice exists.'));
    owner.button.disabled = !owner.selection || !owner.options.allowed;
    owner.button.title = owner.options.reason || '';
  }

  function change(owner, reset) {
    if (active !== owner) return;
    clearTimeout(owner.timer);
    owner.resolveAbort?.abort();
    owner.generation += 1;
    owner.selection = null;
    owner.button.disabled = true;
    const kind = owner.kind.value;
    if (reset) owner.ref.value = kind === 'branch' ? 'master' : '';
    if (kind === 'branch') owner.ref.value = 'master';
    if (kind === 'recommended') owner.ref.value = '';
    owner.root.querySelector('[data-role="ref-field"]').hidden = kind === 'recommended' || kind === 'branch';
    try { localStorage.setItem(storageKey(owner), JSON.stringify({kind, ref: owner.ref.value})); } catch (_) { /* Non-secret draft only. */ }
    text(owner, 'preview', 'Resolving official commit…');
    const generation = owner.generation;
    owner.timer = setTimeout(() => resolve(owner, generation), 350);
  }

  async function jsonResponse(response) {
    const body = await response.json();
    if (!response.ok) throw new Error(typeof body.detail === 'string' ? body.detail : 'PB9 version request failed');
    return body;
  }

  async function resolve(owner, generation) {
    if (active !== owner || generation !== owner.generation) return;
    const controller = owner.resolveAbort = new AbortController();
    try {
      const response = await fetch(owner.options.apiBase + '/pb9/versions/resolve', {
        method: 'POST', credentials: 'same-origin', signal: controller.signal,
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({kind: owner.kind.value, ref: owner.ref.value.trim()})
      });
      const selection = await jsonResponse(response);
      if (active !== owner || generation !== owner.generation) return;
      owner.selection = selection;
      text(owner, 'preview', 'Install commit: ' + selection.commit + (selection.kind === 'recommended'
        ? ' · Recommended version.' : ' · Custom version. Cloud jobs require the matching published worker.'));
      updateStatus(owner);
    } catch (error) {
      if (active === owner && generation === owner.generation && error.name !== 'AbortError') text(owner, 'preview', error.message);
    }
  }

  async function loadCatalog(owner) {
    if (owner.catalogAbort || active !== owner) return;
    owner.catalogAt = Date.now();
    const controller = owner.catalogAbort = new AbortController();
    try {
      const data = await jsonResponse(await fetch(owner.options.apiBase + '/pb9/versions', {credentials: 'same-origin', signal: controller.signal}));
      if (active !== owner) return;
      const list = owner.root.querySelector('#pb9-release-tags');
      list.replaceChildren();
      (data.tags || []).forEach(tag => { const option = document.createElement('option'); option.value = tag; list.appendChild(option); });
      text(owner, 'catalog', 'Official release tags: ' + ((data.tags || []).join(', ') || 'None available'));
      if (owner.options.state.recommended_commit !== data.recommended_commit && owner.kind.value === 'recommended') change(owner, false);
    } catch (error) {
      if (active === owner && error.name !== 'AbortError') text(owner, 'catalog', error.message);
    } finally { if (active === owner) owner.catalogAbort = null; }
  }

  window.PBGuiPb9Versions = Object.freeze({mount, destroy});
  window.addEventListener('pagehide', destroy);
})();
