(function () {
  'use strict';
  const endpoint = new URL('../../api/ai/migration-request', document.currentScript.src);
  let busy = false;

  function settings(version, run, label, ai) {
    const dialog = document.createElement('dialog');
    dialog.setAttribute('aria-labelledby', 'migration-title');
    dialog.className = 'ai-migration';
    dialog.innerHTML = `<form method="dialog">
      <h2 id="migration-title">AI Migration</h2>
      <strong class="source"></strong>
      <span class="model" role="status">Checking the selected AI model…</span>
      <label>Target<select name="target"><option value="v8">PB8</option><option value="v9">PB9</option></select></label>
      <fieldset class="exchanges"><legend>Backtest exchanges</legend></fieldset>
      <label>Output<select name="output"><option value="test">Backtest only</option><option value="run">Backtest + Create Run (disabled)</option></select></label>
      <label>Max. variants per exchange<input name="limit" type="number" min="1" max="20" value="20" required></label>
      <label>Save best configs<input name="save" type="number" min="1" max="3" value="3" required></label>
      ${version === 'v7' && !run ? `<label>Minimum coin age<select name="coinAge" required>
        <option value="">Choose how to compare…</option>
        <option value="keep">Keep days per exchange</option>
        <option value="zero">Use 0 days for V7 coverage</option>
      </select></label>` : ''}
      <label>Focus period<select name="focus"><option>7</option><option>14</option><option>28</option><option selected>60</option><option>90</option></select> days</label>
      <label>Additional instructions<textarea name="instructions" maxlength="800" rows="3"></textarea></label>
      <div class="description"></div>
      <div class="actions"><button type="button">Cancel</button><button type="submit" disabled>Review in AI chat</button></div>
    </form>`;
    const form = dialog.querySelector('form'), fields = form.elements;
    dialog.querySelector('.source').textContent = version.toUpperCase() + ' · ' + label;
    const model = dialog.querySelector('.model');
    const review = form.querySelector('button[type=submit]');
    if (version === 'v8') fields.target.options[0].remove();
    const markets = new Set();
    const picker = dialog.querySelector('.exchanges');
    for (const name of ['', 'binance', 'bybit', 'bitget', 'hyperliquid', 'kucoin', 'okx']) {
      const button = document.createElement('button');
      button.type = 'button';
      button.dataset.exchange = name;
      button.textContent = name || (run ? 'Run account exchange' : 'Original result');
      button.onclick = () => {
        if (!name) markets.clear();
        else if (markets.has(name)) markets.delete(name);
        else markets.add(name);
        update();
      };
      picker.appendChild(button);
    }
    if (!run) fields.output.parentElement.hidden = true;
    let selection = null, countsEdited = false;
    let wantedSave = 3;
    function clampSave() {
      // Run on committed values only. Typing "15" passes through "1".
      fields.save.max = Math.min(3, Math.max(1, Number(fields.limit.value)));
      fields.save.value = Math.min(Number(fields.save.max), Math.max(1, wantedSave));
    }
    function update() {
      const exact = fields.target.value === 'v8';
      picker.querySelectorAll('button').forEach(button => {
        const name = button.dataset.exchange;
        button.setAttribute('aria-pressed', String(name ? markets.has(name) : !markets.size));
      });
      const total = (markets.size || 1) * ((exact ? 1 : Number(fields.limit.value)) + Number(run || markets.size > 0));
      fields.limit.disabled = fields.save.disabled = exact;
      dialog.querySelector('.description').textContent =
        'Up to ' + total + ' local backtests. ' +
        (markets.size > 1 ? 'Original and variants use each exchange’s full local coin history. All exchanges count equally. ' :
          run || markets.size ? 'The original and the migration are backtested on the same exchange over the full local coin history. ' : 'Compare against the selected result. ') +
        (exact ? 'Official PB7 conversion with one PB8 validation backtest per exchange. ' :
          'PB7 sources use the official PB8 conversion first. ' +
          (!selection ? '' : selection.provider === 'claude-code' ? 'Claude can refine PB9 candidates between rounds. ' :
            'More than one variant needs Claude Agent, except for trailing grid sources. ')) +
        (fields.output.value === 'run' ? 'Create a disabled copy for the same account, without overwriting existing targets. ' : '') +
        'Local queues only. The original stays unchanged.';
    }
    fields.target.onchange = () => {
      countsEdited = false;
      fields.limit.value = fields.target.value === 'v9' && selection?.provider === 'claude-code' ? 20 : 1;
      wantedSave = 3;
      clampSave();
      update();
    };
    fields.output.onchange = update;
    fields.limit.oninput = () => { countsEdited = true; update(); };
    fields.limit.onblur = clampSave;
    fields.save.oninput = () => { countsEdited = true; wantedSave = Number(fields.save.value); };
    fields.target.onchange();
    form.querySelector('.actions button').onclick = () => dialog.close();
    form.onsubmit = event => {
      event.preventDefault();
      if (!selection || review.disabled) return;
      clampSave();
      dialog.close('review');
    };
    async function loadSelection() {
      if (!dialog.open) return;
      try {
        const current = await ai.ensureSelection();
        if (!dialog.open) return;
        if (!current?.provider || !current.model) throw new Error('Select a connected model in PBGui AI.');
        selection = current;
        model.textContent = selection.provider + ' · ' + selection.model + ' (selected in PBGui AI)';
        if (countsEdited || [fields.limit, fields.save].includes(document.activeElement)) update();
        else fields.target.onchange();
        review.disabled = false;
      } catch (error) {
        if (!dialog.open) return;
        console.warn('AI Migration model check failed', error);
        model.textContent = error.message || 'Could not load the selected model. Check PBGui AI and reopen this dialog.';
        model.classList.add('error');
      }
    }
    document.body.append(dialog);
    return new Promise(resolve => {
      let frame;
      dialog.onclose = () => {
        cancelAnimationFrame(frame);
        dialog.remove();
        resolve(dialog.returnValue === 'review' && selection ? {selection, options: {
          version, run, ...(markets.size ? {exchanges: Array.from(markets)} : {}), target: fields.target.value, create_run: run && fields.output.value === 'run',
          max_backtests: +fields.limit.value, save_top: +fields.save.value,
          ...(fields.coinAge ? {coin_age: fields.coinAge.value} : {}),
          focus_days: +fields.focus.value, instructions: fields.instructions.value.trim()
        }} : null);
      };
      dialog.showModal();
      // Let the form paint before the AI drawer builds its UI and loads models.
      frame = requestAnimationFrame(() => { frame = requestAnimationFrame(loadSelection); });
    });
  }

  async function open(version, run, source, label) {
    if (busy || !['v7', 'v8'].includes(version)) return;
    busy = true;
    try {
      const ai = window.PBGuiAI;
      const study = await settings(version, run, label, ai);
      if (!study) return;
      const {selection, options} = study;
      const current = await ai.getSelection();
      if (current.provider !== selection.provider || current.model !== selection.model || ai.isBusy())
        throw new Error('AI selection changed or the assistant is busy. Reopen the study dialog.');
      const response = await fetch(endpoint, {method:'POST', credentials:'same-origin',
        headers:{'Content-Type':'application/json'}, body:JSON.stringify({...options, source})});
      if (!response.ok) throw new Error('Study request failed (' + response.status + ').');
      const receipt = await response.json();
      if (!/^[a-f0-9]{32}$/.test(receipt.request_id)) throw new Error('Invalid migration receipt.');
      await ai.sendLoopPrompt('Use propose_ai_migration once with request_id ' + receipt.request_id +
        ' for this ' + version + ' to ' + options.target + ' migration. Use only this proposal. ' +
        'Wait for review and automatic completion. Compare the same overall winner against each original separately by exchange. Report equity, returns, drawdown, HSL and the last ' +
        options.focus_days + ' days. List saved names and Run status. Never activate or edit an existing bot. ' +
        'Reply in English throughout this migration, including errors and the final report, unless the user requests another language. ' +
        options.instructions);
    } catch (error) {
      await window.PBGuiDialogs.alert({title:'AI Migration', message:error.message, level:'error'});
    } finally { busy = false; }
  }
  window.PBGuiMigration = {open};
})();
