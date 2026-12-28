'use strict';

const terminal = document.querySelector('.terminal');
const copyButton = terminal.querySelector('#copy');
const statusText = copyButton.querySelector('span');
let resetTimer;
let generation = 0;

function resetCopy() {
  generation++;
  clearTimeout(resetTimer);
  statusText.textContent = 'Copy';
}

terminal.addEventListener('change', resetCopy);
if (CSS.supports('selector(:has(*))')) {
  copyButton.hidden = false;
  copyButton.addEventListener('click', async () => {
    resetCopy();
    const request = generation;
    const code = terminal.querySelector('.cmd.' + terminal.querySelector(':checked').value + ' code');
    try {
      await navigator.clipboard.writeText(code.textContent);
      if (generation !== request) return;
      statusText.textContent = 'Copied';
    } catch {
      if (generation !== request) return;
      const range = document.createRange();
      range.selectNodeContents(code);
      const selection = window.getSelection();
      selection.removeAllRanges();
      selection.addRange(range);
      statusText.textContent = 'Copy selection';
    }
    resetTimer = setTimeout(resetCopy, 3200);
  });
}
