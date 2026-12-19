"""Browser checks for literal archive metadata, queue names, paths and comment keys."""

from pathlib import Path

from browser_driver import expect, sync_browser
from tests.ui.test_backtest_v9_browser import backtest

FRONTEND = Path(__file__).resolve().parents[2] / "frontend"
NAME = '''O'Brien " data-extra="sample & <sample> \\ test'''


def test_archive_markdown_and_table_actions(backtest):
    """HTML attributes preserve names, and actions receive the unmodified row data."""
    page = backtest.page
    expect(page.locator("#cfg-name")).to_have_value("fixture")
    page.locator('#sidebar-editor button[onclick="closeEditor()"]').click()
    result = page.evaluate(r"""name => {
      const box = document.createElement('template');
      box.innerHTML = renderArchiveReadmeMarkdown(
        '[![' + name + '](https://example.invalid/a?x=1&y=2)](https://example.invalid/' + name + ')'
        + ' **text** ' + '\x60[code](#)\x60');
      const dom = box.content, image = dom.querySelector('img');
      const calls = [];
      const results = document.createElement('div');
      _renderResultsTableInto(results, [{path:name,display_name:name,coins:[name],backtest_version:name}],
        null, label => '<th>'+label+'</th>', {});
      const row = results.querySelector('tbody tr');
      if (row.dataset.path !== name || row.cells[0].title !== name || row.cells[1].title !== name
          || results.querySelector('[data-extra], sample')) throw Error('Archive data changed');
      editConfig = addConfigToQueue = viewConfigResults = viewArchive = deleteArchive =
        startQueueItem = showLog = removeQueueItem = value => calls.push(value);
      configs = [{name, coins: 1, results: 1}];
      renderConfigs();
      const config = document.querySelector('#configs-list tbody tr');
      config.querySelector('[title="Edit"]').click();
      config.querySelector('[title="Add to Queue"]').click();
      config.querySelector('.results-count-cell').click();
      queueItems = [{name, filename:name+'.json', status:'queued'}];
      renderQueue();
      const queue = document.querySelector('#queue-list tbody tr');
      for (const title of ['Start','Log','Remove']) queue.querySelector('[title="'+title+'"]').click();
      archives = [{name}];
      renderArchiveList();
      const archive = document.querySelector('#archive-list-container tbody tr');
      archive.dispatchEvent(new MouseEvent('dblclick'));
      archive.querySelector('[title="Delete"]').click();
      return [image.alt,image.getAttribute('src'),dom.querySelector('a').getAttribute('href'),
        dom.querySelector('code').textContent,dom.querySelector('strong').textContent,
        !!dom.querySelector('[data-extra], sample') || !!document.querySelector('[data-extra], sample'), calls];
    }""", NAME)
    assert result == [NAME, "https://example.invalid/a?x=1&y=2", "https://example.invalid/" + NAME,
                      "[code](#)", "text", False, [NAME] * 3 + [NAME + ".json"] * 3 + [NAME] * 2]
    assert not backtest.errors


def test_file_browser_and_comment_keys():
    """Real renderers preserve literal paths and keys without dynamic selectors."""
    vps = (FRONTEND / "vps_manager.html").read_text()
    keys = (FRONTEND / "api_keys_editor.html").read_text()

    def section(source, start, end):
        """Select complete production functions for the isolated browser."""
        pos = source.index(start)
        return source[pos:source.index(end, pos)]

    script = "\n".join([
        section(vps, "function handleMessage(msg)", "function handleResult(msg)"),
        section(keys, "function escapeHtml(str)", "    /**"),
        section(keys, "function escapeAttr(str)", "function showToast("),
        section(keys, "async function loadComments()", "function showAddComment()"),
        section(keys, "async function updateComment(input)", "async function deleteComment(key)"),
    ])
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page()
        page.route("**/*", lambda route: route.fulfill(content_type="text/html", body=(
            '<div id="fileBrowserCwd"></div><div id="fileBrowserList"></div>'
            '<table><tbody id="commentsBody"></tbody></table>')))
        page.goto("http://render.test/")
        page.add_script_tag(content=script)
        result = page.evaluate("""async name => {
          const calls = [];
          window.browseTo = window.browseSelectFile = window.deleteComment = value => calls.push(value);
          window.showToast = () => {};
          window.apiFetch = async (url, options) => {
            if (!options) return [{key:name,value:name}];
            calls.push(decodeURIComponent(url.split('/').pop()), JSON.parse(options.body).value);
          };
          handleMessage({type:'browse_result',data:{cwd:'/base',parent:name,
            entries:[{name,type:'dir'},{name:name+'.txt',type:'file'}]}});
          document.querySelectorAll('#fileBrowserList .side-button').forEach(row => row.click());
          await loadComments();
          document.querySelectorAll('#commentsBody button').forEach(button => button.click());
          return [!!document.querySelector('[data-extra], sample'),calls];
        }""", NAME)
        assert result == [False, [NAME, "/base/" + NAME, "/base/" + NAME + ".txt", NAME, NAME, NAME]]
        browser.close()
