# PBv7 Backtest

## AI Migration

For a V7 result, choose **Minimum coin age** before requesting review. **Keep days per exchange** applies the configured number of days separately on each exchange. V7 measured coin age globally. **Use 0 days for V7 coverage** disables the age filter on the migrated config. The original stays unchanged.

**Backtest exchanges** lets you select multiple exchanges. With no explicit selection, Run uses the account exchange and Results uses the selected result. Each selected exchange gets a fresh original and every variant over its own full local history. Two exchanges and ten variants mean up to 22 backtests under one approval. A variant only ranks after all comparisons finish. The lowest average matching score wins, with equal weight per exchange. Chat shows that same winner against each original. Saved configs use the first selected exchange for backtest settings. The live account stays unchanged.

Select a single result in **Results** and choose **AI Migration**. PB7 can target PB8 or PB9. PB8 can target PB9. PB7 uses the official PB8 converter first. Resolve any manual review items such as HSL before continuing. Choose a standalone source with one exchange and no coin overrides.

Select the model in PBGui AI first. You can edit the migration settings while PBGui checks the model in the background. Once the check succeeds, click **Review in AI chat** to open a new chat. One approval covers one PB8 validation test or up to 20 PB9 variants per exchange and up to three new configs. Claude Agent can refine PB9 variants between rounds. Other providers default to one variant. Trailing grid sources also support automatic interpolation without Claude. A variant with unusable equity or too few matching days on any exchange cannot win. Other valid variants remain eligible. A study expires after seven days without progress. Fresh backtests use the configured fee overrides or exchange defaults. Only comparisons with a stored PB7 result infer fees from its fills. Unattended testing requires autostart in each participating local queue. The chat shows equity indexed to 100 and the closest match. Search for `_AI_` in the target version’s Results.

Resizable tables initially fit their headers and contents. Scroll horizontally to reach further columns. Drag the right edge of a column header to set a custom width. PBGui remembers the width for that table in this browser. Double-click the edge or press Enter on the separator to fit the header and visible contents. With the separator focused, use Left or Right for 10 pixels, Shift with an arrow for one pixel, or Home to reset.

Open **Results → Filters** for numeric AND conditions (**Add metric filter**), result-time presets/custom dates and name/path-based result scopes. Click a filter chip to remove it or **+N more** to see all rules. Conditions use the raw table values, including Gain factors and drawdown fractions. Empty thresholds are ignored; missing metrics are excluded by active numeric conditions. Filters survive tab reloads; **Reset filters** clears them without changing the selected PB version. Selection, comparison and archive export use visible rows. See [Result filters](54_pbv9_backtest.md#result-filters) for the shared controls and date semantics.

Under **Results → Filters → Coins**, type a coin and select a suggestion or press Enter on an exact match. **HYPE** finds every result containing that coin, even when the name is a hash. Matching ignores case and excludes **HYPE2**. Pick multiple coins to match any of them. Other filters still apply. Remove a coin with its × or use **Reset filters**. The selection stays in this browser tab after a reload.

Under **Results → Filters → Show**, choose **Selected only** to see the rows you marked. Deselecting a row removes it from this view. **Liquidated only** uses the recorded liquidation flag regardless of drawdown or equity. **All results** removes this restriction. The other filters and your selection stay in place.

**View Results** in **Queue** or **Configs** clears the previous search and filters before showing the requested configuration. Existing row selections are preserved. Opening **Results** from the sidebar keeps the filters.

If the configured PB7 runtime or its Rust extension is missing, settings requests return an HTTP 503 configuration error with the missing dependency in the details. Repair the configured PB7 installation before retrying.

The **PBv7 Backtest** page lets you create, run and evaluate Passivbot v7 backtests.
It is a standalone FastAPI page — no page reload is needed. Real-time queue updates arrive via WebSocket.
Draft handoffs from the FastAPI **Run** and **Optimize** pages now open here directly as FastAPI drafts as well, so switching between those PBv7 pages no longer needs a legacy relay path.
PBv8 Backtest renders this same page template and visual editor; a small version adapter changes only generation-specific config paths and API endpoints.

The page is organised into five panels selected from the left sidebar:

| Panel | Purpose |
|-------|---------|
| **Configs** | Create and edit backtest configurations |
| **Queue** | Monitor and control the backtest runner |
| **Results** | Browse and analyse completed backtest results |
| **Archive** | Access community and personal config archives |
| **Legacy** | Browse old result folders found under `pb7/backtests` outside the PBGui-managed `pbgui` path |

The **top navigation bar** contains:

| Button | Action |
|--------|--------|
| 🔔 | Open the notification log (floating panel showing `PBV7UI.log`) |
| 📖 Guide | Open this help page |
| ℹ️ About | Show PBGui version info |

---

## Configs panel

### List view

The table shows all saved backtest configurations with columns:
**Name**, **Exchange**, **Start Date**, **End Date**, **Created**, **Modified**, **Actions**.

**Selection:** Click a row to toggle selection. Hold and drag to select a range.
Use the **Select All** / **Deselect** buttons above the table.

**Sidebar actions:**

| Button | Action |
|--------|--------|
| **+ New Config** | Create a new backtest configuration |
| **🗑 Delete Selected** | Delete the selected configs (confirmation dialog with option to also delete results) |

Double-click a row to open it in the editor.

### Edit view

Editing opens inline in the main area. Fields:

An unsaved editor draft remains active when you inspect Queue, Results, Archive, or Legacy. Returning to **Configs** restores that same editor without rebuilding or discarding its fields.

| Field | Description |
|-------|-------------|
| **Name** | Config name (used for results and queue display) |
| **Exchange(s)** | One or more exchanges to run the backtest on |
| **start_date / end_date** | Date range for the backtest |
| **starting_balance** | Initial balance in USD |
| **hsl_signal_mode** | PB7-derived selector for account-level HSL behaviour: `pside` keeps long/short drawdown signals separate, `unified` shares one combined signal |
| **logging_level** | Run-style selector for `warning`, `info`, `debug`, and `trace` verbosity |
| **approved_coins / ignored_coins** | Explicit coin lists; populated automatically by **Apply Filters** |
| **Coin sources** | Where coin lists come from (PBGui coin database, manual, etc.) |
| **Market settings sources** | Source for market-specific settings |
| **Bot parameters** | Strategy parameters (long/short side, TWE, etc.) |

**Apply Filters** checks `minimum_coin_age_days` as of the base end date (UTC), capped at today. Zero disables this check. A market needs a known listing date or enough verified candle history. Younger and unverified markets go to Ignored. A coin qualifies if it passes all filters on at least one selected exchange.

**Editor action buttons:**

| Button | Action |
|--------|--------|
| **💾 Save** | Save the configuration to disk |
| **← Back** | Return to the config list without saving |
| **Add to Queue** | Save and enqueue → switches to Queue panel |
| **Apply Filters** | Populate approved/ignored coin lists from the current filter settings |
| **📊 Results** | Leave the editor and open the complete, unfiltered Results list; config-specific result icons elsewhere still filter to that config |
| **⏩ Convert to V8** | Convert the currently saved V7 config with PB8's official migrator and open it in PBv8 Backtest; disabled until the config has been saved |
| **💰 Balance Calculator** | Open the shared Balance Calculator under Information with the current editor config loaded as a draft |
| **⚡ Calc Balance** | Run the same balance calculation inline in a modal without leaving the Backtest page |
| **🧭 OHLCV Readiness** | Open a draggable, resizable floating window and run a PB7-backed read-only preflight for the current config, showing whether each approved coin is locally ready, can import from legacy OHLCV data, would fetch on start, or is blocked by persistent gaps; the list evaluates the union of `approved_coins_long` and `approved_coins_short`, and each entry now shows whether it comes from `long`, `short`, or both. If PB7 would fetch missing ranges, the window also offers **Preload OHLCV Data** to warm the cache in the background before starting the backtest, automatically jumps to the preload job log section when that preload starts, shows real log-derived progress rows from the active archive/ccxt download lines plus duration, PID, log counters, and last-update details, follows CCXT progress via the moving request cursor instead of bouncing to 100% when an exchange returns newer candles than requested, uses the same warmup-adjusted effective start as the readiness check so the post-preload refresh no longer leaves the warmup days behind, classifies markets that only launched after the requested window as too young instead of pretending those older candles can be fetched, prunes such coins from preload jobs, includes a **Stop Preload** action while the downloader is active, provides a top-right fit-to-browser-window control for the floating panel, keeps that log tail running without jumping back to the top, and keeps the finished preload result visible until a fresh readiness check replaces it |
| **📥 Import** | Open the Run-style paste-JSON dialog and load the imported config into the editor for review; pasted configs are normalized through the same PB7 load pipeline as regular saved configs, so supplemented parameters and `neutralized` / `review` markers are preserved |

The **Raw JSON** expander, the **Bot Configuration** `long` / `short` JSON editors, JSON-based **Additional Parameters**, and the **Import** dialog now use shared JSON validation. Invalid JSON is highlighted directly in the editor, the faulty line can be revealed with a button, the error hint appears in one shared fixed viewport location, and saving/importing is blocked until the JSON is valid again.

The **Coin Overrides → Config File** `long` / `short` JSON editors use the same JSON validation pattern and the same shared fixed viewport error hint location as the main editor fields. Invalid JSON is highlighted directly in the editor, and closing the coin override editor is blocked until those JSON snippets are valid again.

### Coins & Filters

For Hyperliquid, active HIP-3 markets from every mapped DEX are available. The picker and selected-coin status checks preserve full tickers such as `NEWDEX-FOODAI`; colon and pair aliases are resolved only for known or mapping-confirmed DEX identities. An unconfirmed alias remains invalid instead of silently selecting a shorter ticker.

These fields control which coins are included via PBGui's coin database.
After adjusting them click **Apply Filters** to update the approved/ignored lists.

| Field | Description |
|-------|-------------|
| **market_cap (min M$)** | Minimum market cap in millions USD. Set to `0` to disable. |
| **vol/mcap** | Max 24h volume-to-market-cap ratio. Very high ratios often indicate low-quality coins. |
| **tags** | CoinMarketCap category tags. Only coins with at least one matching tag are included. Empty = all. |
| **only_cpt** | Include only copy-trading eligible coins. Requires fresh copy-trading data (Coin Data page). |
| **notices_ignore** | Exclude coins with active CoinMarketCap notices (e.g. investigation, insolvency). |

---

## Queue panel

Shows all pending, running and finished backtest jobs with live status updates.

When a Results rebacktest or queue draft splits into multiple exchange jobs, names receive an exchange suffix such as `_binance` or `_bybit` to keep their output directories separate. Single-exchange jobs keep their original names.

Backtest parameter dialogs treat imported starting balances as finite numbers, never as HTML. Invalid or non-finite stored values fall back to the dialog default; review the displayed balance before queueing.

### Table columns

| Column | Description |
|--------|-------------|
| **Status** | `queued` / `running` / `backtesting` / `complete` / `error` |
| **Name** | Config name |
| **Exchange** | Exchange(s) used |
| **Created** | Timestamp when the job was enqueued |
| **Actions** | Context-sensitive action buttons |

**Selection:** Click a row to toggle, drag to multi-select.
Use the **Select All** / **Deselect** toolbar above the table.

### Per-row action buttons

| Button | Condition | Action |
|--------|-----------|--------|
| ▶ (yellow) | `error` | Restart — immediately relaunch the failed backtest |
| ▶ (default) | `queued` | Start — launch this job immediately |
| ⬛ (red) | `running` / `backtesting` | Stop — kill the running process |
| 📊 (green) | `complete` | View Results — switch to Results panel filtered to this config |
| 📜 | always | Log — open a floating log panel for this job's log file |
| 🗑 | always | Remove — delete this queue entry (stops if running) |

When exactly one queue row is selected, or one running Backtest is available outside the Queue panel, PBGui AI can invoke the page-advertised `show_log` action. It calls the same existing `showLog` function as the row's Log button. Cross-page actions navigate to Backtest and wait for its queue data before execution.

### Sidebar actions

| Button | Action |
|--------|--------|
| **📈 Compare** | Load the matching results for the selected completed queue jobs, switch to Results, and open the comparison chart directly |
| **✓ Clear Finished** | Remove all `complete` and `error` jobs |
| **⬛ Stop All** | Kill all running backtest processes |
| **🗑 Delete Selected** | Remove selected queue entries |
| **⚙ Settings** | Open the Settings modal |

When you select multiple completed queue rows and click **📈 Compare**, PBGui resolves the matching result batch for each selected queue item, opens the **Results** panel, preselects those result rows, and renders the comparison chart immediately. Queue items that are not complete yet or have no matching stored result are skipped. An approved PBGui AI Pareto batch additionally tracks its exact queue rows automatically and opens this same comparison as soon as its configured timeframe, Holdout, and full-range jobs finish.

The green result action applies its config filter before opening **Results** and requests only that config from the backend. The global list loads newest-first in small batches and renders each batch immediately, so already loaded results remain usable while older entries continue loading.

### Settings modal

PB7 and PB8 use one shared queue settings configuration. Saving it on either Backtest page updates both workers. The CPU value is one global automatic PB7/PB8 process limit, not a separate allowance per version. The dialog renders immediately from its current state and refreshes authoritative host values in the background without overwriting edits.

The queue settings dialog also includes `Use PBGui Market Data`. When that setting is enabled, PBGui rewrites `backtest.ohlcv_source_dir` to the current PBGui market-data root immediately before each queued or manual backtest launch, regardless of the path stored in the config editor.

| Setting | Description |
|---------|-------------|
| **CPU** | Global number of automatic PB7/PB8 backtest processes (max = CPU core count) |
| **Autostart** | When enabled both version workers automatically pick up `queued` jobs within the shared CPU limit |
| **Use PBGui Market Data** | Overrides `backtest.ohlcv_source_dir` right before launch so queued jobs always use the PBGui-managed OHLCV dataset |
| **HLCVS Cache Cleanup — Enabled** | Periodically clean the version-specific PB7 and PB8 cache roots |
| **Retention (days)** | Delete directories older than this many days (default: 7) |
| **Check interval (h)** | How often the cleanup runs in hours (default: 24) |
| **🧹 Clean Now** | Run cleanup immediately for the currently open PB7 or PB8 page runtime |

---

## Results panel

Without an open chart, the results list uses the available height. Scroll horizontally at the bottom of the visible list to reach **Actions** from any row.

Browse all completed backtest results.

### Filters & sort

- **Version** dropdown — choose PBv7, PBv8, PBv9 or **All**. This page defaults to PBv7.
- **Config** dropdown — filter by config name (exact match)
- **Search** text field — free-text filter on any column
- **Columns** — choose visible result columns. **Start Date** and **End Date** show the timeframe saved with each result and are visible by default. **Defaults** restores the standard table, while **All** also enables available optional values such as Final Equity and Equity/Balance Difference. Local Results and Archive keep independent browser-local selections.
- Click any column header to sort; click again to reverse

Optimize validation rows run from the earliest start date to the latest, with the full timeframe last. The Start Date and End Date columns show dates without time-of-day details.

Collapsed Optimize validation groups use the same one-line columns as an individual backtest. The row shows the full-timerange result’s strategy, coins, exchanges, time, dates, all available metrics, balances, exposure limits, and position counts; the name also shows how many validation results belong to the group. If the full result is unavailable, the row marks this in its name and leaves its metrics empty. Expand the group for individual training and holdout values.

Completed queue jobs now invalidate the cached Results list immediately. If you are already on the Results panel when a backtest finishes, PBGui refreshes the table automatically so the new result appears without having to leave and reopen the panel.

Switching from the Config editor to Results, Queue, Archive, Legacy, or Refine always restores the normal panel action sidebar immediately; a stale editor sidebar cannot remain attached to another panel.

### Toolbar actions

| Button | Action |
|--------|--------|
| **🔄 Backtest** | Re-run selected results as new backtests (opens date/balance/exchange modal) |
| **▶ Add to Run** | Create a live run from the selected config |
| **📈 Compare** | Add selected results to the comparison view |
| **🗄 Add to Archive** | Export selected results to **My Archive**; PBGui copies the batch and updates only its manifest entries instead of rescanning the complete archive |
| **⬆ Git Push** | Appears after **My Archive** has local unpushed changes, so newly archived results can be pushed without opening the Archive panel |
| **🔍 Strategy Explorer** | Open exactly one selected result in its owning PB7 or PB8 Strategy Explorer; PB8 uses an authenticated opaque draft and retains local stored-fill provenance for Compare |
| **🧬 Optimize from Result** | Open the Optimize editor directly with the selected result as draft and `Starting Seeds = self` |
| **🗑 Delete Selected** | Delete selected results from disk |

Exchange lists in Backtest/Rebacktest dialogs use modifier-free toggle selection: clicking an unselected exchange adds it without clearing existing choices, while clicking a selected exchange removes only that exchange.

### Per-row actions

| Icon | Action |
|------|--------|
| 📊 | Open the result charts (equity curve, TWE, etc.) |
| **V8** | Convert this result's exact `config.json` with PB8's official migrator and open it in PBv8 Backtest |
| 🗑 | Delete this single result |

The Configs table also offers **V8** for the saved V7 backtest config. Both conversions leave the V7 source unchanged and pass the complete config to PB8. When converting a result, PBGui derives the effective maker and taker rates from its linear-market `fills.csv` data before migration, preventing a normalized result default from replacing the exchange fees actually used by V7. Before migration, PBGui omits retired live-only execution fields, canonicalizes `backtest.aggregate` to `backtest.reducer`, and removes a duplicate singular exchange when it already matches `backtest.exchanges`. After PB8's official migration, PBGui removes strategy-incompatible optimizer overrides, canonicalizes fixed runtime override paths, freezes already disabled bot sides, and restores V7's implicit positive-threshold WEL/TWEL enforcer behavior. Current PB8 caps excess allowance at the side exposure limit and no longer supports raw/unclamped exposure. Converted drafts display PB8's behavior-change warnings; review them and re-backtest the changed sizing. PBGui does not offer a Raw/Bounded mode choice. A positive `minimum_coin_age_days` still requires an explicit choice and is marked because PB7 uses global coin age while PB8 uses exchange-specific market age; the user must choose `0` for PB7 data coverage or retain the original value for PB8's age gate. Deterministic changes are recorded as `ok_with_adjustments`; conflicts remain manual-review blockers. Every successful conversion opens an unsaved PB8 Backtest editor draft and never creates or replaces a V8 config by itself. The migration report remains attached to the draft and is written beside the config only after the user explicitly clicks **Save** or **Save & Queue**. Backtest review excludes Live and Optimize findings but retains strategy Bot findings because they affect the simulated result. If genuine context-relevant fields remain, the draft marks available structured fields red; invalid output remains blocked.

### Result charts

Clicking a row opens a full-featured chart panel with:
- **Equity curve** (log scale toggle)
- **Price (PBGui MarketData)** selector for overlaying one result exchange/coin close-price series as a muted dotted trace on a contrasting second Y-axis; coverage is evaluated against the visible equity-chart range, and partial or unavailable data is shown beside the selector while the equity chart remains visible
- **PnL** over time, grouped by symbol and shown net of recorded trading fees on authoritative fill timestamps
- **TWE** (total wallet exposure) chart  
- **Hedged PnL** if available  
- Full **analysis metrics** table  
- **Config JSON** viewer  

Use **📌 Pin** to keep the chart visible while browsing other results.
Use **📈 Compare** to overlay multiple results on one chart. Set **Version** to **All** to select PBv7, PBv8 and PBv9 results together. PBGui loads each equity file from its matching backend and labels the chart series with its version.

### Re-backtest modal

Available from the **🔄 Backtest** toolbar button. Options:

| Option | Description |
|--------|-------------|
| **start_date / end_date** | Override the date range for the re-run |
| **starting_balance** | Override the starting balance |
| **Exchange(s)** | Override which exchange(s) to use |
| **📂 Use PBGui Market Data** | When checked, sets `ohlcv_source_dir` to the PBGui-managed data path |

For archived results, these controls initially use the values stored in the archived `config.json`, including the end date and market-data choice. Clearing **Use PBGui Market Data** is an explicit override and is not replaced by the global Backtest setting when the queued job starts.

The date fields use the same visible calendar button and PBGui date picker as the Backtest editor instead of the browser's native date icon.

---

## Archive panel

Community and personal config archives stored as Git repositories. PBGui treats the archive selected as **My Archive** as writable. Other archives are read-only for content: you can browse, import, compare, re-backtest, and pull remote updates, but PBGui does not add, rename, delete, commit, or push their items. Pull is blocked before contacting the remote whenever a clone has local changes; push or otherwise resolve changes in **My Archive** first, while a dirty foreign clone remains untouched.

The README preview supports Markdown links, images, tables and code. It displays HTML from the archive as text. Names and coin labels retain their quotation marks.

### Archive list view

| Button | Action |
|--------|--------|
| **⬇ Pull All** | Pull the latest commits from all configured archives |
| **⬆ Git Push** | Commit and push changes from **My Archive** to its remote |
| **+ Add Archive** | Clone a new archive by name and Git URL |
| **⚙ Setup** | Select **My Archive**, Git identity, token, auto-pull interval, and README text |
| **📋 Log** | Open the archive sync log in a floating panel |

Click an archive row to open it and browse its results. Counts come from `pbgui/archive_manifest.json` when available and fall back to a read-only filesystem scan when the manifest is missing or invalid.

PBGui derives archive destinations from the PB7 `config_version`; there is no manually editable archive path. Backtest results are stored below `pbgui/configs/{config_version}/backtests/`, and Optimize configs below `pbgui/configs/{config_version}/optimize/`. Missing or invalid versions use an `unknown` directory plus a content fingerprint to avoid collisions.

When **My Archive** is clean, PBGui migrates a bounded batch of legacy results when its panel is opened and checks for a full migration before adding or pushing content. A dirty worktree or failed Git status blocks migration without discarding existing changes. The status line reports whether legacy entries remain or migrated changes still need to be pushed.

### Archive content view

Use the eye icon to open charts for an archived backtest. The archive keeps its own charts separate from **Results** and restores them by result when you sort the table or reload the page.

Interactive result and comparison charts automatically fill the available width when shown again or when the sidebar or browser size changes. Zoom, logarithmic scale and the chosen chart height are preserved during width adjustments.

The view has **Backtests**, **Optimize Settings**, and, for **My Archive**, **Schedules** tabs.

The **Backtests** tab has its own **Columns** picker. Its selection is stored separately from the local Results panel, so compact archive comparisons do not change the normal Results table.

| Button | Action |
|--------|--------|
| **🏠 Archives** | Return to the archive list |
| **🔄 Backtest** | Re-run selected configs as new backtests → switches to Queue |
| **▶ Add to Run** | Create a live run |
| **📈 Compare** | Add to comparison view |
| **🧮 Balance** | Open the selected result in the Balance Calculator |
| **⚡ Calc Balance** | Calculate balance inline from exactly one selected archive result |
| **🧬 Optimize from Result** | Open exactly one selected result as an unsaved Optimize draft in its PB7, PB8 or PB9 generation, with Starting Seeds set to self |
| **Refine Optimize Preset** | Preview and create a local Optimize preset using the selected result's PB7/PB8/PB9 generation; Back to Archive restores the source selection and filters |
| **🧬 Score Preview** | Preview archive scoring without writing the archive |
| **🗑 Delete Selected** | Remove selected results from **My Archive** only |

Additional **My Archive** actions include renaming a config group, **Retest & Replace**, rebuilding scores, compacting Git history, removing duplicates, and **Remove Liquidated**. Liquidated cleanup always shows a dry-run result and requires explicit confirmation before verified deletion. Scheduled retests can replace archived results only after a successful non-liquidated rerun.

The **Optimize Settings** tab can view or import archived Optimize configs from any archive. If the local name already exists, choose **Overwrite**, **Import as Copy**, or **Cancel**. Adding or deleting archived Optimize configs is restricted to **My Archive**. Re-exporting identical content reuses the existing fingerprint path and metadata instead of creating another numbered copy.

---

## Legacy panel

The **Legacy** panel is meant for old or misplaced result folders that exist under `pb7/backtests/*` but not under the normal PBGui-managed `pb7/backtests/pbgui/*` tree.

Use this panel when a backtest finished on disk but does not appear in the normal **Results** panel because it was written to a legacy location such as `pb7/backtests/combined/...`.

### Toolbar actions

| Button | Action |
|--------|--------|
| **↻ Refresh** | Re-scan legacy result folders |
| **🔄 Backtest** | Re-run selected legacy configs as new queued backtests |
| **▶ Add to Run** | Create a live run from the selected legacy config |
| **📈 Compare** | Overlay selected legacy results in a shared comparison chart |
| **🗑 Delete Selected** | Delete selected legacy result folders from disk |

### Notes

- The table supports the same row selection and drag-selection behavior as **Results** and **Archive**.
- Result names may be inferred from the directory path when the original config name is no longer available inside the legacy config.
- Use **🔄 Backtest** to move legacy runs back into the normal PBGui-managed workflow.

---

## Typical workflows

### Run a new backtest
1. **Configs** → **+ New Config** → fill in the config → **Add to Queue**
2. **Queue** → **⚙ Settings** → set CPU, enable **Autostart** → **Save**
3. Watch the status badge change from `queued` → `running` / `backtesting` → `complete`
4. Click 📜 on the job row to watch the live log in a floating panel
5. Click 📊 (green) when complete → jumps to Results

### Re-run / tune a result
1. **Results** → select a result → **🔄 Backtest** → adjust dates/balance → **OK**
2. **Queue** → monitor progress

### Turn a backtest result into an optimize draft
1. **Results** → select one result → **🧬 Optimize from Result**
2. PBGui opens the FastAPI Optimize editor directly, not the config list
3. The imported draft is preloaded with **Starting Seeds = self**, so the optimize run starts from that config itself

### Use a community config
1. **Archive** → **⬇ Pull All** → click into an archive → select configs → **🔄 Backtest**
2. **Queue** → monitor; or enable Autostart
3. After completion → **Results** to analyse

### Compare multiple results

The AI assistant can also open exact managed PB7 backtest resources in this Results Compare view. It may replace the selection with 2-20 exact results or add 1-20 new results to the current selection. PBGui resolves every safe selector uniquely against the completely loaded result list, deduplicates the combined selection, and uses the same existing comparison chart instead of generic UI click sequences. Large comparisons reserve additional rows above the plot for the wrapped legend, so result labels never cover the backtest curves.
1. **Results** → select results → **📈 Compare**
2. The comparison chart opens showing all selected equity curves overlaid

### Free up disk space (HLCVS cache)
1. **Queue** → **⚙ Settings**
2. Enable **HLCVS Cache Cleanup**, set **Retention** and **Check interval**
3. Click **🧹 Clean Now** for an immediate cleanup — the toast message reports freed MB
4. **Save** to persist the automatic schedule

When a Suite scenario editor is open, applying a template, resetting to Base, or applying generated training scenarios asks for confirmation before discarding unsaved edits. Cancel keeps the draft intact.

If Add to Run cannot create an editor draft, Backtest shows the server error and keeps the current page open. Navigation occurs only after a valid draft ID is returned.

In the visual scenario editor, zoom stays within the configured dates. A successful retry clears earlier errors, and cancelling scenario replacement leaves the open editor unchanged.

The Results view keeps matching rows and the selected config filter visible while reloading. If an initial result request fails or times out, the list shows the error instead of remaining on “Loading results…”. Large config-filter lists are updated together without changing the available results or sorting.

Archive Setup keeps stored tokens server-side. An empty token input retains the saved token; **Clear stored token** removes it explicitly. Native PB9 archive rows use their own result reader and queue; **Retest & Replace** and daily/weekly **Retest Schedules** also support native PB9 results. Enable native PB9 Autostart for unattended execution.

## Compare live accounts with backtests

Select one or more rows in **Results**, open **Compare** and choose up to six Dashboard accounts under **Live account**. Remove an account with **×**. Removing the last account restores balance and equity traces. Reloading the same comparison retains the selection and scaling. Changing the backtests or their order clears the live accounts. AI migrations open with balance and equity only.

Click a row to toggle its selection. Click an icon in **Actions** to bring the corresponding details into view below the comparison. Click the same icon again to close the details. The name search and **Select All** work across the filtered list, including rows outside the visible area.

The chart shows each backtest’s full daily balance history and the available live history within that range, excluding the unfinished live day. Only the table and daily differences use shared UTC closes. **Normalize to first backtest** aligns the curves at the first shared close. The table shows return, maximum drawdown across daily closes and geometric daily return. **Δ** measures the difference from the first live account in percentage points. Hover for each individual day's difference.

PBGui keeps the last balance reported by PBData per account and UTC hour. Returns compound realized income between observations. **Unexplained net** sums observed changes that booked income cannot explain. These may be deposits, withdrawals, transfers or missing records. A dash means no measurement was possible. **Estimated days** counts days with incomplete coverage. Before the first observation PBGui estimates balances backwards from the earliest available snapshot. Cash flows can distort those estimates. Turning normalization off shows raw balances including cash movements. Metrics remain adjusted. Drawdown excludes unrealized losses and intraday dips.
