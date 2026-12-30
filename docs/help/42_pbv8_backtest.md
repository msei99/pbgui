# PBv8 Backtest

## AI Migration

**Backtest exchanges** lets you select multiple exchanges. With no explicit selection, Run uses the account exchange and Results uses the selected result. Each selected exchange gets a fresh original and every variant over its own full local history. Two exchanges and ten variants mean up to 22 backtests under one approval. A variant only ranks after all comparisons finish. The lowest average matching score wins, with equal weight per exchange. Chat shows that same winner against each original. Saved configs use the first selected exchange for backtest settings. The live account stays unchanged.

Select a single result in **Results** and choose **AI Migration**. PB7 can target PB8 or PB9. PB8 can target PB9. PB7 uses the official PB8 converter first. Resolve any manual review items such as HSL before continuing. Choose a standalone source with one exchange and no coin overrides.

Select the model in PBGui AI first. You can edit the migration settings while PBGui checks the model in the background. Once the check succeeds, click **Review in AI chat** to open a new chat. One approval covers one PB8 validation test or up to 20 PB9 variants per exchange and up to three new configs. Claude Agent can refine PB9 variants between rounds. Other providers default to one variant. Trailing grid sources also support automatic interpolation without Claude. A variant with unusable equity or too few matching days on any exchange cannot win. Other valid variants remain eligible. A study expires after seven days without progress. Fresh backtests use the configured fee overrides or exchange defaults. Only comparisons with a stored PB7 result infer fees from its fills. Unattended testing requires autostart in each participating local queue. The chat shows equity indexed to 100 and the closest match. Search for `_AI_` in the target version’s Results.

Resizable tables initially fit their headers and contents. Scroll horizontally to reach further columns. Drag the right edge of a column header to set a custom width. PBGui remembers the width for that table in this browser. Double-click the edge or press Enter on the separator to fit the header and visible contents. With the separator focused, use Left or Right for 10 pixels, Shift with an arrow for one pixel, or Home to reset.

Open **Results → Filters** for numeric AND conditions (**Add metric filter**), result-time presets/custom dates and name/path-based result scopes. Click a filter chip to remove it or **+N more** to see all rules. Conditions use the raw table values, including Gain factors and drawdown fractions. Empty thresholds are ignored; missing metrics are excluded by active numeric conditions. Filters survive tab reloads; **Reset filters** clears them without changing the selected PB version. Selection, comparison and archive export use visible rows. See [Result filters](54_pbv9_backtest.md#result-filters) for the shared controls and date semantics.

Under **Results → Filters → Coins**, type a coin and select a suggestion or press Enter on an exact match. **HYPE** finds every result containing that coin, even when the name is a hash. Matching ignores case and excludes **HYPE2**. Pick multiple coins to match any of them. Other filters still apply. Remove a coin with its × or use **Reset filters**. The selection stays in this browser tab after a reload.

Under **Results → Filters → Show**, choose **Selected only** to see the rows you marked. Deselecting a row removes it from this view. **Liquidated only** uses the recorded liquidation flag regardless of drawdown or equity. **All results** removes this restriction. The other filters and your selection stay in place.

**View Results** in **Queue** or **Configs** clears the previous search and filters before showing the requested configuration. Existing row selections are preserved. Opening **Results** from the sidebar keeps the filters.

Queue status updates automatically as job files change. Running jobs and start/delete
checks always use current process evidence. If file notifications are unavailable,
PBGui uses full file checks. An automatic check at least every 30 seconds also catches
external edits that do not emit a notification; no manual update action is needed.

With **Include page context** enabled, select a result and ask PBGui AI to backtest its executed config again over specified dates and separate exchanges. One approval queues one job per exchange, preserving strategy, risk, coins and override files. For “the full available period”, the assistant reads candle inventory first. The review shows exact dates, exchanges, source and autostart state. These standalone runs do not change the original result or an AI Loop's windows.

Results appear progressively while later pages load. One browser load shares a single file-discovery pass across its pages; later pages do not rescan the complete result tree. New loads and automatic updates discover current files. If a page sequence expires, PBGui retries it once automatically while retaining the selected filter and requested Loop comparison.

AI Loop result links load their filtered results before unrelated saved panels or archives. **Results** shows **Opening…** while checking the owned native job, and comparison shows loading feedback while equity data is read. **Back to AI Loop** restores the originating round/tab, expansion, selection and scroll position; current Loop data then updates automatically. If the Loop is no longer available, PBGui explains this in the original Queue/Results context. A request deadline reports an error rather than leaving navigation busy indefinitely.

If an equity file fails to load, the other available curves remain visible with a count of the affected selected results. The selection is retained. If no selected equity file can be loaded, the comparison displays an error instead of an empty chart.

**Results** from an AI Loop opens the native **Compare** chart directly with all available scenario results of that Backtest job selected. A single result shows its equity/balance curves; missing results are reported explicitly. Browser reload restores the comparison, while closing it through Compare keeps it closed on reload. This also applies to the separate automatic Holdout/Full Time Range jobs under **User evaluation**; their Results open Compare and **Back to AI Loop** restores that tab.

**Compare all Holdouts** and **Compare all Full Time Ranges** in AI Loops open this same view for every completed evaluation of that type in the selected run, including the unchanged start. Only matching native jobs are loaded; failed/incomplete evaluations are excluded. Curve labels include the round, comparison candidate and exchange. Newly completed jobs appear automatically, while a narrowed selection survives updates and browser reload. Starting a new “Compare all” action selects all eligible results again.

**Compare selected** in the Loop User evaluation table opens comparison curves immediately for only the selected completed evaluations, including Holdout and Full Time Range together. Repeated references to one native job load once; separate backtests with equal metrics remain separate. Selection and curves survive reload in the same tab. If the tab-local selection is unavailable, return to the Loop and select the reports again.

An AI Loop Results link takes priority over the previously stored Backtest panel on arrival. Browser reload still preserves any panel you subsequently choose.

When opened from AI Loops, **Back to AI Loop** returns directly to the originating run/round and report tab. It remains available across Backtest navigation and browser reload. Log actions in AI Loops open only the specific native file over the Loop view.

If the configured PB8 runtime is unavailable, Backtest settings and Strategy Explorer return HTTP 503 with the runtime diagnostics. Strategy Explorer still uses HTTP 422 for invalid requests. Repair the configured PB8 interpreter, CLI or Rust extension as indicated by the error.

Date fields use the same input component as Optimize. Typing inside a complete date overwrites digits and skips separators; selected text and pasted dates can still be replaced normally. The calendar button remains available, including in re-backtest dialogs.

On supported PB8 versions, **Additional Parameters → offline** uses cached simulation candles and metadata only. Missing inputs cause an error; prepared datasets require verified offline provenance. OHLCV Readiness also respects offline mode and disables remote preload. Other PBGui services are unaffected.

The visual Scenario Editor uses the authenticated Backtest scenario endpoints for local candle sources, charts and window previews. Changing base dates or exchanges preserves the drawn windows; Check & Apply validates them against the current base settings.

The Reference Exchange can be chosen independently of the backtest exchanges for its local price chart. Hyperliquid USDC and Bybit USDT perpetual candles are recognized by base coin; the reference choice does not change simulation exchanges or downloaded data.

The POS column shows Long / Short position limits. A disabled side (zero position limit or zero total wallet exposure) is displayed as `-`, for example `4 / -`.

PBv8 Backtest manages Passivbot V8 configurations and jobs independently from PBv7. PBGui validates every configuration through the currently installed PB8 loader before saving or starting it.

The page renders the exact same page template and visual configuration editor as PBv7 Backtest. There is no separate PB8 editor implementation. PB8-specific behavior is limited to a path/API adapter, config validation, the process runner, and result data.

PBGui keeps a short, bounded cache of PB8 templates and already validated config files. The first PB8 operation after an API restart may still initialize the isolated PB8 Python runtime; subsequent editor, queue, and start steps reuse canonical results while file-signature checks invalidate changed configs.

## Scenario coin lists

Scenario (suite) backtests require identical Long/Short approved and ignored coin lists. When exactly one side is disabled through zero positions or zero total wallet exposure, PBGui copies the active side's lists to the disabled side during save/queue preparation and again at launch for older queue entries. This does not enable that side. With two active sides, align the lists yourself; PBGui rejects conflicting lists instead of changing the trading universe. Runner exceptions appear in the job log and are also retained in the queue state file.

## Parameter tooltips

Hover a parameter label to read the original explanation from the installed Passivbot documentation. The tooltip names its local source file; long descriptions can be scrolled by moving the pointer into the tooltip. The same parameter uses the same explanation in Run, Backtest, and Optimize, including nested bounds and optimizer overrides. Documentation is loaded locally without an internet request or a working Rust extension. PBGui-specific controls retain their own input hints; generic runtime placeholders are suppressed when upstream has no matching description.


## PB8 schema 8.4 EMA settings

PB8's native loader migrates older configs when opening them. Trailing Martingale price EMA spans now appear under `strategy.trailing_martingale.entry.ema_span_0` and `ema_span_1` for each bot side. Independent auto-unstuck spans appear under `unstuck.ema_span_0` and `ema_span_1`. These runtime-provided fields are editable in the Long/Short JSON fields; coin and scenario overrides use the canonical PB8 paths. Review migration warnings before saving, particularly where PB8 cannot preserve an older configuration exactly.


## Configs

- **New Config** loads the defaults from the installed PB8 version.
- The Configs table shows the active PB8 strategy and supports sorting by Strategy.
- Double-click a row or use **Edit** to open the full visual editor used by PBv7, including dates, exchanges, fees, market data, coin filters, approved/ignored coins, suites, coin overrides, PB8 result metrics and market-setting overrides, Long/Short JSON, and Raw JSON.
- An unsaved editor draft stays active while visiting another Backtest panel; returning to **Configs** restores the same editor and field values.
- **Queue** or **Save & Queue** captures an immutable snapshot of the saved config.
- Coin-override JSON files and `backtest.json` are validated and published as one config bundle. A failed save leaves the previous config and override files unchanged; removing an override reference removes its obsolete file from the bundle.
- PBGui controls `backtest.base_dir` and writes results below `<pb8dir>/backtests/pbgui/<config>`.
- Saved PBv7 backtest configs, individual PBv7 results, and PBv7 Run rows offer **V8** conversion. Conversion uses PB8's official `migrate-config-v7` implementation and leaves the V7 source unchanged. Backtest config/result conversions always open an unsaved PB8 editor draft; conversion itself never creates or replaces a stored V8 config. The attached migration report is written as `migration_report.json` only when the user explicitly saves the draft. For result conversions, PBGui first restores effective linear-market maker and taker rates evidenced by `fills.csv`, and records every correction in `pbgui_result_fee_adjustments`. PBGui-only metadata and stale temporary `live.base_config_path` values are removed before invoking PB8. After the official migration, PBGui removes strategy-incompatible optimizer overrides, canonicalizes fixed runtime override paths, freezes bot sides that already have zero positions and exposure, and enables V8 WEL/TWEL enforcers when positive V7 thresholds made them implicitly active. Current PB8 caps excess allowance at the side exposure limit and no longer supports raw/unclamped exposure. Native behavior-change warnings appear in the converted draft; review them and re-backtest the changed sizing before trading. PBGui does not offer a Raw/Bounded mode choice. Positive minimum coin age likewise requires a marked choice between `0` for PB7 data coverage and the original value for PB8's exchange-specific age gate. Safe changes use report status `ok_with_adjustments`; ambiguous paths or conflicting values remain marked for manual review in the unsaved draft.

Migration stops if unsupported or manual-review fields remain. Resolve the reported fields rather than assuming V7 and V8 behavior is identical.

## Editor

**Start-date shortcuts:** PB8 Backtest uses the same **1st** and **All** controls as Optimize. **1st** selects the earliest selected market with OHLCV coverage; **All** selects the first date available for every selected exchange and coin. Both include PB8 warmup and change the base start date, not the end date or Suite scenario dates. Progress and **Stop** use the same lookup workflow. This is a market-inception lookup and can fetch exchange metadata; it does not select a full local data range.

The visual controls and JSON synchronization are shared directly with PBv7. For canonical V8 configs the adapter reads and writes exposure and position controls below `bot.<side>.risk`; the Long/Short and Raw JSON editors retain all nested V8 sections such as `risk`, `strategy`, `forager`, `hsl`, and `unstuck`. Imports and saves are prepared by the installed PB8 loader, and invalid JSON blocks saving. PBGui-owned metadata below the top-level `pbgui` object remains unchanged even when the installed PB8 version does not know those fields.

V8 uses the existing PBGui coin metadata, filter, suite, override, date picker, validation, OHLCV-readiness, and selection components. Market identity itself comes from PB8's official resolver: short IDs remain the default, while exact scoped IDs are stored only for real venue or multiplier collisions. Imported exact IDs remain lossless in approved/ignored lists, Suite scenarios, Coin Sources, Market Settings, and Coin Overrides. **Balance Calculator** opens the shared calculator under Information with the current PB8 config, while **Calc Balance** runs the same calculation inline. Saved configs, local results, and PB8 archive results can open a short-lived PB8 Run draft. **Optimize from Result** opens the selected result as a PB8 Optimize draft. **Refine Optimize Preset** builds nested PB8 bounds from the selected result and routes Save, Queue, and Open Optimize actions exclusively through the PB8 APIs. **Strategy Explorer** opens the shared PB7/PB8 visual shell with the PB8 config and sparse overrides; a selected local PB8 result also carries validated stored-fill provenance through an opaque draft for native Compare. That result handoff initially selects the validated source exchange, the first approved coin with stored fills, and its first-fill UTC time.

**Apply Filters** only selects PB8 catalog entries that resolve to at least one eligible market on the chosen exchange. CoinData entries that PB8 cannot resolve losslessly are reported as unavailable and skipped instead of being queued under a heuristic coin name.

**Apply Filters** checks `minimum_coin_age_days` as of the base end date (UTC), capped at today. Zero disables this check. A market needs a known listing date or enough verified candle history. Younger and unverified markets go to Ignored. A coin qualifies if it passes all filters on at least one selected exchange.

Frequently used PB8-specific backtest fields have structured controls:

- **Market Settings Overrides** appears below `market_settings_sources`. Add all-exchange or exchange-specific coin rows and override quantity/price steps, minimum quantity/cost, and contract multiplier. Blank values inherit from the selected source; exchange-specific rows take precedence. Fields unknown to the current PBGui version are preserved without modification. Backtest fees remain controlled by the dedicated maker/taker fee overrides above because PB8 resolves them before applying market-setting overrides.
- **Result Metrics** is kept inside **Additional Parameters** because it only controls terminal and queue-log output. **Default** uses metrics implied by optimize scoring and limits, **All** shows every metric, and **Custom additions** uses a searchable categorized list loaded from the installed PB8 runtime. Complete metrics remain computed and saved in every mode.
- **minimum_coin_age_days** preserves an explicit `0`, including Pareto-to-Backtest drafts. Use `0` to disable the age gate; blank or invalid input falls back to `30` days.

**Additional Parameters** contains Result Metrics, the PBGui-managed `base_dir` as read-only, and the expert-only `hlcvs_data_dir` and `hlcvs_data_override_mode` fields. Prepared-dataset replay requires a server-side PB8 dataset path with a valid manifest and is normally left at `null`; PB8 then resolves datasets automatically. Future unknown top-level backtest fields also appear in this fallback section.

## Queue

Automatic queue inspection runs in the background so retained completed jobs do not block navigation. Changed queue entries and live runner states are checked automatically.

The V8 queue is stored separately under `data/bt_v8_queue`. **Start** launches `<venv_pb8>/bin/passivbot backtest <snapshot>`. **Stop**, **Restart**, **Delete**, and **Clear Finished** affect only V8 queue items. Live queue updates use the version-specific `/api/backtest-v8/ws/bt8` WebSocket; the historical `/ws/bt7` route remains an authenticated compatibility alias.

PB8 Pareto drafts opened from Optimize preserve each candidate's configured start/end date and exchange group instead of replacing the batch with one shared range or splitting Combined scenarios into single-exchange jobs. Automatic validation drafts additionally carry distinct Training, Holdout, and Full timeranges. Matching Suite, Holdout, and Full results for one candidate appear under an **Optimize validation** header in Backtest Results, including compatible results created before grouping metadata was introduced. Use the compact chart button to select and compare the complete group immediately. Click the arrow to expand or collapse its members. Click the group row, including its name, to select or deselect every result in that group; select multiple collapsed groups and use **Delete Selected** to remove all their results. Runs with changed strategy or risk settings remain separate.

Running backtests are independent jobs. Restarting PBGui or updating PB8 does not stop them, and they do not block an update. New starts remain queued while PB8 is being installed or updated and continue afterward. A new start always uses the PB8 installation available at that time; the version and Git commit are recorded on the queue item.

The queue row's log action opens `data/logs/backtests_v8/<queue-id>.log`. For an exact selected or running queue item, PBGui AI can invoke the page-advertised `show_log` action, which calls that same existing log function. Cross-page actions navigate to PB8 Backtest and wait for its queue data before execution. The top-right notification bell opens `PBGui.log`, which persists the short GUI notifications and errors that otherwise disappear after a few seconds. Technical PB8 backend diagnostics remain available separately in `BacktestV8.log`.

Open **Settings** from the Queue sidebar actions to enable **Start queued jobs automatically**, choose the number of parallel jobs, and select **Use PBGui Market Data**. PB7 and PB8 read and write this one shared configuration. The CPU value limits automatic jobs across both versions together. The market-data option is applied to a fresh copy of the immutable queue snapshot immediately before every start or restart, so changing it never mutates the saved config.

The Settings dialog opens immediately from the current state. It refreshes the host's authoritative values in the background and updates the visible controls only while they remain untouched.

PB8 stores reusable datasets under `pb8/caches/hlcvs_data` and temporary materialized runs under `pb8/caches/ohlcvs/materialized`. Cleanup coordinates with PB8's root operation lock and preserves active local runs, foreign-host locks, and malformed locks whose safety cannot be established. Only old unlocked runs or runs with a confirmed dead local owner are removed. The **Clean Now** result reports how many locked directories were preserved.

## Results

Without an open chart, the results list uses the available height. Scroll horizontally at the bottom of the visible list to reach **Actions** from any row.

When the AI assistant has resolved exact managed PB8 backtest resources, it can open them through the same Results **Compare** view. It may replace the selection with 2-20 exact results or add 1-20 new results, such as a finished Holdout, to the current selection. PBGui clears filters, loads the complete result list, requires every safe result selector to match exactly one row, deduplicates the combined selection, and renders the existing equity/balance comparison chart. Large comparisons reserve additional rows above the plot for the wrapped legend, so result labels never cover the backtest curves. The assistant does not rely on generic button clicks or expose host paths.

### Legacy Results

**Legacy** lists valid PB8 artifacts found directly below `<pb8dir>/backtests/*` outside PBGui's managed `backtests/pbgui` namespace, including normal `combined` output created by older snapshots or direct PB8 runs. Discovery is read-only, never follows symlinks, scans a bounded directory count, and requires both a regular `analysis.json` and a config identified as PB8. Legacy artifacts support result details, charts, files, and Compare through the existing PB8 read endpoints. Rebacktest, Add to Run, and Delete remain hidden for PB8 Legacy results so merely discovering an external artifact cannot mutate or remove it.

The editor sidebar's **Results** button is always available and opens the complete unfiltered result list, including while editing a new config with no own results. Global Results load newest-first in small pages and render after every page, with a live loaded/total count while older rows continue loading. The queue row's green result action instead requests only its config and applies that filter before opening **Results**. The **Version** filter defaults to PBv8. Choose PBv7, PBv8, PBv9 or **All**. With **All**, select rows from different versions and click **Compare** to view them together on this page. The list shows each result's version, config, active PB8 strategy, exchange, run directory, and compact scalar metrics. Default `ADG USD`, `Sharpe USD`, and `Worst DD USD` columns use the same unweighted definitions for PBv7 and PBv8. Weighted PBv8 variants are separate optional `W USD` columns, so mixed rows are never sorted under mismatched metric definitions. The sortable Strategy column appears whenever V8 rows are visible and remains absent from a pure V7 view. Final balance and equity use the terminal values recorded in PB8's `balance_and_equity.csv` or compressed `.csv.gz` artifact when analysis metadata does not provide explicit totals. Per-symbol PnL uses the authoritative fill timestamps and includes recorded trading fees, so its timing and net total remain comparable to the balance chart. Opening a result also provides a **Price (PBGui MarketData)** selector that overlays one configured exchange/coin close-price series as a muted dotted trace on a contrasting second Y-axis and reports coverage against the visible equity-chart range without hiding that chart. For combined results, PBGui initially selects a configured exchange with full visible price coverage when available; suite results use their real configured exchange as well. Select PBv7 and PBv8 rows together and click **Compare** to overlay their equity and balance series; each file is read from its matching result root. **Delete Selected** also supports a mixed selection and sends every result to its owning PBv7 or PBv8 backend.

PB8 may download historical data when a backtest starts. Review the config, exchanges, coin selection, dates, and PB8 migration report before running a large backtest.

**Calc Balance** supports both trailing-strategy `entry.initial_qty_pct` and EMA Anchor `base_qty_pct`, so PB8 result configs produce the same recommendation inline as on the standalone Balance Calculator page.

**Add to Run** opens a disabled PB8 draft. If its selected exchange user already owns a Run config, Save first loads that config's current version and requires an explicit **Replace and Save** confirmation. The existing bundle is backed up and the result draft is then saved through the normal optimistic version increment and Cluster sync instead of being rejected as a duplicate new instance.

Exchange lists in Backtest/Rebacktest dialogs use modifier-free toggle selection: clicking an unselected exchange adds it without clearing existing choices, while clicking a selected exchange removes only that exchange.

When a Results rebacktest or queue draft splits into multiple exchange jobs, names receive an exchange suffix such as `_binance` or `_bybit` to keep their output directories separate. Single-exchange jobs and drafts that preserve a configured exchange group keep their original names.

The shared parameter dialogs render starting balances only as finite numbers. Invalid or non-finite draft/archive values use the dialog default instead of becoming HTML; review the value before queueing.

Within each Optimize validation group, results are ordered by start date from earliest to latest, followed by the full timeframe. Start and end columns show dates without times.

Collapsed Optimize validation groups use the same one-line columns as an individual backtest. The row shows the full-timerange result’s strategy, coins, exchanges, time, dates, all available metrics, balances, exposure limits, and position counts; the name also shows how many validation results belong to the group. If the full result is unavailable, the row marks this in its name and leaves its metrics empty. Expand the group for individual training and holdout values.

The Results toolbar includes a persistent **Columns** picker. **Start Date** and **End Date** show each result's saved backtest timeframe by default. **Defaults** restores the comparable unweighted result table, while **All** also exposes available weighted metrics, Final Equity, and Equity/Balance Difference values. This browser-local selection is independent from Archive.

Panel navigation synchronously closes the Config editor sidebar before showing Results, Queue, Archive, or Refine actions, so delayed editor state cannot leave the wrong sidebar attached to the active panel.

## Archive

**Calc Balance** calculates inline from one selected archive result; native PB9 inheritance is projected into analysis inputs only. **Refine Optimize Preset** opens the shared builder in the result's PB7/PB8/PB9 generation, including foreign archives. Preview parameters and source context survive reload. **Back to Archive** restores the archive, filters and selected result. Create, Queue and Open Optimize use the source generation's existing APIs and do not modify the archive.

Select exactly one archived backtest and choose **Optimize from Result** to open an unsaved Optimize draft with **Starting Seeds = self**. This also works in foreign archives. The selected result determines the PB7/PB8/PB9 destination, independently of the current Backtest page. The archive is unchanged and no optimization starts automatically.

Use the eye icon to open charts for an archived backtest. The archive keeps its own charts separate from **Results** and restores them by result when you sort the table or reload the page.

Interactive result and comparison charts automatically fill the available width when shown again or when the sidebar or browser size changes. Zoom, logarithmic scale and the chosen chart height are preserved during width adjustments.

Archive Backtests have their own persistent **Columns** selection, so an archive-specific layout does not alter local Results.

PBv8 uses the same Archive panel and configured Git archives as PBv7. Results are stored below `pbgui/configs/<config_version>/backtests`, so V7 and V8 files cannot overwrite each other. Mixed archive lists show the owning version and the active PB8 strategy, with a sortable Strategy column whenever V8 rows are visible, and route charts, files, comparisons, deletion, rebacktest, and Retest & Replace through the matching backend. **Add to Archive** copies multiple selected results in one transaction and updates only their manifest entries instead of rescanning the complete archive. When **My Archive** has pending local changes, the Results sidebar exposes the existing **Git Push** action directly. **Add to Run** on one PB8 archive result creates an unsaved PB8 Run draft for explicit review and saving. V8 retests use immutable `data/bt_v8_queue` snapshots.

When backtesting an imported Vast result locally, PBGui removes its container-only HLCV dataset path before launch. The local market-data setting then applies, allowing training and holdout date ranges to use local data. Other custom dataset paths are preserved. This also applies when retrying an existing queue item.

In the visual scenario editor, zoom stays within the configured dates. A successful retry clears earlier errors, and cancelling scenario replacement leaves the open editor unchanged.

## PB8 8.6: HSL and adaptive entry cooldown

Opening a saved pre-8.6 HSL config automatically creates an unsaved draft using the installed PB8 migration tool. The existing Long/Short JSON editors mark changed HSL lines. Raw JSON marks all compatibility changes by their exact parameter paths, including cooldown/EMA moves, added defaults and optimizer changes; removed parameters mark their surviving parent line. Corresponding structured GUI fields have an amber outline. These marks remain while editing and clear after a successful save. Removed HSL fields appear with their exact old values directly below the corresponding JSON editor; they are read-only and are not saved back into the config. Unchanged fields remain unmarked. Existing valid restart choices are preserved. An active `threshold` policy needs `always` or `never`, selected directly in the editor. Missing unified portfolio values remain blank for explicit entry. Only **Save** validates and writes the draft. HSL behavior changed: re-backtest before live use. Invalid optimizer or override references still require correction.

In `unified` mode, author and review the portfolio policy in `bot.hsl` in **Raw JSON**. PBGui does not automatically promote a side policy. Its required fields are `enabled`, `red_threshold`, `ema_span_minutes`, `cooldown_minutes_after_red`, `restart_after_red_policy` (`always` or `never`) and `panic_close_order_type` (`limit` or `market`). Coin and pside modes use `bot.long.hsl` and `bot.short.hsl`. Retired engine/recovery controls are hidden when absent from the installed runtime.

HSL, entry cooldown and Forager parameters are edited in the existing Long/Short JSON editors. Adaptive cooldown uses `entry_cooldown.base_duration_minutes`, `min_duration_minutes`, optional `max_duration_minutes`, and `weights_minutes.exposure_ratio` / `adverse_directionality`. Use JSON `null` for an unlimited maximum; enabling either weight requires a finite maximum. Forager adds `score_weights.unilateralness` and `unilateralness_ema_span_1m`; a zero weight disables its score contribution. Supported cooldown leaves are also available as typed sparse Coin Overrides. Optimizer bounds come from the installed runtime; PBGui no longer adds retired no-restart threshold fields to current metadata.

For PB8 8.6 results, the hard-stop chart reads native `hsl_report.json` samples and controller transitions, including per-coin and portfolio scopes. Enable `backtest.hsl_detailed_report` before running the backtest. Missing reports and metrics-only runs display a concrete explanation; PBGui does not reconstruct their HSL signal from aggregate equity or draw yellow/orange tiers. Older result charts retain their legacy behavior.

### AI Loop comparison: Top X

Opening a **Compare all** Loop comparison loads the result list without requesting comparison curves. Curves load only after **Apply comparison**; reloading an explicitly started comparison restores it. In the native Loop comparison, choose **All** or **Top X**, enter the candidate count and click **Apply comparison**. Top X ranks complete scored evaluations by target compliance first, then evaluation score (highest first). Each selected candidate includes all its exchange results, so there may be more than X curves. Holdout and Full Time Range use their own evaluation scores. Evaluations with missing scores or missing native results are excluded from Top X. Selection persists on reload and updates automatically as results arrive.

The Results view keeps matching rows and the selected config filter visible while reloading. If an initial result request fails or times out, the list shows the error instead of remaining on “Loading results…”. Large config-filter lists are updated together without changing the available results or sorting.

## Open a PB8 backtest in PB9

Use **V9 — Open as PB9 Backtest** in a saved config or local result row, or **Open as PB9 Backtest** in the saved-config editor. The editor action uses the saved source, excluding unsaved edits. Result conversion prefers its `config.original.json` over runtime-expanded output.

PBGui runs the official installed Passivbot `migrate-config-v9` converter in an isolated process. Review its complete changes and warnings before choosing **Open PB9 draft**. This uses the converter's **best-effort** proposals, including inferred risk-memory and metric choices; PB8 and PB9 results are not numerically equivalent. Supported source schemas are `v8.0.0`, `v8.1.0` and `v8.6.0`. A separate detected PB9 runtime is required.

The original PB8 bundle stays unchanged. Local JSON coin overrides are copied into a temporary context and converted to inline PB9 overrides. External paths, credentials and legacy coin flags are rejected with a message. This entry point currently accepts local PB8 results, not archives or legacy roots. Source changes during review require a new preview. Cancel keeps you on the PB8 page; adoption opens an unsaved PB9 draft and never starts a job. Review the retained report and settings, then use the normal PB9 **Save** or **Save & Queue** workflow.

After a new result conversion, PB9 retains this exact PB8 comparison reference. Open **Compare with PB8 source** on the completed PB9 result, or select both versions manually on any Backtest page under **Results** using **All → Compare**. The existing comparison chart is reused.

Archive Setup keeps stored tokens server-side. An empty token input retains the saved token; **Clear stored token** removes it explicitly. Native PB9 archive rows use their own result reader and queue; **Retest & Replace** and daily/weekly **Retest Schedules** also support native PB9 results. Enable native PB9 Autostart for unattended execution.


### Local process ownership

New Linux jobs remain correctly assigned after system-clock changes. If an older timestamp-only record or unreadable process metadata prevents safe verification, PBGui keeps the job visible and reserves its capacity. Stop, restart and deletion may report that ownership cannot be verified (HTTP 409). Do not delete ownership files to bypass this protection; retain the exact queue filename and inspect the process evidence. Already running legacy jobs are not retroactively upgraded to kernel proof.

## Compare live accounts with backtests

Select one or more rows in **Results**, open **Compare** and choose up to six Dashboard accounts under **Live account**. Remove an account with **×**. Removing the last account restores balance and equity traces. Reloading the same comparison retains the selection and scaling. Changing the backtests or their order clears the live accounts. AI migrations open with balance and equity only.

Click a row to toggle its selection. Click an icon in **Actions** to bring the corresponding details into view below the comparison. Click the same icon again to close the details. The name search and **Select All** work across the filtered list, including rows outside the visible area.

The chart shows each backtest’s full daily balance history and the available live history within that range, excluding the unfinished live day. Only the table and daily differences use shared UTC closes. **Normalize to first backtest** aligns the curves at the first shared close. The table shows return, maximum drawdown across daily closes and geometric daily return. **Δ** measures the difference from the first live account in percentage points. Hover for each individual day's difference.

PBGui keeps the last balance reported by PBData per account and UTC hour. Returns compound realized income between observations. **Unexplained net** sums observed changes that booked income cannot explain. These may be deposits, withdrawals, transfers or missing records. A dash means no measurement was possible. **Estimated days** counts days with incomplete coverage. Before the first observation PBGui estimates balances backwards from the earliest available snapshot. Cash flows can distort those estimates. Turning normalization off shows raw balances including cash movements. Metrics remain adjusted. Drawdown excludes unrealized losses and intraday dips.
