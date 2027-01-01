# PB9 Backtest

With page context enabled, the AI receives up to 120 currently visible, credential-redacted lines from an open Backtest log. That log's job remains the target. Delayed AI comparisons wait while the log is open, preserving your current panel and selection. This is a bounded excerpt, not the complete log.

Resizable tables initially fit their headers and contents. Scroll horizontally to reach further columns. Drag the right edge of a column header to set a custom width. PBGui remembers the width for that table in this browser. Double-click the edge or press Enter on the separator to fit the header and visible contents. With the separator focused, use Left or Right for 10 pixels, Shift with an arrow for one pixel, or Home to reset.

For a local PB9 baseline, select a standalone result and tell PBGui AI which saved optimizer config supplies the training dates. Review the date-only train_ windows before approving one suite. Autostart may run it immediately. Holdout and full-range reports are excluded. The chat can read each completed window and suggest a common drawdown ceiling from the worst window plus a requested margin, subject to your cap. This leaves optimizer settings unchanged.

For adaptive tests, select one local single-exchange PB8 or PB9 result outside a suite. Try “Approximate this PB8 grid in PB9, test up to 12 local variants, compare the last 60 days and save the three closest as new backtest configs.” The retired trailing_grid_v7 is approximated with trailing_martingale. Review the mapping, initial values, ranges and saves. One approval covers up to 20 CPU backtests and up to three new configs. Autostart must be on for unattended execution. PBGui interpolates between reviewed values around the best result after each round. A stopped job ends further rounds. Keep the conversation available for monitoring for up to seven days.

PB8 matching minimizes the average absolute daily log equity gap plus the final gap, twice the absolute drawdown difference and the average return difference across available 7, 14, 28, 60 and 90 day windows. Equity is rebased on the first shared day. PB9 improvement rewards relative log growth and penalizes excess drawdown twice. Ask for fill totals by type and HSL triggers separately. The comparison uses the same history for selection and evaluation. Live bots and the original config stay unchanged.

Ask PBGui AI to test 1–12 changes to a selected standalone PB9 result. Each variant can combine up to 12 numeric strategy, risk or entry cooldown edits and the trailing martingale EMA gate mode. Review the old and new values and any optimizer-bound warnings before approving the batch. Queue autostart may start jobs immediately. Stay on Queue to compare completed variants with the original automatically. The original and search bounds remain unchanged.

## Result filters

Without an open chart, the results list uses the available height. Scroll horizontally at the bottom of the visible list to reach **Actions** from any row.

PB9 shows the first page while loading the remaining results. When updating an existing list, it keeps the rows visible until the new list is ready.

**Delete Selected** processes PB9 results in batches of up to 200. The dialog shows progress. After partial failures, check the automatically updated list before retrying.

In **Results**, open **Filters** to edit result time, scope and numeric rules. Changes take effect immediately. **Close** or **Esc** collapses the controls and keeps the filters. Each active condition appears in the toolbar, including conditions set by the AI. Click a chip to remove just that condition. **+N more** opens the full list when space is tight. On small screens, open **Actions** for selection and pinning.

Under **Results → Filters → Coins**, type a coin and select a suggestion or press Enter on an exact match. **HYPE** finds every result containing that coin, even when the name is a hash. Matching ignores case and excludes **HYPE2**. Pick multiple coins to match any of them. Other filters still apply. Remove a coin with its × or use **Reset filters**. The selection stays in this browser tab after a reload.

Under **Results → Filters → Show**, choose **Selected only** to see the rows you marked. Deselecting a row removes it from this view. **Liquidated only** uses the recorded liquidation flag regardless of drawdown or equity. **All results** removes this restriction. The other filters and your selection stay in place.

**View Results** in **Queue** or **Configs** clears the previous search and filters before showing the requested configuration. Existing row selections are preserved. Opening **Results** from the sidebar keeps the filters.

Use **Add metric filter** to combine up to eight conditions with AND, for example **Gain > 5** and **Worst DD Strategy <= 0.25**. The metric menu follows the visible numeric columns; an active condition remains available if its column is hidden. Values use the table's raw units: Gain is a factor (5 means 5×) and drawdown is a fraction (0.25 means 25%). Empty thresholds are ignored; a missing metric does not count as zero.

**Result time** filters the result's modification time, not its backtest start/end dates. Choose the last 24 hours, 2 days or 7 days, or inclusive **From/To** calendar dates. Rolling windows update automatically. **Scope** matches result labels/names/paths for training windows, holdout or combined/full-range reports; it does not independently verify a report's training role. The count shows the matching results. **Select All**, **Compare** and **Add to Archive** use the visible rows. **Reset filters** clears thresholds, dates, scope, config and name while retaining the selected PB version. Filters survive reloads in the current browser tab and remain separate for explicit Loop/comparison destinations.

The internal AI can apply numeric and time filters in one page action and receives a compact confirmation with the applied state and matching/loaded counts. It does not need to discover dynamically added filter controls. Unspecified filters, selections and navigation context stay in place.

If shared OHLCV files change during native preparation, PBGui automatically retries that preparation up to three times, after 1, 2 and 4 seconds. The job log shows each retry. Completed scenarios remain intact and the native consistency check stays enabled. Constant changes can still end the job with an explicit source-change error; other errors and cancellation are not retried.

Queue status updates automatically as job files change. Running jobs and launch
approval still use current native process evidence. Missing file notifications fall
back to full file checks; an automatic check at least every 30 seconds also detects
external edits without notifications. Your current view and selections stay in place.

## Explicit release migration

On PB8 saved configs/results, **V9** previews the official converter. On a saved
PB9 config, **Migrate** converts the older pre-additive PB9 distance fields to
the release's `threshold_base`, `retracement_base`, `offset_base` and slopes.
The source stays unchanged; accepting the report opens a private unsaved draft.
If an active v8 realized-loss gate needs a new memory policy, choose the EMA
span in minutes and explicitly acknowledge the shared decaying loss memory.
Cancelling either step leaves the source and queues unchanged. Review every
warning, re-backtest the converted policy and start a fresh optimizer run.
Browser reload restores the migration source and numeric memory draft. It
requests a fresh preview and explicit acknowledgement; it never saves or queues
automatically, and Cancel clears the pending migration navigation state.
Old checkpoints cannot resume across the formula change. Live instances must
be migrated as reviewed copies before their runtime is upgraded.

Raw JSON and form edits are merged in input order, including when saving immediately. An incomplete JSON document blocks Save without discarding pending form edits.

Coin selection and Apply Filters reuse PB8's catalog and filter logic with the
native PB9 resolver. Normal coins appear once by name; exact IDs remain for
ambiguous markets and existing exact selections. Only existing local public
market metadata is read for this selection.

**Apply Filters** checks `minimum_coin_age_days` as of the base end date (UTC), capped at today. Zero disables this check. A market needs a known listing date or enough verified candle history. Younger and unverified markets go to Ignored. A coin qualifies if it passes all filters on at least one selected exchange. Long and Short use their own effective thresholds.

The exchange picker lists all historical-data venues supported by the installed PB9 connectors and CCXT. Template exchanges are the initial selection, not the available choices; Suite Mode and coin sources use the same catalog.

Open **PBv9 → Backtest**, or choose **Backtest** in the PB9 Run editor to carry the current, including unsaved, native config into a private ten-minute draft. It uses the shared PB8 Backtest page with separate PB9 configuration, queue and result directories.

## Configure and queue

When opened from **AI Loops Results**, **Back to AI Loop** returns to the originating Loop, round and report tab. The return control remains available after switching Backtest panels or reloading the browser. Ordinary Backtest visits do not show it.

The editor follows the PB8 layout: exchanges/name/dates, balance and fee rows, OHLCV controls, source maps, **Coins & Filters**, **Coin Overrides**, **Suite Mode**, then side-by-side **Long** and **Short** configuration. The usual numeric controls have the shared plus/minus buttons. Fields retain their native PB9 names. Additional native settings are grouped under **Advanced Settings**.

Coin selectors, filters, source chips, market-setting overrides and the suite editor reuse the existing Backtest components. Apply Filters writes PB9's side-owned approved/ignored lists. Suite Mode uses native PB9 parameter paths and saves its aggregation as `backtest.reducer`. Exchange choices come from the installed native template and current document.

In **Coin Overrides**, select `wallet_exposure_limit_ratio` under **Bot Long** or **Bot Short** to set a coin’s base exposure limit (WEL). For example, `0.25` means 25% of the wallet balance. This leaves the side’s total limit (`risk.total_wallet_exposure_limit_ratio`) unchanged. Per-coin HSL overrides require `bot.portfolio.risk.hsl.scope` to be `coin`.

Each side initially shows **Full Config JSON**, including inherited defaults. Editing it creates only the changed side overrides. Choose **Overrides only** to inspect authored values or delete a pin to inherit again.

In **Advanced Settings**, editing a field saves an override. Untouched defaults stay inherited. To restore a default, remove the corresponding key in **Raw JSON**. Only the optional loss gate limit `max_realized_drawdown_fraction` has an **Explicit value** checkbox. Clear it to remove the limit when the gate is disabled.

Open sections and JSON views are restored after reload. Unsaved draft recovery uses guarded tab-local storage and rejects credential fields. The Run instance is never changed by this handoff.

**Additional Parameters**, immediately before Raw JSON, reuses the PB8 fallback for every backtest key without a dedicated control. It includes installed template/registry defaults and extra keys in the loaded config, with typed number, checkbox, text, null and JSON inputs. Defaults remain inherited until edited; source values and their types are preserved. New bot/logging parameters appear under Advanced Settings even if the field registry has not caught up. Invalid JSON blocks Save and Queue. The read-only `base_dir` follows the config name; PB9 jobs receive separate managed result directories. Native PB9 validation still decides which parameters the installed version accepts.

**Add to Run** passes the current form, including unsaved changes, filters and notes, to a disabled PB9 Run draft. It does not save or start an instance.

**Save** stores the native source. **Save & Queue** creates an immutable snapshot of the current form and records the schema, package version, source commit and snapshot hash. Existing saves require the revision you opened; a conflict requires reopening or saving with a different name. Refresh preserves the current draft or saved config destination.

## Run and inspect

Result lists appear progressively and load remaining pages automatically. Valid summary caches survive PBGui releases; changed result files are rechecked. A cold page limits compressed curve reads while preserving the same displayed values. Full charts are loaded when opened.

Shared backtest slots belong to the current PBGui installation. Backtests from a separate PBGui checkout, such as `pbgui-share`, do not occupy its slots even when both installations use the same Passivbot checkout.

Open **Strategy Explorer** from the editor to inspect unsaved settings. Under **Results**, select one PB9 result and choose **Strategy Explorer → Compare** to compare its stored fills with a fresh native replay for one market. Native AI suggestions and AI Loops are available under **PBv9 → Optimize**. **Optimize from Result** uses the same handoff as PB8 and opens a native draft under **PBv9 → Optimize**. Unconnected tools are hidden rather than forwarding native configs to PB7/PB8 handlers. The implemented editor, manual queue, result charts and cross-version Compare remain available.

### Video walkthrough

In [Inside Passivbot 9, starting at 13:03](https://youtu.be/2sTH_vQIc_g?t=783), EMA Anchor and Trailing Martingale trade the same HYPE price history on Bybit. The [holdout comparison at 15:13](https://youtu.be/2sTH_vQIc_g?t=913) shows why it helps to check results on data excluded from training. The video has English and German audio.

### Optimize Preset from Result

If a preset name already exists, PB9 keeps the existing config and creates a numbered copy such as `_2` or `_3`. The suffix fits within the 64-character name limit. The displayed name, **Create & Queue** and **Open Optimize** use the actual saved copy name. Unrelated save errors remain visible rather than creating additional copies.

**Only adjust parameters near optimize bounds** selects values in the first or last **10% of their original bound range**. This filter is independent of **Bounds window (%)**, which sets the new window around each selected result value, clipped to the existing bounds and respecting its step. For example, a value of `0.15` in `[0, 2]` qualifies as near the lower bound; a 20% window gives `[0.12, 0.18]` before any risk adjustment. The near-bound filter also limits risk adjustments. Clear the checkbox to consider the other eligible variable bounds. Fixed bounds stay fixed, and the preview lists only bounds that actually change.

Select one PB9 result and choose **Optimize Preset**. The shared builder uses native PB9 metrics and bounds, including Global/Portfolio policy and inherited side values. Choose a goal, name, bounds window and optional risk adjustment. **Only adjust parameters near optimize bounds** starts enabled. The preview updates automatically and retries temporary helper-capacity errors while the builder remains open; validation errors stay visible. Inherited values are used for calculations without expanding the authored bot policy. If the result has no optimizer settings, the installed native optimizer template supplies them. Original result files are unchanged.

Refining a result retains its existing Local/Vast execution, iteration limit, GPU settings, stagnation options and Training/Holdout metadata. The new preset seeds from the selected candidate; it does not resume the old checkpoint. Changing the bounds window alone does not reset the execution settings.

For cloud candidates, the original training plan and stopping controls come from the verified saved job input. Older Backtests without this reference can recover them from an exact, unique matching optimizer result. Corrupt or ambiguous references block refinement with an explanation. Shared rental defaults, including the current budget, are not replaced with an old job's rental settings.

Preview checks run one at a time; superseded edits are skipped. Create waits for an unfinished preview, then automatically waits up to 20 seconds for temporarily busy native inspection capacity. Closing the builder cancels pending retries. Saving and queueing are not automatically repeated.

**Create Optimize Preset** saves a new native optimizer config and opens its PB9 seed draft. An existing PB9 name is rejected; choose a new name rather than overwriting it. **Create & Queue** saves and deliberately submits the new config to the PB9 optimizer queue, whose normal Autostart policy applies. Closing the builder before construction finishes cancels the pending UI action. Source result, goal and in-progress controls survive browser reload; if the result is unavailable, the preview reports the error. **Back to Results** returns to the source selection.

Open **Queue** and use its row Start action, or open **Settings** to enable **Autostart** and choose **Backtest CPU Slots**. PB9 keeps its own queue settings; autostart defaults to off and the slot limit to one. Automatic jobs start oldest first. Slots are shared across running PB7/PB8/PB9 backtests. Disabling autostart or reducing the limit prevents further dispatches without stopping jobs already running. Queue settings update automatically in open tabs; unsaved dialog edits are preserved. PB9 needs a separate installed runtime, a clean source tree and a Rust extension matching that source. A source update or changed queue snapshot is rejected; enqueue a new job deliberately. Backtest and Optimize run in the configured PB9 checkout and share its persistent native `caches/` directory, like PB8. Queue cleanup does not delete this cache. The backtest is an independent local process and survives API restarts; API shutdown stops its request controllers, not the native job.

Filter preferences and notes survive Save, drafts, migration and result reuse. Native execution inputs contain no GUI metadata. Save & Queue ignores repeated clicks and safely reuses the enqueue request ID after an uncertain response.

**Balance Calculator** and **Calc Balance** reuse the shared calculator with the enabled native sides, inherited risk and initial quantity values. These analysis inputs are never saved as a bot config.

Use Stop/Restart for the selected managed job and the shared log viewer for output. Stop is displayed as **stopped**. Restart creates a new job and output directory from the frozen snapshot, preserving the previous run. Deleting a config honours **Also delete results**, moving the selected data to managed trash. Queue cleanup removes its private workspace without following market-data links or removing results. On completion, open **Results** to inspect native metrics, fills and balance/equity charts. The chart translates PB9's numeric NPZ timestamps to UTC without treating them as PB8 minute counters. **Backtest** from a result opens its original config for a deliberate new run; it does not silently use the latest saved config. Each successful result retains a private copy of its original snapshot and provenance even after queue cleanup. Missing native balance samples remain gaps in the chart. Result filters, selections and opened chart views are retained on reload.

When you select a PB9 result and click **Backtest**, the editor suggests the original config name with `_rerun` appended. If that name is taken, it adds a number starting at `_rerun_2`. You can edit the name before saving the copy.

The equity reader limits the unpacked timestamp, USD balance and USD equity columns to 256 MiB combined. Unused native BTC, cash and strategy columns do not consume that display budget. A long valid result previously skipped because those unused columns exceeded the old total-file limit can appear from its existing files after updating PBGui, without rerunning the backtest or clearing the result index. Malformed or oversized requested arrays remain rejected.

This integration runs local native PB9 jobs, with optional queue autostart. VPS execution remains unavailable. Native Optimize has its own shared page and publication requirements for cloud execution. Running a backtest never starts a live trading bot.

Under **Results**, the **All** version filter also allows PB9 actions when the
selected rows belong to PB9. Select one result for **Add to Run**, **Backtest**,
**Optimize from Result** or either balance tool. **Add to Run** opens an unsaved,
disabled PB9 Run draft; it does not start trading. Mixed-generation selections
remain available for **Compare** and **Delete Selected**. New PB9 result records
and older flat configs use the same metadata and source-config reader, including
archived results; browsing and handoffs do not rewrite result artifacts.
Results arrive automatically in pages of at most 100, so the native controls
can be used while another version's list is still loading. Filter changes and
navigation cancel obsolete reads; late responses cannot replace the current view.
Large tables update in batches while the loading counter advances. Open diagrams
and selections remain in place. Temporary failed page reads retry automatically
up to twice; configuration errors are reported immediately.

## Start from a PB8 backtest

In **PBv8 → Backtest**, use **V9 — Open as PB9 Backtest** on a saved config or local result. PBGui uses the official converter of your installed PB9 runtime and displays the full best-effort changes and warnings before adoption. Conversion can infer different risk-memory policies and metric formulas; freshly evaluate the result. No PB8 file is rewritten and no job starts automatically.

After **Open PB9 draft**, the native editor retains the migration report, dates, balance and migrated settings. The draft is private to your login and expires after ten minutes; save it before expiry. Reload restores the same draft while available. Supported PB8 schemas are `v8.0.0`, `v8.1.0` and `v8.6.0`. Local JSON overrides are materialized; external references and legacy coin flags must be resolved before conversion.

## OHLCV data source

The editor uses the same **ohlcv_source_dir** field and **PBGui Data** action as PB7/PB8. New PB9 backtests and Run-to-Backtest drafts default to the shared PBGui OHLCV directory. Saved/imported configs retain their chosen source. Clear the field to use Passivbot's own candle management, or enter a custom source directory. The selection is saved in the config and immutable queue snapshot; starting a job never silently replaces it. The separate **offline** setting is under **Additional Parameters**. Changing the source never toggles offline automatically.

PB9 reads existing PBGui candles directly. When an offline backtest first needs a missing exchange markets.json, PBGui validates the local Coin Data snapshot and creates the file in the PB9 cache. Existing files are never overwritten. PB9 still checks market identities, listing metadata and coverage. No network request or link to another installation is needed to initialize the market file.

If offline market metadata is missing, the job stays queued with an actionable message. Update the exchange in Coin Data, provide the native offline listing metadata where required, or deliberately disable offline. Offline never silently downloads missing inputs. Existing source files remain unchanged.

## Market price overlay

Open the balance/equity chart with its eye action. **Price (PBGui MarketData)** reads existing PBGui candles using the same reader as PB7/PB8 and plots the close price on the right axis. Combined results list each configured exchange separately; change the selector to compare venues. The initial selection prefers a venue covering the full chart period. Missing or partial data is shown explicitly. Result refresh/reload restores the open chart and your selected venue. Native HSL plots remain available through the plot-images action; PB8-specific HSL reconstruction is not applied to native PB9 results. No candle data is downloaded or copied by this view.

## Fills report

Under **Results**, click **Fills report** (📋) on a PB9 row. PB9 creates an interactive report from the saved fills and its cached candles; the strategy does not run again. The first opening takes a few seconds, large runs with many coins up to about a minute. After that the report opens from PBGui's cache.

The report shows equity, every position, the reasons for closing, candles with fills, average position price and wallet exposure, plus a list of all fills. Drag across the price chart to zoom, double-click to reset, and click a position to open it in the chart. **Open in new tab** gives it the full window.

**Range** limits the report to the last 90 or 365 days before the last fill, or to your own dates (UTC, end day included). A shorter range shows finer candles. **Automatic** uses the full run and switches to 90 days only for very large backtests. A browser reload keeps the open report and its range.

If the report cannot be created, the reason appears above it:

- **Candle data no longer in the PB9 cache:** run the backtest again. Archives contain no candles, so archived results from another PC usually show this message.
- **Not enough free memory:** PB9 loads all candles of the backtest, regardless of the range. 27 coins over six years need about 3 GB.
- **Update PB9:** the installed PB9 version has no fills report.

PBGui keeps up to 30 reports or 300 MB in `data/bt_v9_reports` and removes the oldest ones automatically. Results and archives remain unchanged. PB7 and PB8 results still show their saved fills images.

## Compare PB7, PB8 and PB9

Hover over a curve to see only that nearest curve's full name, date and value.

PB9 extends the existing **Compare** view. Under **Results**, choose PB7, PB8, PB9 or **All**, select at least two rows and press **Compare**. Each result loads its own version's equity CSV; the existing chart overlays equity and balance on a shared UTC axis. Different metric formulas are not converted into matching scores. The version filter, selected rows and open comparison are restored on reload.

New conversions from a local PB8 **result** retain a PBGui comparison reference through the draft, saved config, queue and final result. Use the result-row **Compare with PB8 source** action to select that exact pair and open the same chart directly. The reference remains available after queue cleanup. It identifies a comparison target; it does not assert that edited PB9 parameters are equivalent to PB8. If the original is removed or its config/analysis changes, the direct comparison reports that instead of guessing another result. Native bot parameters remain separate from this GUI metadata.

Older PB9 runs and conversions from a saved config without a specific result can use the normal manual Compare selection. No new backtest is required and comparison does not modify result or candle data.

## OHLCV Readiness and 1st/All

Open **OHLCV Readiness** in the Backtest sidebar to check the current native PB9 configuration. It reuses the shared PB8 panel and reporting logic, with PB9's own universe, activation, minimum-age and warmup functions. The panel updates automatically after edits, when returning to the window and periodically while open. Browser reload restores an open panel for the current config/draft. No manual Refresh control is needed.

The default **ohlcv_source_dir** remains PBGui's shared candle directory. No candles are copied, imported or preloaded by these tools. Readiness accepts absolute custom sources below the PBGui market-data root or configured PB9 checkout. An empty source checks the persistent native PB9 cache also used by execution; missing inputs can be acquired by the native backtest when offline is explicitly disabled. Use **Market Data** to acquire missing history for the PBGui source.

**1st** uses the earliest known first OHLCV date among the selected markets plus native PB9 warmup. **All** uses the common date for every selected exchange/coin pair plus warmup. Select explicit approved coins on an enabled side with positive exposure and positions; `all` and more than 200 exchange/coin pairs require a narrower selection. Progress and Stop use the same controller as PB8. A late result never changes the date after the editor inputs changed.

Both buttons follow the installed native BTC collateral policy. With **btc_collateral_target_ratio = 0**, a USD-only dataset does not require a separate local BTC reference and optional BTC history does not postpone the trading date. Native Suite overrides are considered per required dataset. Where BTC collateral is required, the suggestion also respects the local **BTC reference** plus native warmup; a missing reference through the configured end date prevents applying a date. That check reads catalog bounds or at most two boundary-day files per venue, without downloads or a full-history scan. Older runtimes without an explicit optional-reference policy retain the strict check. Later-listed trading coins still do not force **1st** to their own start. Trading-coin availability and internal gaps remain subject to OHLCV Readiness and native execution checks. PB8's date lookup is unchanged.

Offline mode uses cached public exchange/inception metadata. With offline disabled, missing metadata can be fetched into a private temporary cache. Public metadata links are read-only; an online fallback removes them before writing private cache files. No shared metadata or candles are overwritten. Readiness inspects the same persistent native cache as execution and asks the native loader to check the first day of an external source; the native backtest still verifies runtime, dataset and provenance at start. When **hlcvs_data_dir** selects a prepared dataset, raw-candle readiness does not apply and 1st/All is unavailable; use that dataset's dates.


## Shared Archive

**Calc Balance** calculates inline from one selected archive result; native PB9 inheritance is projected into analysis inputs only. **Refine Optimize Preset** opens the shared builder in the result's PB7/PB8/PB9 generation, including foreign archives. Preview parameters and source context survive reload. **Back to Archive** restores the archive, filters and selected result. Create, Queue and Open Optimize use the source generation's existing APIs and do not modify the archive.

Select exactly one archived backtest and choose **Optimize from Result** to open an unsaved Optimize draft with **Starting Seeds = self**. This also works in foreign archives. The selected result determines the PB7/PB8/PB9 destination, independently of the current Backtest page. The archive is unchanged and no optimization starts automatically.

Use the eye icon to open charts for an archived backtest. The archive keeps its own charts separate from **Results** and restores them by result when you sort the table or reload the page.

Interactive result and comparison charts automatically fill the available width when shown again or when the sidebar or browser size changes. Zoom, logarithmic scale and the chosen chart height are preserved during width adjustments.

**Add to Archive** under Results exports the selected PB9 result to the existing own archive configured in **Archive → Setup**. PB7, PB8 and PB9 share the same archive list, transactions, versioned layout and manifests. Native config/source/provenance, NPZ equity, fills and report files are retained as result artifacts; candle data is not copied. Export does not push Git changes or start a job.

Open **Archive** in the sidebar to browse results. Native PB9 rows use the same summary formulas as local PB9 Results and load their charts, images, files, price overlay and source through the PB9 reader. Browsing from PB9 does not automatically migrate an archive. Selection, search/config/coin filters and the open archive survive browser reload, and the existing archive watcher updates the view automatically.

**Backtest** on selected archive rows opens the existing date/balance/exchange dialog and queues a fresh native PB9 snapshot. Imported candle/dataset paths must remain below PBGui Market Data or the configured PB9 source; use the dialog’s PBGui data option or edit an unavailable foreign path. Shared mixed-generation selections route each result to its own queue. **Add to Run** opens a disabled PB9 Run draft. Renaming a native archive config group preserves its artifact and provenance bytes.

**Optimize Settings** lists the archive's PB9 optimizer configs. Select a row for **View Config**, **Import Config** or **Optimize from Config**. Opening imports through the shared collision dialog and opens the returned config in **PBv9 → Optimize**; it does not queue a job. Deletion is available only for your own archive and requires the shared confirmation. The active tab, search and row selection survive automatic updates and browser reload. Removed configs are reported, and a removed archive returns to the archive list with an explanation. PB9 settings never fall back to a PB7 optimizer.

Archive Setup never returns a stored access token to the browser. An empty token input keeps the stored token; **Clear stored token** removes it explicitly. Git authentication stays server-side in the transient subprocess environment, over HTTPS, with matching push/fetch origins and no token in command arguments or repository URLs. Git push, pull and history compaction remain explicit user actions.

### Retest & Replace and schedules

In **PBv9 → Backtest → Archive**, open **My Archive**, select results and click **Retest & Replace**. The shared PB8 dialog offers **Queue Now** or **Create Schedule** with daily/weekly cadence, time and weekday. Choose the original duration or last X days; the new range ends yesterday. Balance, exchanges and PBGui Market Data use the same controls as PB8.

Open **Retest Schedules** to run, pause/resume or delete a schedule. Navigation and the schedules tab survive browser reload. Queueing does not itself start a backtest: enable native PB9 **Autostart** in **Settings** for unattended execution. API restarts leave running native jobs intact and resume the replacement controller.

Only a successful, uniquely identified native result with matching snapshot/schema/commit can replace its original. Liquidated results are skipped by default; changed originals, missing provenance and ambiguous multi-result suites leave the original intact. The original is retained as a private recovery backup, and only this retest’s local job is retired. Schedule targets follow the replacement automatically; Git Push remains manual.

## Draft recovery and native source boundaries

Browser reload restores unsaved names, values and open sections through the same guarded draft storage used by Optimize. Native revision checks remain tied to the original source. Credential-bearing custom fields are never kept in browser storage. Unchanged configurations are loaded from their current source again.

External-source start handling follows the installed PB9 build. The local source-window test fix uses each coin/source's first available real candle when an external directory is explicitly selected, online and offline. This defines the selected dataset window, not market inception. Requested dates stay recorded, no earlier prices are invented and raw candles are not copied. Internal-gap and complete offline-tail checks remain active. Unpatched PB9 builds may still reject a late external-source beginning. Enqueue a fresh job after changing the native source commit; old queue snapshots retain their original identity.

## Current PB9 risk layout

PBGui requires the post-PR #2318 PB9 risk layout for execution. Older PB9
development configs remain stored and are shown as incompatible. They cannot
be edited, saved, queued, started or resumed in that layout. A disabled, stopped
Run instance does not block **Update PB9**; the update log names the instances
preserved unchanged. Removing them is not required. Before enabling an instance,
use a reviewed config in the current native schema and re-backtest it. PBGui does
not silently convert risk policy. Old result charts and metrics remain readable;
launching their old configuration is blocked.

The migration preview also covers retired EMA Anchor and Trailing Martingale
distance fields, even when the risk layout is already current.

To try an older PB9 backtest again, select **one** result in **Results** or
**Archive** and choose **Backtest**. For a saved backtest config, choose
**Migrate** in **Configs**. Review the risk and distance changes, then choose
**Open PB9 draft** to edit an unsaved copy. **Cancel** leaves the original
untouched. Neither action queues a job. If PB9 cannot translate conflicting
policies or legacy overrides, rebuild those settings in the current template.
Save under a new name and re-backtest. Changes to unstuck sizing and shared
loss memory can change the result.

Directional HSL and Unstuck settings are under `bot.<scope>.risk`. Portfolio HSL
is under `bot.portfolio.risk.hsl`. The shared realized-loss memory is configured
under `bot.portfolio.risk.loss_realization.memory_ema_span_minutes`. Its loss gate
has an explicit `enabled` switch and a separate `max_realized_drawdown_fraction`
in `[0, 1)`, required only when enabled. The old `unstuck.close_fraction` is removed.
These fields use the normal GUI controls and native parameter help.

GPU execution requires a policy supported by the installed PB9 native preflight.
In this revision, active Unstuck or the realized-loss gate requires CPU, including
scenario and coin overrides. PBGui rejects unsupported GPU requests before launch
or rental and never silently disables risk settings. A worker built for a different
PB9 source revision cannot run the job.

The existing reviewed PB8-to-PB9 converter uses the installed official converter
and must produce this current layout. It creates an unsaved draft; it does not
convert existing PB9 development configs. Update the separate PB9 runtime if the
editor reports that its native template is too old.

### Readiness and Market Data

**Use Market Data** opens the existing history builder in a separate tab with the requested exchanges, coins and warmup dates, preserving the open editor. The request also shows BTC reference candles required for cloud export, separately from trading coins. Review the existing build controls for each exchange; nothing is queued automatically. Market Data writes to its configured PBGui store, not an arbitrary custom editor source.


### Local process ownership

New Linux jobs remain correctly assigned after system-clock changes. If an older timestamp-only record or unreadable process metadata prevents safe verification, PBGui keeps the job visible and reserves its capacity. Stop, restart and deletion may report that ownership cannot be verified (HTTP 409). Do not delete ownership files to bypass this protection; retain the exact queue filename and inspect the process evidence. Already running legacy jobs are not retroactively upgraded to kernel proof.

## Compare live accounts with backtests

Select one or more rows in **Results**, open **Compare** and choose up to six Dashboard accounts under **Live account**. Remove an account with **×**. Removing the last account restores balance and equity traces. Reloading the same comparison retains the selection and scaling. Changing the backtests or their order clears the live accounts. AI migrations open with balance and equity only.

Click a row to toggle its selection. Click an icon in **Actions** to bring the corresponding details into view below the comparison. Click the same icon again to close the details. The name search and **Select All** work across the filtered list, including rows outside the visible area.

The chart shows each backtest’s full daily balance history and the available live history within that range, excluding the unfinished live day. Only the table and daily differences use shared UTC closes. **Normalize to first backtest** aligns the curves at the first shared close. The table shows return, maximum drawdown across daily closes and geometric daily return. **Δ** measures the difference from the first live account in percentage points. Hover for each individual day's difference.

PBGui keeps the last balance reported by PBData per account and UTC hour. Returns compound realized income between observations. **Unexplained net** sums observed changes that booked income cannot explain. These may be deposits, withdrawals, transfers or missing records. A dash means no measurement was possible. **Estimated days** counts days with incomplete coverage. Before the first observation PBGui estimates balances backwards from the earliest available snapshot. Cash flows can distort those estimates. Turning normalization off shows raw balances including cash movements. Metrics remain adjusted. Drawdown excludes unrealized losses and intraday dips.

AI result reruns can inspect the native readiness report for the target exchange and dates with `get_pb9_backtest_readiness`. It includes the download interval with warmup and BTC reference candles separately from trading coins. Download missing data through a reviewed Market Data proposal, then repeat the readiness check. A completed Bybit/Binance download updates the existing inventory immediately; another exchange’s BTC history does not establish readiness for this venue. Shortening the test period requires confirmation.

For AI-created local jobs, `get_pb9_backtest_job` without arguments recovers this chat’s approved job IDs and current states. Starting the next job needs only its exact job ID: PBGui resolves the original queue approval on the server, even after another start approval or a restart. Shared CPU admission and the separate start approval remain in force.


An explicitly approved AI start waits durably for a shared CPU slot, even with global Autostart off. Only the exact reviewed job may start; other queued jobs remain untouched. Stop cancels a waiting start. API restart reconstructs it. Changed inputs and runtime failures require intervention rather than automatic retries. Readiness for independent exchange comparisons checks every exchange separately, including its warmup, BTC reference and gaps. Exact completed job status exposes that job’s result resources even when its generated name differs from the source.

### Bounded curve and AI evidence reads

PB9 display curves retain endpoints, drawdown peak/trough pairs and bucket extrema within their row budget; they are still sampled. Native results remain unchanged. AI projections label their limits. For exact fill evidence the AI can request a native UTC window of at most seven days, with exclusive end and lossless pagination. All pages from offset zero and no scan limit are required before claiming complete window evidence. Sparse full-run fills do not establish complete counts or minute-level causes. Candle analysis reports explicit UTC timestamp_ms and missing minutes.

AI readiness reports configured-source UTC bounds separately from missing coins. A suggested earliest_ready_start_date is verified by native preflight including warmup and all required pairs; bounds alone do not prove gaps or remote inception. The requested period remains unchanged until the user agrees.
