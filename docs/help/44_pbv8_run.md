# PBv8 Run

## AI Migration

**Backtest exchanges** lets you select multiple exchanges. With no explicit selection, Run uses the account exchange and Results uses the selected result. Each selected exchange gets a fresh original and every variant over its own full local history. Two exchanges and ten variants mean up to 22 backtests under one approval. A variant only ranks after all comparisons finish. The lowest average matching score wins, with equal weight per exchange. Chat shows that same winner against each original. Saved configs use the first selected exchange for backtest settings. The live account stays unchanged.

Choose **✨ AI** on a bot in **Run**. PB7 can target PB8 or PB9. PB8 can target PB9. PB7 uses the official PB8 converter first. Resolve any manual review items such as HSL before continuing. Choose a standalone source with one exchange and no coin overrides. Run tests the original strategy and all variants over the same full local 1m history, from the earliest to the latest available day across active coins. By default, Results uses the selected backtest as the reference. The chat compares final equity, returns, maximum drawdown and HSL triggers side by side. A dash means unavailable. **Backtest + Create Run** creates the closest saved variant as a disabled instance for the same account. Existing instances stay unchanged.

Select the model in PBGui AI first. You can edit the migration settings while PBGui checks the model in the background. Once the check succeeds, click **Review in AI chat** to open a new chat. One approval covers one PB8 validation test or up to 20 PB9 variants per exchange and up to three new configs. Claude Agent can refine PB9 variants between rounds. Other providers default to one variant. Trailing grid sources also support automatic interpolation without Claude. A variant with unusable equity or too few matching days on any exchange cannot win. Other valid variants remain eligible. A study expires after seven days without progress. Fresh backtests use the configured fee overrides or exchange defaults. Only comparisons with a stored PB7 result infer fees from its fills. Unattended testing requires autostart in each participating local queue. The chat shows equity indexed to 100 and the closest match. Search for `_AI_` in the target version’s Results.

When switching an account from PB7 to PB8, a verified Cluster stop supersedes older enabled PB7 metadata left on remote hosts. An existing PB7 process still blocks PB8 until it has stopped. Missing, inconsistent, conflicted or older Cluster state cannot bypass account protection. Runtime warnings use the Rust package selected by the installed runtime, so a newer duplicate module does not incorrectly trigger **Update PB8**.

Saving confirms the locally persisted configuration and cluster operation before SSH activation completes. Activation pending means the target has not yet acknowledged activation; PBCluster can recover delivery after an API restart. Local PB8 config checks reuse the managed helper process.

Backup-retention responses preserve values typed while loading. Pending Delete and forced-mode actions cannot close a later dialog. Dynamic Ignore previews refresh when tags change.

If an existing instance configuration cannot be loaded, the editor reports the error and disables Save. Reload the editor after resolving the load error.

PBv8 Run manages Passivbot V8 live instances. PB7 and PB8 Run use the same editor template; a version adapter maps the visible controls to the correct config paths and API contracts.

## Parameter tooltips

Hover a parameter label to read the original explanation from the installed Passivbot documentation. The tooltip names its local source file; long descriptions can be scrolled by moving the pointer into the tooltip. The same parameter uses the same explanation in Run, Backtest, and Optimize, including nested bounds and optimizer overrides. Documentation is loaded locally without an internet request or a working Rust extension. PBGui-specific controls retain their own input hints; generic runtime placeholders are suppressed when upstream has no matching description.


## PB8 schema 8.4 settings

The Long/Short JSON fields follow the installed PB8 schema. Trailing Martingale price EMA spans now use `strategy.trailing_martingale.entry.ema_span_0` and `ema_span_1` on each side; independent auto-unstuck spans use `unstuck.ema_span_0` and `ema_span_1`. PB8 migrates older configurations and their overrides before saving.

`live.risk_input_max_attempts` is available under **Additional Parameters** when supplied by the installed runtime (default: 10). It limits failed risk-input recovery attempts per recovery episode. Exhaustion stops the bot without entering its full restart loop; successful recovery resumes normal trading. This setting does not change the HSL thresholds.


Before PB8 8.6 only: In **Advanced Settings → Modes & Policies**, `live.hsl_engine` selects `legacy` (default) or the experimental `revised` HSL engine. It is a startup-only selector: use `revised` only with an engine-compatible configuration and an updated PB8 runtime on the target host. `live.hsl_unavailable_grace_seconds` sets the continuous signal-unavailability period for the legacy HSL emergency loss evaluation (default 120 seconds; 0 means immediate evaluation). These controls appear when the installed PB8 runtime reports the corresponding parameters.

## Run List

Delete and the **P**, **G**, **T**, and **N** confirmations can be cancelled with **Escape**, **Cancel**, or **Close** without sending a delete or forced-mode request. Clicking the backdrop does not close them. The confirmation initially focuses its action button and returns focus to the triggering action on close. After a backdrop or message click, **Tab** returns to the first dialog control and **Shift+Tab** to the last; keyboard navigation cannot reach the page behind the confirmation. Repeated triggers are ignored while a confirmation or its request is pending; a late response cannot close a newer dialog.

Open **PBv8 -> Run** to view configs stored below `data/run_v8`. PB7 and PB8 use the same responsive Run-list layout with sidebar search and status filters. The table shows the active PB8 strategy, exchange user, target host, config and running versions, exposure summary, confirmed running hosts, note, and PBCluster desired state. Strategy is sortable and included in list search.

The main **Status** column combines published desired state with exact PB8 process observations reported by the local runner and remote monitors:

- **synced** means the exact assigned PB8 process is running with the current config version.
- **outdated**, **sync needed**, and **stop needed** identify a confirmed runtime/config mismatch requiring reconciliation.
- **blocked** reports an actionable Cluster gate or PB8 runtime failure. Only when PBRun reports that the validated PB8 runtime is not ready, the Run list shows an **Open VPS Manager -> Update PB8** warning for the affected host. Cluster gates and ordinary process-exit failures do not show this update prompt. PBRun retries after the validated update completes.
- **PB8 update required** means the local master cannot load any PB8 config because its own PB8 runtime failed readiness validation. The persistent banner and Status cell show the exact safe runtime reason and link directly to **VPS Manager -> Update PB8**. A failure in only one config remains **config error** and shows that config's own loader reason instead of incorrectly requesting a runtime update.
- **collecting** means no exact process observation is available yet; PBGui does not guess that the bot is stopped.
- **disabled** means the desired target is disabled and no running process was reported.
- **conflicted** means concurrent cluster operations require resolution.

The separate **Desired** column remains the published Cluster request. The authenticated WebSocket refreshes both views and stale REST responses cannot overwrite newer socket state.

The row actions **P**, **G**, and **T** set global `panic`, `graceful_stop`, or `tp_only` for both long and short PB8 positions after explicit confirmation. Status shows the configured global mode separately from process synchronization. When either side is forced, **N** clears both global modes through a version-bound confirmation; new entries may resume only after the target applies the published config. Disabled sides stay disabled, per-coin and HSL overrides remain unchanged, and completed Panic closes cannot be undone. Each action uses the normal PB8 bundle pipeline: it creates a complete backup, increments the config version, validates the config and sparse overrides through PB8, publishes the Cluster operation, and attempts immediate target activation. The editor losslessly maps PB8's canonical forced-mode values to its visible selectors and back.

## Create Or Edit

The editor provides the same workflow as PBv7 Run:

- **User**, **Enabled on**, **Config version**, and **Note** manage deployment identity and PBGui metadata. As in PB7, the selected User is also the instance name; PBGui rejects a second live instance or a custom name for the same exchange user.
- **strategy_kind** is populated from metadata reported by the installed PB8 runtime and appears at the beginning of **Bot Configuration**. Changing it immediately replaces the active `bot.long.strategy` and `bot.short.strategy` keys, restores previously edited values when switching back, or loads runtime defaults for a strategy not yet configured. The synchronization is bidirectional: entering one supported strategy key in either Long or Short JSON also updates `strategy_kind` and switches the other side. Runtime-default strategy blocks are highlighted in red as **review** until their values are edited.
- The normal controls retain the familiar PB7 order from User and Enabled on through execution flags.
- Approved and ignored lists use PB8's official market resolver. Normal markets stay short, while real collisions such as `CAT` and `1000CAT` are shown with short labels but stored with PB8's exact exchange-qualified identifier. Imported exact native IDs, CCXT symbols, and namespaced identifiers remain unchanged; invalid or ambiguous values stay visible for correction.
- **Apply Filters** is an explicit sidebar action rather than a one-shot checkbox. Coin filters still use PBGui CoinData policy, but project every resolved result onto PB8's collision-safe market catalog instead of replacing exact identifiers; unavailable entries are reported and skipped while valid lists are retained.
- **Apply Filters** checks `minimum_coin_age_days` as of today. Zero disables this check. A market needs a known listing date or enough verified candle history. Younger and unverified markets go to Ignored.
- `dynamic_ignore` is shown disabled as a PB7-only runtime feature. PB8's supervisor does not watch PB7 dynamic list files, so PB8 Run uses the explicit lists written by Apply Filters instead of persisting a non-functional flag.
- **Coin Overrides** supports inline and sparse-file overrides. Exact PB8 market keys remain distinct, and referenced override files are saved together with the config as one exact bundle.
- Coin Override choices come from PB8's official policy for the active `strategy_kind` and `hsl_signal_mode`. HSL fields are offered only in `coin` mode. Explicit `false`, zero, and default values remain sparse overrides; `null` is accepted only for `entry_cooldown.max_duration_minutes`; omission means inheritance. Save validates inline and referenced files through PB8's runtime override parser.
- Long and short exposure and position controls map to `bot.<side>.risk`; the complete nested side configs remain editable as JSON.
- The normal and **Advanced Settings** sections expose every live, logging, and monitoring parameter reported by the installed PB8 runtime. PB8-only fee, order-churn, WebSocket-forager, startup, logging, and monitor controls are hidden automatically when an older runtime does not provide them.
- Backtest handoffs normalize legacy null-like directory values such as `None` to PB8's canonical `logging.dir = logs` and `monitor.root_dir = monitor` defaults, so newly created live instances do not write into accidental `None` directories.
- **Advanced Settings** includes PB8's `coin`, `pside`, and `unified` `hsl_signal_mode` choices; the installed template's default is retained when the editor is opened and saved.
- Structured controls, Long/Short JSON, and Raw JSON synchronize in both directions. Numeric zeroes, nullable auto values, unknown runtime fields, and unknown nested or top-level JSON are preserved rather than replaced by editor defaults.
- **Additional Parameters** is reserved for newly introduced runtime live fields that do not yet have dedicated controls. They remain editable and are preserved on save.
- PB8.1 has dedicated controls for WebSocket forager candles, `exchange_symbol_unavailable_cooldown_hours`, the four order-replacement churn-gate values, and Expert/Diagnostic `startup_phase_budgets`. Startup budgets affect reporting only and do not gate trading. Opening a v8.0 config normalizes these fields in memory through PB8; the source changes only after an explicit save.
- **Raw JSON** remains synchronized with the structured controls and preserves unknown top-level and nested fields.

Import, Copy, Backtest handoff, **Strategy Explorer**, live logs, and Raw JSON editing are available from the same sidebar workflow. PBGui AI may invoke the page-advertised `show_log` action for an exact active bot from the Run list or another page; PBGui keeps the action pending while it navigates through the bot editor and then reuses the sidebar's existing live-log function. For an active PB8 bot, **Restart** uses a dedicated authenticated backend action based on the persisted host assignment; PBRun then relaunches the desired instance while the existing log stream remains attached. For stopped or migrated PB8 bots, the log panel resolves the last observed host and config version, tries that host through the existing authenticated log streamer, and falls back to captured backup logs. No raw backup path is sent to the browser; the shared viewer uses an allowlisted PB8 backup identifier. Strategy Explorer receives the current unsaved PB8 config and every referenced sparse override through an authenticated opaque draft. The Import dialog provides searchable User suggestions and rejects names outside the configured exchange-user catalog. **Balance Calculator** opens the shared calculator with the current unsaved config, while **Calc Balance** calculates and can apply the recommended `balance_override` inline. Browser requests use the HttpOnly PBGui session cookie; no session token is rendered into the editor.

When a new Backtest/Archive handoff draft selects a user that already has a PB8 Run config, Save loads the authoritative current version and asks before replacing it. Confirmation backs up the existing bundle, increments from that current version, and syncs the selected `enabled_on` target; cancellation leaves the existing instance unchanged.

Every save runs through the installed PB8 prepare/save pipeline. PBGui validates the editor's expected version, atomically replaces the complete config-and-override directory under a cross-process lock, publishes an immutable manifest, and appends an explicit `UPSERT_PB8_CONFIG` operation. A running remote assignment is sent directly to its target in one Cluster bundle with a three-second transport limit; PBCluster remains the durable retry path if that fast activation cannot complete. PBRun polls PB8 desired state and config signatures every second so successful materialization is reconciled immediately. If operation publication or local placement fails, the previous local bundle is retained or restored.

## Backups

PBv8 Run uses the same **Backups** workflow as PBv7. Before an existing instance is overwritten or deleted, PBGui stores the complete previous bundle under `data/backup/v8`: `config.json`, every referenced sparse override file, and any available supervisor or PB8 runtime log. The retention setting controls how many versions are kept per instance.

**Load in editor** creates a short-lived draft for review and normal saving. **Rollback** is available for an existing instance and requires the bot to be verifiably stopped locally and on every relevant remote host. It backs up the current bundle, restores the selected `config.json` and all referenced sparse overrides, publishes a new monotonic Cluster version, and keeps the restored instance disabled. Missing, stale, or ambiguous runtime observations reject the rollback with HTTP 409 instead of guessing. Deleting a backup affects only that immutable backup bundle.

PBRun supervises PB7 and PB8 through the same controller service. Restarting that controller does not stop already running bots; after startup it adopts matching processes again. Explicit disable, move, delete, runtime-profile changes, and Cluster tombstones still stop the affected bot.

## Eligible Hosts

The target list is fail-closed. A host appears only when one of these sources confirms PB8 capability and its reported `pb8_config_schema` is at least as new as the current config's `config_version`:

- The local `pb8_runtime_status` is ready.
- VPS Manager records runtime profile `pb8` or `pb7_pb8` and a successful setup.
- An unmanaged remote host reports a fresh `pb8ready` value through host metadata.

PB7-only, not-ready, stale, schema-incompatible, and unknown new targets are rejected with HTTP 409. For example, a `v8.1.0` config cannot target a host that reports only schema `v8.0.0`; update PB8 on that host first. An unchanged unknown target from an older saved config may remain selectable so the config can be edited without forcing an unsafe move; it cannot be selected for a new deployment.

## Cluster Rollout

PB8 live operations use a separate Cluster protocol namespace so older nodes can never interpret them as PB7 configs. Before the first PB8 save or delete, update every active Cluster state replica to a PBGui version that advertises `pb8_instances_v1` and wait for a fresh successful Cluster Sync pass. Until then, the API rejects PB8 publication with HTTP 409.

## Delete

Stop the instance before deleting. PBGui checks its exact local process even when it is disabled, reassigned, or cannot currently start. Relevant remote hosts must provide an explicit stopped observation from one snapshot generation no older than 90 seconds. Missing, stale, unstamped or inconsistent observations return HTTP 409 before backup, tombstone or directory removal. Fresh monitor diagnostics cannot make an older instance list current; wait for the next complete instance snapshot. After upgrading, the monitor service must load the new collector code before remote deletion can use these observations.

Delete publishes `DELETE_PB8_INSTANCE` before removing the local bundle. PB8 tombstones are separate from PB7 tombstones, so equal PB7 and PB8 instance names do not affect each other. Cluster Sync and PBRun consume the tombstone to stop and remove the PB8 deployment.

JSON Import asks for confirmation before replacing the current editor values, including unsaved changes. Cancel keeps the editor draft and import text intact.

When saving is blocked by Cluster readiness, the message distinguishes a failed connection, stale sync status, a missing handshake, and explicitly unsupported PB8 replication. Only an explicit lack of support calls for a PBGui update on the named replica. Automatic Cluster sync refreshes readiness; saving remains blocked until it is confirmed.

The Run list updates automatically via its authenticated WebSocket; there is no manual Refresh button in the sidebar. Search and status filters remain selected during updates.

Search text, status filter, and the selected sort column/direction are restored after a browser reload in the same tab, separately for PB7 and PB8. Reload still loads current instance data. Only non-secret navigation state is stored in session storage; when browser storage is unavailable, filtering and sorting remain usable without reload restoration.

## PB8 8.6: HSL and adaptive entry cooldown

Listing a saved legacy HSL config does not repeatedly log an expected native migration rejection. The source remains unchanged; migration through the editor and re-backtesting are still required before use with a runtime that rejects the old schema. Unexpected validation failures remain visible in the logs.

Opening a saved pre-8.6 HSL config automatically creates an unsaved draft using the installed PB8 migration tool. The existing Long/Short JSON editors mark changed HSL lines. Raw JSON marks all compatibility changes by their exact parameter paths, including cooldown/EMA moves, added defaults and optimizer changes; removed parameters mark their surviving parent line. Corresponding structured GUI fields have an amber outline. These marks remain while editing and clear after a successful save. Removed HSL fields appear with their exact old values directly below the corresponding JSON editor; they are read-only and are not saved back into the config. Unchanged fields remain unmarked. Existing valid restart choices are preserved. An active `threshold` policy needs `always` or `never`, selected directly in the editor. Missing unified portfolio values remain blank for explicit entry. Only **Save** validates and writes the draft. HSL behavior changed: re-backtest before live use. Invalid optimizer or override references still require correction.

In `unified` mode, author and review the portfolio policy in `bot.hsl` in **Raw JSON**. PBGui does not automatically promote a side policy. Its required fields are `enabled`, `red_threshold`, `ema_span_minutes`, `cooldown_minutes_after_red`, `restart_after_red_policy` (`always` or `never`) and `panic_close_order_type` (`limit` or `market`). Coin and pside modes use `bot.long.hsl` and `bot.short.hsl`. Retired engine/recovery controls are hidden when absent from the installed runtime.

HSL, entry cooldown and Forager parameters are edited in the existing Long/Short JSON editors. Adaptive cooldown uses `entry_cooldown.base_duration_minutes`, `min_duration_minutes`, optional `max_duration_minutes`, and `weights_minutes.exposure_ratio` / `adverse_directionality`. Use JSON `null` for an unlimited maximum; enabling either weight requires a finite maximum. Forager adds `score_weights.unilateralness` and `unilateralness_ema_span_1m`; a zero weight disables its score contribution. Supported cooldown leaves are also available as typed sparse Coin Overrides. Optimizer bounds come from the installed runtime; PBGui no longer adds retired no-restart threshold fields to current metadata.

PB8 log access resolves current and historical host assignment independently of editor initialization and native config migration. Older flattened Forager weight selectors in migration drafts are converted to their native dotted paths; fixed selections are preserved until you explicitly save.
