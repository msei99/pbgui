# PBv9 Optimize

In **Queue**, open **GPU Performance Comparison** above the GPU cards. Use the star to compare matching PB9 runs against a reference. See the Vast.ai GPU queue guide for costs, block history, PB9 events and throughput variation.

AI config reads can use the same official converter automatically in a validated working copy. The original stays unchanged; migration changes and warnings accompany the read and any new AI Loop proposal. Required explicit policy choices still go through **Migrate**, and execution keeps its existing approvals.


## Release migration and GPU results

For AI Loop order-size ceilings, include the exact numeric statements in the original request, e.g. `base_qty_fraction <= 0.10; entry_qty_exposure_coefficient <= 0.75`. The proposal exposes `protected_search_constraints`. Native EMA Anchor seeds, bounds, runtime pins and all coin/scenario overrides are checked before work. Starting bounds can expand within the reviewed ceilings; boundary diagnostics never request crossing them. This does not convert parameter fractions into account-margin limits, nor fix qualitative preferences automatically.

Use **Migrate** on a saved older PB9 config, or **V9** on a PB8 config/Pareto
record, to preview the official converter without changing the original.
An active old realized-loss gate may require an explicit EMA memory span and
acknowledgement. Review the report before opening the unsaved draft. Re-backtest
the converted strategy and start a fresh optimization; old checkpoints and
fitness do not carry across the additive-distance formula change.

PB9 delegates optimization to the native backend. GPU results are authoritative
for scoring and selection; native partial scenario screening remains available.
Independent CPU finalist verification remains useful, and AI Loops retain their
native CPU validation. An image/source mismatch blocks cloud admission before
credentials or rental creation. Existing rentals retain their saved image.


PB9 stagnation defaults are **32,768 completed candidates minimum**, **32,768 further candidates of patience**, and **0.2% relative hypervolume improvement**. They apply to new local and Vast starts, including AI proposals, when no explicit job settings are supplied. PB8 keeps its separate defaults. Rental budgets and deadlines still apply. Existing jobs and accepted approvals retain their frozen settings; no stopped run restarts automatically.

The exchange picker lists all historical-data venues supported by the installed PB9 connectors and CCXT. Template exchanges are the initial selection, not the available choices; Suite Mode and coin sources use the same catalog.

Coin selection and Apply Filters share PB8's market-catalog and filter logic,
using the native PB9 resolver. Normal coins appear once by name. Exact market
IDs remain available for ambiguous markets and existing exact selections.

**Apply Filters** checks `minimum_coin_age_days` as of the base end date (UTC), capped at today. Zero disables this check. A market needs a known listing date or enough verified candle history. Younger and unverified markets go to Ignored. A coin qualifies if it passes all filters on at least one selected exchange. Long and Short use their own effective thresholds.

The shared coin search matches names and native contracts, not exchange prefixes
or display qualifiers: `hype` finds HYPE/HYPER rather than STX on Hyperliquid.
Full identifiers such as `hyperliquid::19` remain searchable and are preserved
when selected.

Open **PBv9 → Optimize**. Configs, Queue, Results and Paretos use the same page,
controls and engine as PBv8, with a separate native PB9 runtime and data namespace.

Configs load before native metadata, queue and result inspection. While the first
list request is pending, the page shows a loading state instead of zero configs.
Backtest counts update separately without delaying the config rows.

## Editor and native policy

New GPU/Vast AI Loops with wholly automatic population, batch, search cohort and
dispatch budget use PB9's native **Max** tuning rather than the conservative
template fallback. Native hardware sizing and matching calibration profiles
remain responsible for the actual values. Explicit numeric resource settings
and Off/Refresh choices are retained; the AI cannot change the resolved policy
between rounds. Saved source configurations are not rewritten.
Local reference backtests retain their authored data-access policy. PB9 cloud
export freezes only the worker's private candle bundle offline; GPU handover
does not require changing the local reference to offline.

Native config rejections in AI Loop proposals use the shared decision-correction
dialog. The proposed values must still pass PB9 validation; runtime, transport
and source-identity failures remain operational errors.

For single-direction AI Loop Suite runs, the private execution config uses the
same approved and ignored coin lists on both sides, as required by native PB9.
The inactive side remains disabled with zero position capacity and exposure;
this does not enable opposite-direction trading or change the saved config.

Policy labels and checkboxes follow the PB8 layout. Dotted-underlined labels open
field help on hover or keyboard focus, including the installed PB9 documentation
source and the field's canonical path. Directional overrides identify their shared
`bot.global` default; side activation remains explicit. If the installed PB9
documentation has no description, the tooltip says so rather than borrowing an
unrelated setting's explanation.

Use New Config or import a native PB9 optimizer config. The shared editor contains
Market & Universe, Scoring, Limits, Bounds & Overrides, backend settings and Raw
JSON. PB9 additionally has shared **Global** and **Portfolio** bounds. Policy
controls use native field names. Inherited side values remain inherited until
edited; viewing a config does not pin every displayed default.

Global bounds apply to sides that inherit the corresponding setting. The Long
and Short lists show explicit ranges for each side, so the lists can differ.
Open **Policy settings** to edit policy or open **Global bounds** and **Portfolio
bounds** to edit the corresponding ranges. Use **Search global bounds** to find
a slider by its parameter name. Filtering only changes which sliders are shown.
PB9 sliders leave room beyond the current range and expand their scale after
each drag, so you can increase TWE and other ranges with the mouse. The scale
stays stable while dragging and respects native field limits.
You can also click a numeric endpoint above a slider to type a value outside its displayed
range. The slider expands to include valid entries; only the native field's
limits apply. In particular, the template's fixed TWE range `[1.5, 1.5]` is not
a maximum of 1.5. Negative TWE values are invalid.
**Portfolio policy (account-wide)** and **Shared defaults (Long and Short)**
appear above the two directional policy cards. Use **Add bound** under Global or
Portfolio or **Add override** under Long or Short to choose eligible native
parameters, including parameters absent from the starter config. A directional
override starts with the global range when one is configured. **Remove**
deletes the selected range. In the native HSL scope selector, **portfolio**
makes the four portfolio HSL bounds available. Remove any configured
directional or global HSL ranges when switching to that scope.
An explicitly pinned side value with no side range stays fixed. Changing
strategy can populate shared ranges when a shared strategy search is already
configured. Existing side ranges remain scoped to their own side and strategy.

**Long overrides** and **Short overrides** at the top of the directional policy
cards list the values a side sets itself. **Reset** removes that side value, so
the side inherits the shared default again (or the native default for side-only
settings such as `enabled`). Side JSON and policy fields stay synchronized; the
most recent edit of a value wins.

A **fixed** bound keeps its current config value, not a value from the slider
range. The value used appears below the checkbox as `uses: …`. To freeze a
different value, change the config value or set the bound's minimum and maximum
to that value. Numeric policy values that cannot be optimized, for example
`forager.score_hysteresis_margin` and the portfolio warmup and market-order
settings, are regular fields in the policy cards.

PB9 metrics have their native names and units. CAGR is not PB8 ADG. Review goals
and thresholds before comparing generations. Scenario presets select native PB9
objectives and limits. Like PB8, **Additional Parameters** lists entries from
the config's `optimize` section that have no dedicated control, including new
fields from the installed Passivbot template. Edit values directly in the list
and use the normal **Save** action.

The native template's `scenario: null` scoring and limit entries are valid with
Suite Mode off and remain unchanged when saved. Named scenarios require Suite
Mode and a matching scenario label.

In Suite scenarios, `coins` and `ignored_coins` can be a coin list, a text value
(for example a coin-list file) or separate Long/Short selections. The editor
keeps the saved form. Use the selector next to each field to change the form.
**Inherit (base config)** removes the override. An empty list, empty text or
empty side is saved as an explicit empty override, so it differs from Inherit.
With Long/Short, set a side to **Not set** to omit it.

### Scenario Generator

Suite Mode uses the shared window editor, titled **PB9 Scenario Editor**. While
Suite Mode is off, stored example scenarios are inactive and are not drawn as
training windows. Their definitions remain unchanged, including when opening
an archived result. **Generate windows** only creates a preview; **Check & Apply
windows** enables Suite Mode and replaces its scenarios with that plan.

New previews use 90-day windows with a 90-day stride, so windows do not overlap.
**Stride days** is the distance between consecutive window starts. Overlapping
**Rolling Windows** require **Allow overlapping training windows (Rolling
Windows only)**; the editor then reports how many days consecutive windows
share. **Windows + Holdouts** keeps stride at least equal to window length;
**Sweep Cycles** additionally includes cooldown days. Old 90/30 settings are
raised to 90/90 when overlap is not enabled. Existing visual windows change
only when you generate a new preview, and Save/Queue remain separate actions.

Use **Distribution** to place windows across the complete date range:

- **End aligned (fixed stride)** retains the existing layout with Holdouts last.
- **Evenly spaced (keep length)** preserves Window days, using equally sized
  gaps (rounding by one day). A single window is centered. Reduce length/count
  if the requested non-overlapping windows do not fit.
- **Full range (equal windows)** covers every day exactly once. Training and
  Holdout counts determine window lengths, differing by at most one day.
  Window days and Stride days are calculated automatically.

**Holdout placement → At end (default)** places all Holdouts after all training
windows in every layout. With four training windows and one Holdout, the Holdout
is the fifth window, including in Full range. **Distributed** is an explicit
alternative for even spacing and full-range layouts and is not chronological
walk-forward validation. Holdouts remain excluded from optimization. Sweep Cycles remains sequential.
Choose the distribution, then **Generate windows** and inspect the preview
before **Check & Apply windows**. The layout survives Apply and reload.

## Metric reference

This reference covers the current **27 native selectors**: 26 quantities, with
separate Long/Short selectors for position utilization. The picker dynamically
reads the installed PB9 catalog. These explanations follow that installation's
`docs/metrics.md` and Rust core metric catalog; older results can use a different
definition version.

### Units, objectives and limits

- **Strategy equity** includes initial trading capital, realized trading PnL,
  fees/rebates and unrealized trading PnL. Direct collateral appreciation is
  excluded. With USD-only collateral it equals the reported USD equity.
- **Fraction** uses scale one: `0.05` means 5%, and `1` means 100%.
  **Ratio** is dimensionless. Durations use the hours/days named by the selector.
  Annualization uses 365.25 calendar days.
- **Maximize/minimize** below recommends an objective direction; **upper/lower
  bound** recommends a limit. PB9 permits explicit objective directions and both
  limit directions for every numeric metric. Adding objectives changes the
  optimization and Pareto front. Risk-only goals can favor inactivity: combine
  them with suitable growth or activity requirements.
- **Goal** and **Reducer** differ. For Ulcer, `goal: min` with `reducer: max`
  minimizes the worst source/scenario value. Mean, min, max, std and median are
  aggregation choices, not additional metric names. A named-scenario objective
  selects that scenario instead of a suite aggregate.

### Growth and risk-adjusted performance

| Metric | Meaning | Unit | Typical use |
| --- | --- | --- | --- |
| `cagr_fraction_strategy_equity` | Compounded annual growth over the actual evaluated period: `(end / start)^(365.25 / days) - 1`. | Fraction (annualized) | Maximize growth. |
| `cagr_fraction_strategy_equity_ew` | Annualized log growth with exponential recency weighting; recent intervals count more. | Fraction (annualized) | Maximize recent-weighted growth. |
| `drawdown_max_fraction_strategy_equity` | Largest decline from the running equity high. | Fraction | Upper bound on maximum drawdown. |
| `ulcer_index_fraction_strategy_equity` | Root mean square (RMS) of drawdowns; captures depth and time underwater. | Fraction | Minimize persistent/deep drawdowns. |
| `pain_index_fraction_strategy_equity` | Mean drawdown over all observations, including flat periods and zero drawdowns. | Fraction | Minimize average drawdown burden. |
| `volatility_annual_fraction_strategy_equity` | Sample standard deviation of daily equity returns, annualized. | Fraction (annualized) | Upper bound on return variability. |
| `sharpe_ratio_strategy_equity` | Mean daily return divided by sample standard deviation, scaled by `sqrt(365.25)`. | Ratio | Maximize return relative to total variability. |
| `sortino_ratio_strategy_equity` | Mean daily return relative to downside deviation, scaled by `sqrt(365.25)`. | Ratio | Maximize return relative to negative-return variability. |
| `omega_ratio_strategy_equity` | Sum of positive daily returns divided by the magnitude of negative daily returns; not annualized. | Ratio | Maximize positive versus negative daily returns. |

Daily-return metrics use complete UTC daily-close returns. PB9 subtracts no
risk-free rate; Sortino and Omega use a zero-return cutoff. Sortino includes all
daily returns in its downside mean, with nonnegative returns contributing zero.
CAGR is not PB8 ADG. For CAGR EW, omitted `backtest.ew_half_life_days` defaults
to 360 days; explicit `null` uses the native 180-day fallback. There are no EW
Sharpe/Sortino/Omega or automatic USD/BTC copies of these metrics.

### Coverage, activity and holding time

| Metric | Meaning | Unit | Typical use |
| --- | --- | --- | --- |
| `backtest_completion_fraction` | Covered evaluation duration / intended duration, clipped to `[0, 1]`. | Fraction | Lower bound, commonly `1`, for full coverage. This does not exclude liquidation at the end. |
| `fills_gap_max_days` | Longest portfolio-wide no-fill gap, including evaluation boundaries. | Days | Upper bound on long inactive intervals. |
| `fills_gap_time_weighted_mean_hours` | Duration-weighted no-fill gap: `sum(gap_hours²) / sum(gap_hours)`. Long gaps weigh more. | Hours | Minimize prolonged inactivity. |
| `peak_recovery_max_days_strategy_equity` | Longest underwater episode until regaining the previous high; an unfinished episode ends at evaluation end. | Days | Upper bound on recovery time, or minimize it as an objective. |
| `position_held_max_days` | Longest coin/position-side open-to-flat episode, including still-open positions at evaluation end. | Days | Upper bound on maximum holding time. |
| `position_held_time_weighted_mean_hours` | Duration-weighted holding time: `sum(holding_hours²) / sum(holding_hours)`. Additions and partial closes do not restart the clock. | Hours | Minimize long holding episodes. |
| `gross_turnover_ratio_per_day` | Entry and exit notionals divided by account balance immediately before each fill, then divided by elapsed days. | Per day | Maximize only when turnover is desired, or set an activity bound. |

Without fills, both gap metrics equal the actual evaluated duration in their
respective units. Without positive-duration holding episodes, both holding
metrics are zero. An unfinished recovery is not proof of eventual recovery.
Turnover counts both entries and exits and includes inactive days: `0.5` means
half an account balance of gross traded notional per day at unchanged balance.
More turnover is not inherently better.

### Exposure and profit composition

| Metric | Meaning | Unit | Typical use |
| --- | --- | --- | --- |
| `gross_exposure_rms_ratio_strategy_equity` | RMS of total absolute marked position notional / strategy equity. Long and Short add. | Ratio | Minimize sustained gross exposure. |
| `gross_exposure_max_ratio_strategy_equity` | Maximum of that gross-exposure-to-equity ratio. | Ratio | Upper bound on peak exposure. |
| `position_exposure_utilization_rms_ratio_long` | RMS Long utilization relative to nominal position/side WEL/TWEL budgets, excluding excess allowance. | Ratio | Minimize or bound Long budget utilization. |
| `position_exposure_utilization_rms_ratio_short` | The same budget-relative utilization for Short positions. | Ratio | Minimize or bound Short budget utilization. |
| `loss_profit_ratio` | Negative net realized fill cashflow magnitude / positive net realized fill cashflows, including fees/rebates; excludes unrealized PnL. | Ratio | Minimize realized loss relative to profit. Above `1` means net realized loss. |
| `short_net_profit_contribution_fraction` | Net Short strategy profit / positive combined Long+Short strategy profit, including unrealized PnL changes and trading costs. | Fraction | Lower/upper bounds for the desired directional profit mix. |

Position utilization measures budget use, not absolute gross exposure. Short
contribution requires positive combined net profit. It can be negative or above
`1` if one side loses; it is not clipped to 0–100%. Bounds `0.1`–`0.9` require
each side to contribute at least 10% of positive combined net profit.

### HSL behavior and losses

| Metric | Meaning | Unit | Typical use |
| --- | --- | --- | --- |
| `hsl_panic_episode_loss_max_fraction` | Largest executed HSL episode loss / balance before its first HSL fill. | Fraction | Upper bound on a single HSL episode loss. |
| `hsl_panic_episode_loss_mean_fraction` | Mean of those episode loss fractions, including zero-loss executed episodes. | Fraction | Upper bound on average HSL episode loss. |
| `hsl_execution_episode_count` | HSL episodes with at least one fill from an order generated by that episode; multiple fills in one episode count once. | Count | Lower bound such as `1` when a window must exercise HSL execution. |
| `hsl_triggers_per_year` | Observed HSL trigger count annualized to 365.25 days. | Per year | Bound the frequency of HSL triggers. |
| `hsl_red_time_fraction` | Union of observed RED time across enabled controllers / observed HSL time; includes enforced restart cooldown, excludes warmup. | Fraction | Upper bound on time under HSL RED conditions. |

A trigger without an executed HSL fill is not an execution episode. Episode
losses sum negative net fill cashflows; profitable fills do not offset them.
Unfinished executed episodes are included through evaluation end. Coin/position-
side RED time does not imply that the whole bot was inactive. Core definition
version 2 also counts fills attributable to an HSL order after the controller
recovers to GREEN; older results can use different semantics. More executions
or triggers are not inherently better.

### Availability and saved optimizer results

The optimizer computes selected objectives, enabled limits and necessary
validity facts. Its default profile therefore saves far fewer than 27 metrics.
A standalone backtest produces the core report. Adding objectives or active
limits affects optimization; it is not a display-only option.

Missing support, invalid inputs and undefined ratios are not zero. PB9 records
availability/status metadata. A selected objective or enabled limit requiring
an unavailable value can make the candidate infeasible. Some metrics need
one-minute observations or enough complete daily returns; check those
requirements when changing candle interval. Historical results retain their
original definition and evaluated period.

## Configuration prefilter

**Configuration prefilter** edits the native `optimize.prefilter` settings.
Use **Add check** to choose a metric, enable the rule, select Long and/or Short
and set optional minimum and maximum thresholds. An enabled rule requires at
least one threshold and the trailing_martingale strategy. **Remove check**
deletes a rule. With no enabled rules the prefilter is inactive.

Set probe assumptions using the numeric fields. Exposure fractions support
**Add exposure fraction** and **Remove fraction** and must contain 1–64 values
from zero up to 0.999, exclusive. The assumptions describe hypothetical
configuration probes. Save uses the same action as the rest of the editor.
Unedited inherited defaults remain inherited. Percentage thresholds use
fractions, so `0.10` means 10%.

**Run Settings** exposes the installed optimizer override switches,
including `mirror_short_from_long` and `couple_unstuck_ema_spans`.
`fine_tune_params` uses PB9 selectors such as `global.risk`, `long.forager`,
`*.strategy.close` or a leaf name such as `we_excess_allowance_fraction`.

The GPU backend uses the same `population_size` and Pymoo/NSGA settings as the
pymoo backend, so both sections stay visible. **Screening scenarios** lists the
Suite scenario labels. Check the scenarios for the partial GPU screening stage;
select none to disable partial screening. A saved label that no longer exists in
the Suite is marked `(not in Suite)` and must be unchecked before saving.

## Candles and execution

Before queueing CPU/GPU optimizers, PBGui checks the actual selected source, including local Queue Settings, against known native inception and warmup dates. A native download is rejected only when every trading pair of a required dataset is known to start too late. Partial coverage remains usable; reference-only BTC rows do not count as trading candidates. The error recommends a safe date; use **1st/All** to review the current draft. No candles are downloaded and dates are not silently changed. Unknown or temporarily unavailable inception metadata does not establish failure. Explicit candle sources retain PB9’s separate native source-admission policy.

Suite data preparation uses each scenario's coin policy, dates and exchanges. PBGui renews native optimizer bindings after applying those overrides; it does not rewrite the saved config or its search ranges.

PBGui Market Data is the default candle source and its path is shown in new drafts. Changing that queue setting
allows the config's own source. Candle files are referenced directly. Backtest and Optimize use the same persistent native cache under the configured
PB9 installation (`caches/`), like PB8. Downloads, coverage facts and prepared
data remain reusable across runs. PBGui candles stay in place.
OHLCV Readiness and 1st/All date lookup use the native PB9 tools. They do not
copy or preload candles; use **Market Data** to acquire missing history.
Offline mode requires complete local candles and public market metadata.

1st/All works directly on unsaved drafts and uses the latest valid editor inputs.
Coin pickers and side JSON stay synchronized; if you change the configuration
while a lookup is running, its older result is not applied.

Both date suggestions follow the installed native BTC collateral policy. With **btc_collateral_target_ratio = 0**, missing optional BTC reference history does not block USD-only trading-date suggestions. Native Suite overrides determine which datasets still require BTC. Required BTC references include native warmup and must reach the configured end date; the check uses catalog bounds or at most two boundary-day files per venue, with no downloads or full-history scan. Older runtimes without an explicit optional-reference policy retain the strict check. Trading-coin data and internal gaps still require OHLCV Readiness and native validation. **1st** retains the earliest-trading-market behavior; later-listed coins do not all need to exist at that date. PB8 lookup and cloud-export readiness requirements are unchanged.

Cloud editor validation runs one request at a time. Intermediate edits are superseded; **Save & Queue** shares an in-flight check of the same captured config or waits to check its latest captured config. PB9 cloud validation can wait up to 20 seconds for a native slot, with a bounded waiting queue and unchanged worker limits. Cancellation and a pending API restart stop waiting admission; dispatched save/queue operations are never retried automatically.

Save & Queue validates the native config and stores an immutable queue snapshot. PB9 Cloud Save & Queue uses this same combined request: identical native checks are reused only within that request, and the just-saved snapshot goes directly to the shared registered cloud preparation executor. It does not reload the named config or repeat separate browser validation/save/prepare calls. The queue shows **preparing** immediately after admission; candle checks, packaging and final worker compatibility still complete before any rental.
Editing a Vast.ai queue row opens the selected job's frozen config, iteration
limit, launch options and per-job stagnation settings with **Run on: Vast.ai**
and the GPU backend. A later same-name saved config is not substituted. Saved
Training/Holdout windows are retained. New jobs also retain their original GUI
metadata locally; that editor record is not uploaded to the worker. Older jobs
use their verified worker input and saved window/launch metadata. Missing or
invalid snapshots produce an error rather than defaults. The selected cloud job,
unsaved edits and the Queue return context survive browser reload.
For online jobs, metadata and candle acquisition happen at native launch, not
during an advisory exchange lookup while queueing. Offline jobs retain local
inception checks. Identical optimizer validation is reused only inside the
current request and only while its clean source and environment remain unchanged.

Save, Save & Queue, Autostart, CPU overrides, Pareto seeds and checkpoint resume
use the shared workflow. PB9 verifies source commit, schema and immutable inputs
before starting. Queueing, starting and resuming require a PB9 checkout without
local changes; saved results stay readable when the checkout has local changes.
**Services** shows the **PB9 Optimize Queue** controller, which you can stop and
start there like the PB8 queue. Restarting the API reconstructs its controllers while detached
optimizer jobs continue. Stop acts only on a verified owned process.

The queue's estimated coin candles per candidate uses PB9's resolved training
data plan and the shared candle-count calculation. It counts training windows
once, excluding Holdouts, warmup and iteration/population multipliers. Dynamic
coin selections or unresolved dates show **—** instead of a guessed count.

## Native launch options

These controls use the shared execution settings, without editing Raw JSON:

- **Run scenarios** selects a subset of Suite labels (`--scenarios`). No selection
  runs all configured scenarios. Labels update with Suite edits; removed labels
  must be corrected before saving or queueing.
- **Filter starting configs** applies the final limits to the saved metrics of
  starting artifacts (`--filter-starting-configs`); it does not recalculate them.
- **Maximum starting configs** limits the seed population
  (`--compress-starting-configs N`). Leave it empty for no compression.
  Filtering and compression require **seed_mode self or path**, not a fresh run
  or checkpoint resume. Metric filtering is useful for saved Pareto artifacts.
- **Preparation manifest** imports the completed JSON report produced by
  `passivbot download --for-optimize`, up to 4 MiB. A preparation plan is not a
  completed report. PBGui stores the report as a private, hash-addressed attachment under
  `data/opt_v9_manifests`; configs and browser drafts keep only its reference.
  Each queued job freezes the imported bytes independently and passes
  `--preparation-manifest` to PB9. PB9 verifies that its actual prepared inputs
  match the report before evaluation. This report is optional and does not
  replace the candle source or copy candle data. Use **Remove manifest** to
  stop requiring that report.

Only flags advertised by the installed PB9 CLI are accepted. Queue snapshots
retain the chosen options. Checkpoint Resume restores the scenario subset and
manifest from result-owned metadata; seed filtering/compression do not apply to
checkpoint continuation. Old jobs without these options retain their defaults.

## Results and archives

**Queue → Show results** filters Results by the saved config name, including native PB9 result envelopes. The filter survives browser reload. Timestamped result folders retain their original names; no result conversion is required.

The Pareto **Statistic** selector applies to the saved training-scenario values. PB9 may store only reducers used by its objectives or limits. When every scenario has a finite value, PBGui derives missing mean, minimum, maximum, median and population standard deviation for display, preserving stored statistics. Explicitly unavailable or incomplete values remain unknown; selected columns stay visible with a dash. For Drawdown, **mean** is the average across windows; select **max** to see the worst window. This does not change optimizer goals or constraints.

Use the shared Results/Paretos views for metrics, candidate JSON, seed selection,
3D plots, Pareto Dash, Pareto Explorer and native PB9 backtest drafts. The Results
**Strategy** column shows the native `bot.portfolio.strategy_kind`. Pareto Explorer
is also available as **PBv9 → Pareto Explorer**; its optimize presets use native
PB9 metrics and keep the run's limits. Archive export/import uses
the existing archive transaction and collision dialog, selecting the PB9 slot.
Native source policies and unknown authored fields remain intact.

**Queue Backtest** and **Queue Validation** add PB9 candidates to the PB9
Backtest queue. **Open Queue** opens that same PB9 queue in the current browser tab, including during preparation; its status and
Autostart information belong to PB9. Submitting candidates keeps the current
Optimize view and selection in place.

Each holdout uses the exchanges saved in that window. If omitted, it inherits the candidate’s exchanges. Two windows with matching dates and different exchanges produce separate tests. Full-range validation keeps its own exchange selection.

Saved Pareto files contain evaluation metadata as well as configuration. PBGui
uses the installed PB9 result reader to extract a valid authored config before
opening or queueing a candidate. Runtime fields such as `backtest.coins` are not
passed as authored settings. The saved result, selected policy and dates remain
unchanged.

### Sweep Cycles

PB9 has no gain metric. Sweep Cycles derives each window's growth from the
per-window `cagr_fraction_strategy_equity` and the actual evaluated period that
PB9 records for that window (`suite_metrics.sources`), not the planned scenario
dates. A run that ended early therefore uses its real duration. The Sweep
preset uses this metric as its first objective. If you change the objectives,
keep `cagr_fraction_strategy_equity` as an objective or limit so PB9 records it
for every window.

Sweep is shown as unavailable when a window's gain cannot be restored exactly:
the evaluated period is missing, the window averages several exchanges, CAGR is
-100% or so close to it that the result would be inaccurate, or the values
exceed the number range.

### PB8 migration

On the **PBv8 → Optimize** page, **V9** next to a saved config or Pareto config
opens the official PB8 → PB9 converter. Review the proposed changes and
warnings, then open the result as an unsaved PB9 Optimize draft. The PB8 source
stays unchanged. PBGui run settings (starting configs, fine-tune, polish and
execution) are not migrated. The converter supports PB8 schemas v8.0.0, v8.1.0
and v8.6.0.

## Optimizer Settings

Queue Settings controls Autostart, CPU allocation and the default PBGui candle source. Run Settings controls optimizer iterations, backend, seed, fine-tuning, polishing and optional stagnation detection. Native inherited values stay unpinned until edited.

## Vast.ai

The OHLCV preflight follows PB9's external-source policy: each coin/exchange starts at its first available real candle when the requested warmup begins earlier. This does not assert its listing date or synthesize earlier prices. Empty datasets, excessive internal gaps and missing end candles still block preparation before rental.

The offline OHLCV preflight follows PB9's external-source policy: each coin and
exchange starts at its first available real candle. An earlier requested warmup
does not require an exchange listing proof. Empty data, excessive internal gaps
and missing end-of-range candles still block preparation before rental.

The account, marketplace, calibration, rental automation and controls are shared with PB8. Native Performance History updates automatically and remains readable after job cleanup. PB9 requires its own
pinned worker image and native GPU contract. The published PB9 image is selected
by its immutable digest, independently of PB8. Before renting, PBGui verifies
that the exact digest is publicly downloadable without GitHub credentials.
Missing or unverified images block rental; PB9 never falls back to a PB8 image.
Building an image locally does not publish it, rent a GPU or deploy to a host.
A physical GPU test is required before claiming a verified cloud execution path.

GPU optimization has passed earlier synthetic hardware smoke tests. New PB9 performance tests use **pipeline protocol 6**, requiring a matching published worker image. The published `ce9c2e4-official-v9-v1` worker supports this protocol and passed offline protocol checks; no new physical GPU qualification was performed for this image. Older protocol-5 measurements remain readable, but their 128/256 plateau is not used as a hardware optimum.

The default batch ladder is **128, 512, 1024, 2048, 4096, 6144, 8192**, using native Max, 128 retained survivors and a search cohort equal to the requested batch. The full ladder runs despite an early plateau. Then retained populations 256, 512 and 1024 are compared at the winning cohort where they fit. Custom search limits select a bounded ladder including the CUDA transition widths in that range. This measures throughput, not the best population for trading quality.

Optional **pipeline protocol 7** also tests retained populations 2,048, 4,096 and 8,192, including population 8,192 with execution batches 1,024, 2,048 and 4,096. Cohort size and physical batch size are recorded separately. It requires an explicitly verified newer worker before any rental; existing protocol-6 images keep their current matrix. The default wider matrix has at most 16 cases (up to 21 with custom widths), uses a per-case timeout of at least 1,200 seconds, and requires two complete warm cohorts inside the measured interval. Complete calibration can take substantially longer than a smoke test. Classified GPU-memory/time-limit failures remain visible as failed cases and cannot win; malformed evidence and cancellation still abort. Selection uses completed-candidate throughput, not watts or occupancy. The existing rental budget and deadline remain authoritative.

Each case runs in a fresh optimizer process against the same frozen input and fixed seed. The first observed completed nonzero cohort and any cohorts already buffered in that observation are excluded; the actual excluded count is reported. At least one complete following cohort and five minutes of **monotonic wall time** are required; search scheduling, preparation and result processing are included. Buffered initial records, partial generations, failed/prefiltered/cache-only work cannot become completed measurement evidence. Requested batch and observed dispatch range are separate. The report shows completed candidates/min, scenario GPU rows, cohort count and sampled mean/peak power; power is diagnostic, not the selection objective.

Only a complete valid matrix can become a profile. Timeout, rental deadline, cancellation and failed cases retain partial evidence without an automatic recommendation. Existing rental budgets/deadlines and cleanup still apply; large real datasets may need much longer than the Small reference. Normal optimizer jobs never rent a GPU for a tuning pretest. PB8 keeps its existing protocol.

An accepted PB9 profile requires the exact workload, strategy/data shape, Max policy, dispatch budget, measured GPU/power limit, CPU model/effective core allocation, CPU worker count, source revision and worker image. Auto batch/cohort may be resolved independently of survivors; an explicit population must equal the measured population. Other explicit settings and off/refresh/conservative policies remain authoritative. Old or unmatched profiles do not force Off or extrapolate PB8 proxy widths. Without matching evidence, population, batch and cohort stay native Auto. PBGui does not inject an unmeasured survivor fallback. Native Max uses hardware-sized search cohorts independently of survivors; conservative mode retains its narrower native search policy.

Native cloud bundles include the same launch options and managed seed artifacts.
When handing a cloud result to a local backtest or config draft, PBGui replaces
its worker-only candle path with the local PBGui Market Data directory. Custom
source paths and the stored result files are preserved; no candles are copied.
Host paths are replaced by verified bundle paths. Only the selected scenarios'
training inputs are exported. Local checkpoints use local Resume; cloud Requeue
starts a new job. The native worker is pinned to public source `ce9c2e4`; the local
PB9 source must match that worker. Validate checks this before config preparation; Queue rejects a mismatch before creating a job or accessing Vast credentials. Standard Install PB9 / Update PB9 installs the same release-pinned commit. An explicitly selected different branch remains usable locally, but Vast requires the matching source. The existing local
installation is not updated implicitly. An imported preparation report may reject
cloud inputs when their dataset identity differs; the worker never bypasses
PB9's report verification.

New Local GPU and Vast PB9 AI Loops research **optimizer settings for a later deep
search**. Each experiment changes effective Bounds, Limits or Scoring at the same
user-configured work budget, with fresh controller-owned randomness and fixed
hardware settings. A better bot is a separate possible result; retaining the
same best bot does not by itself stop or disqualify optimizer research.

Claude's structured decision contract includes the separate optimizer assessment,
fixed-budget experiment and boundary responses. A rejected AI decision retains
completed optimizer results and CPU validations; resume continues the decision
after correcting its cause rather than repeating paid optimizer work.

Boundary experiments use the controller's reported minimum movement and suggested
endpoint. Native PB9 field domains take precedence over a generic 10% expansion:
a nonnegative cooldown weight can reach zero, never a negative value. Domain
edges can be retained while testing a distinct optimizer hypothesis. A rejected
proposal reports the affected parameter and expected movement for correction.

For **every parameter and both endpoints**, outward expansion is optional, even
after stagnation or while adjusting another bound. Each signal still needs an
honest **adjust** or explained **retain** response. Respect user limits expressed
in the goal text as well as typed controls; retain those endpoints and test other
effective Bounds, Limits or Scoring. `batch_recommended` identifies a possible
coherent experiment, never a compulsory change. Unchanged repeats, false claims
of adjustment and hard config/metric violations remain rejected. Initial ranges
remain tunable unless the user explicitly constrained them.

The hard maximum TWE also limits boundary experiments, including a ceiling stored
only in the reviewed Template. Near that ceiling, the suggested expansion stops
at the ceiling; at the ceiling, retain the endpoint while testing another optimizer
hypothesis. After installing this correction and restarting the API, **Resume**
rebuilds outdated boundary instructions for a paused decision. Completed optimizer
results and CPU validations are retained; no new Loop or re-baseline is needed
for this decision-rule conflict.

An API start can additionally set `max_total_rental_budget_usd` for a total Vast
rental authorization ceiling. Ordinary rentals reserve their full budget against this
ceiling, including failed or deleted rentals. Exhausting it pauses further rentals;
unknown accounting evidence also blocks another rental. This is conservative
authorization accounting, not a provider invoice. Omitting it preserves the shared
per-rental policy. It does not change shared Vast preferences.
An explicitly approved same-Loop GPU replacement is checked separately: confirmed-deleted
chain costs, including conservative transfer reserves and billing, plus the successor
budget must fit the unchanged total cap. The exact successor is counted once; unknown
costs and unrelated reservations remain blocking. No extra total budget is inferred.
Independent local CPU training checks rank measured trials using common explained
criteria, qualification and measurement coverage. GPU fitness and user-only
Holdout/Full reports cannot establish optimizer quality. PB8's exact-artifact
reuse contract is not assumed for PB9 Vast results.

The report's **Optimizer settings for deep search** section shows the separate
recommendations and **Work budget**. **Download optimizer recommendations** exports
the measured native PB9 optimizer inputs with the seed cleared, rather than the
winning bot. Short-run recommendations do not prove performance in a later deep
search. Older saved/queued/running/completed Loops keep their original decision
contract; create a new run from the saved definition to use research. Recovery
children inherit their parent's contract and require fresh training evidence.

**Create AI Loop** opens a draft once the starting snapshot and configuration list are available. If loading fails, the message appears beside the action. Selecting **Local GPU** starts a background compatibility check. You can edit and save the draft while it runs. **Save & Queue** for Local GPU requires a successful check. PBGui logs editor reads taking at least two seconds with the step and elapsed time.

AI suggestions and **AI Loop Template**, **AI Loops Config**, **AI Loops Queue**
and **AI Loops Results** use the same workflow as PB8, bound to the PB9 runtime.
**Queue Selected** immediately shows the AI selection/preparation step and elapsed
seconds while native validation runs. Success opens **AI Loops Queue** with the
new entries selected; use **Start Selected** to start them. Errors remain visible
and restore the queue action without automatically retrying it.
The AI reads the installed PB9 manual and native metric catalog. Global and
Portfolio policy and sparse Long/Short overrides remain native PB9 configuration.
Suggestions require an explicit, current user review before saving. Saving a
suggestion does not start a job or rent a GPU.

Before each native launch, Loop input verification binds the PB9 commit and candle
values in its native base/scenario preload windows, including warmup and reference
data. Recompression or changes outside those windows do not change a new Loop's
dataset identity. An unavailable runtime or unverifiable input waits and retries
within the existing Loop time allowance; actual input/version changes stop the
comparison. AI diagnostics retain separate reason codes, expected/actual identities
and up to 100 differing relative file records, even when no native log was created.
Older fingerprints upgrade only when their original byte/metadata proof still
matches. Already terminal runs are not automatically rebased or restarted.

For an input-verification failure on **Local GPU**, open **AI Loops Results → Open**
on the run or unfinished round. After cleanup has completed, **Re-baseline & Validate**
can reuse retained, successfully completed optimizer results. Set the fresh round/time
allowance and review the candidate count and limits. Confirmation creates a linked
waiting entry in **AI Loops Queue**; **Start Selected** starts it separately. It must
finish a fresh, comparable baseline before selecting candidates for new CPU validation.
The completed optimizer does not need to run again for this recovered round.
After an optimizer completes, PBGui reads its saved candidates and validates their
native configs in bounded groups before AI selection. This processing does not run
additional backtests; CPU validation begins only after the candidate selection step.
Previous measurements stay explicitly historical; the original run and its user-only
reports are preserved. Recovery requires the same PB9 commit as the completed optimizer.
Missing artifacts, a changed review, or an uncollected source block recovery with an
explanation. Duplicate requests reuse the same waiting child. **Continue** remains the
separate option for an already qualified exact checkpoint.

Loop start preparation keeps zero-capacity sides valid by pinning their TWE to
zero in the private launch configuration. Active-side exposure ranges remain
unchanged. An explicit HSL On/Off choice is applied only to controllers supported
by the saved HSL scope: Portfolio for portfolio scope, Global/Long/Short for coin
or position-side scope. The saved source configuration is preserved.

A failed queue/start approval that created no Loop can be reviewed again using
the same saved definition revision. PBGui rechecks the previous failed approval
and saved runs before transferring its single-use claim. Existing runs, uncertain
approval state or unreadable run records prevent a second start. A fresh user
approval is still required; a failed start is never retried automatically.

Loop dataset fingerprints use native PB9 data plans without PBGui-only metadata.
Each plan's native warmup is passed to the shared daily-shard reader in its
expected list format; shared scenario shards are fingerprinted only once.
The native planner has already applied each scenario's overrides, dates and coin
selection; input verification does not replay those patches through PB8.
USD-only local PB9 Loops may proceed without optional BTC reference shards.
BTC selected for trading or required for collateral, and every selected trading
market's training/warmup history, remain mandatory. Existing reference shards
remain part of the fingerprint. A failed admission reports its planning stage
and a bounded issue such as missing mappings or history; it creates no queued
run and does not automatically restart an older run.

Hyperliquid HIP-3 identifiers such as `xyz:BABA` resolve to the same mapped
market as `XYZ-BABA`. The DEX namespace is retained: plain `BABA` and another
DEX's BABA are separate markets. Missing, conflicting or ambiguous mappings
still block admission. The error and retained PBGui log identify the exchange,
requested/normalized identifier and bounded candidate matches (or `none`).
Existing candle files alone cannot replace a missing mapping.

For a generic Claude evidence/decision-contract pause, ask the internal AI to
read this exact PB9 Loop ID. Detailed run reads expose `ai_pause.details.rejections`,
the last four retained Claude rejections, `last_ai_request`, evidence status and
the configured Loop model. Missing mandatory-page offsets, invalid JSON and
validator rejection messages remain distinct; the generic pause alone cannot
identify their cause. A Loop-scoped Debug export contains the same redacted
decision evidence, including archived runs. These reads do not resume training.

For a HIP-3 Loop baseline, validation or user-only report without either an
explicit `ohlcv_source_dir` or `hlcvs_data_dir`, PBGui supplies its managed
Market Data root in the private backtest queue snapshot. PB9's implicit local
cache reader declines `xyz:` markets; the explicit source selects its supported
managed-candle reader. Saved configs and authored data directories are preserved,
as are offline/archive-fetch policies, gap tolerance and the namespaced coin IDs.

Automatic training-date lookup passes the selected coins as inline native
`bot.long/short.universe` lists and enables the sides selected by Direction.
Changing Direction invalidates the previous automatic date lookup. PB8's
`live.approved_coins` structure is not sent to the PB9 helper. With native PB9
data, the adapter uses the installed catalog-only planner contract; the legacy
PB8 source argument is not forwarded. Catalog reads remain read-only and
persistent gaps retain their native blocking status.

**AI Loop Template** specifies **Completed GPU candidates / round**, passed as
`run_limit_mode="iters"`, `run_iters` and native `optimize.iters`. The budget
defaults to **16,384 per round** for new/reset templates. Older browser drafts
with the previous 100,000 default adopt 16,384 once, preserving other settings.
Other budgets and subsequently entered 100,000 values remain unchanged. This is a starting budget, not a measured optimum.
Each candidate is evaluated across the configured training scenarios; scenario replays are not
extra candidates. There is no PB8 proxy/CPU-validation pipeline. **Independent
training backtests (total)** is a separate comparison budget including the
baseline; Holdout and Full Time Range reports do not consume it. The template
uses the installed native GPU metric catalog rather than PB8 exact-only rules.

Loops require explicit model, round, attempt, duration, validation and optional
rental budgets. They use separate PB9 definitions, history and authorization;
CPU/GPU capacity and Vast rental limits are shared. Native PB9 backtests supply
independent comparison evidence. Missing metrics remain unavailable, never zero
or invented PB8 ADG/Gain aliases. Pause, stop and API restart retain owned jobs
and resume supervision from durable state. PB9 GPU evaluation counts are native
evaluations, not the PB8 proxy throughput unit.

To compare two candidates, open the result in **Pareto Explorer**, select a candidate and click **Pin Explorer Baseline**. Select another candidate from that result and choose **Strategy Explorer → Compare**. Both replays use PB9.

Vast statistics read PB9's timestamped `completed` and `screened` counters. **Completed / min** measures native completed candidates (including terminal prefilter rejections); **Screened / min** measures screening-stage candidates. Pending work and scenario GPU rows are not counted as completed candidates. Both rates use actual counter differences, with the last measured interval and sample age shown. PB8 retains its Proxy / Exact units. Completed / USD is a rate-based compute estimate, excluding startup, transfers and idle time.

Offline tests cover temporary state and browser fixtures. No paid PB9 AI/GPU
Loop is started as part of this integration verification.

The PB9 cloud worker starts through the official native CLI, preserving prepared
configuration reuse. Search mode is not changed automatically: Max can improve
CPU preparation throughput but changes the search schedule. PBGui preserves Max
instead of replacing it with a fixed conservative calibration. With automatic CPU
allocation, Max rentals require at least twelve advertised CPU cores for eight native
preparation workers plus reserved host capacity; the actual usable quota is checked by PB9. Existing price,
budget and duration limits still apply. Explicit CPU choices remain unchanged.
PB8 GPU proxy rates
are not directly comparable to complete PB9 GPU evaluations.

The current worker pins official v9 source `ce9c2e4`, including merged PR #2363, with no Passivbot preparation overlay. Clean source, rebuilt Rust identity, both synthetic strategies and native CLI/calibration protocols passed offline. No fresh physical GPU benchmark was performed for this revision.

The earlier `9004fcd7` worker included the Hyperliquid numeric market-ID age fix and passed 36 offline candle-window, Rust backtest and GPU preparation tests plus native CLI/cohort probes. Its synthetic four-scenario RTX 3060 test measured about 6.3
completed candidates/s in a warmed native Max cohort (population 128, explicit
search cohort 512, eight native preparation workers), versus about 1.44/s in the
conservative low-CPU comparison. These are different execution settings, not an
isolated GPU comparison or a guarantee for your strategy. The 512 search cohort
is an explicit test setting; PBGui does not silently replace your native search
cohort. Initial CPU preparation and image download time remain separate from
GPU replay throughput.

## Current PB9 risk layout

PBGui requires the post-PR #2318 PB9 risk layout for execution. Older PB9
development configs remain stored and are shown as incompatible. They cannot
be edited, saved, queued, started or resumed in that layout. A disabled, stopped
Run instance does not block **Update PB9**; the update log names the instances
preserved unchanged. Removing them is not required. Before enabling an instance,
use a reviewed config in the current native schema and re-backtest it. PBGui does
not silently convert risk policy. Old result charts and metrics remain readable;
launching their old configuration is blocked.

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

The runtime warning’s **Update PB9** link opens **VPS Manager → Master (local)**, where the existing Update PB9 action is available. It does not open Run or execute an update automatically.

A normal AI-proposed Vast run also uses the PB9 config, native worker and PB9 cloud queue. The review identifies PB9 explicitly. After approval, use the returned cloud job ID for status and log viewing; the local optimizer queue is separate. AI actions on PB9 Optimize cannot create a PB8 optimizer config or switch into PB8.

PB9 AI config proposals support the same typed Training/Holdout windows as PB8. The review shows native validation and the window counts. Holdout dates are excluded from optimizer training and saved with the config for later candidate validation. Saving is separate from approving a paid Vast run.

Native Vast progress counts completed PB9 candidates, including intermediate Pareto imports and stagnation observations. CPU validation is not a required second stage for these GPU results; its PB8 queue card is hidden. Stagnation advances from verified feasible Pareto snapshots and requests graceful stop/collection after the configured patience without significant improvement. Missing or invalid snapshots suspend automatic stopping. Completed rejected or liquidated native results still advance the completed-candidate count even when PB9 omits their objective values. Only feasible, non-liquidated results contribute to Pareto quality. Missing objectives on a feasible result remain an error; an unavailable snapshot never establishes stagnation.
The shared exact hypervolume detector currently supports one to three objectives;
larger objective sets do not provide an automatic stagnation decision.

For an individually approved optimizer that has not started, **Replace GPU** freezes its input and stopping settings, verifies deletion of the old rental, then starts one replacement automatically. Each replacement has the same reviewed budget and duration per rental; earlier rental charges remain payable. Pause, End or changed requirements cancel the pending start. Already started work is preserved and requires explicit requeue.

During the initial Max seed cohort, the log dashboard shows **Preparing initial candidates** and the native pending-candidate count. Completed candidates still advance the progress counter, but stagnation monitoring waits for the entire initial cohort to finish. It then establishes a fresh baseline and uses your configured minimum and patience; initialization does not consume patience. Workers without native phase telemetry retain their existing stopping behavior. Rental time and budget limits always remain active.

### Preparing missing history on a fresh installation

Readiness checks **BTC reference** candles on every selected exchange for cloud export, including warmup. BTC is not added to the trading selection. **Use Market Data** opens the existing builder in a separate tab with the required coins, exchanges and dates; the optimizer draft stays open. Select each exchange in the request card and review/queue its history. Opening this page starts no download or GPU rental. Market Data writes to its configured PBGui store; custom external editor sources must be supplied separately. Turning Offline off does not make Vast preparation download missing candles.

Wait for PB9 installation and Coin Data market discovery to finish. Market metadata and candle history are separate prerequisites. Resolver failures distinguish missing metadata, unavailable runtime and native resolver failures; stage/category diagnostics do not expose configuration contents.

## Loop reports and backtest comparison

Local AI Loop comparisons use the CPU limit in the corresponding Backtest Queue. With a limit of 8 and 3 shared backtest slots already occupied, up to 5 comparisons can start. The optimizer's parallel setting does not limit these backtests. Queue autostart applies to ordinary queued jobs. An active Loop schedules its own comparisons. **Wait** includes preparation and waiting for a free slot. **Run** measures elapsed time from process launch, including startup and data loading.

Open a Loop's **Open** window. **Changes** is available for the whole Loop as
well as individual rounds. Select a round and compare its optimizer variant
with the previous round or the starting config; the table includes Bounds,
Limits and Scoring and retains its selection on browser reload.

**Backtests** lists the independent training comparisons. **User evaluation**
contains the automatically started Holdout and Full Time Range reports, their
results and selection-based comparison actions. **Compare selected Holdouts** and
**Compare selected Full Time Ranges** compare only marked completed reports of that
type in the current run or round view. Each button shows its selected count and
requires at least two reports. **Compare selected** also supports mixed report types.
The sidebar retains **Compare all Holdouts** and **Compare all Full Time Ranges**
for whole-run comparisons. Selection survives automatic updates, reload and return
from Backtest Compare. Comparisons load only the requested evaluations and open
their curves directly; unrelated Backtest results are not loaded. Hovering shows
only the nearest curve's full name and value. Expand a round
in the main table to see individual jobs. **Open as backtest** copies the selected
candidate and its exact period into an unsaved Backtest editor draft; review and
start it there. It does not start a simulation or rent a GPU.

To continue with a normal optimizer, select exactly one completed **User evaluation**
row and choose **Optimize until stagnation**. This opens the native Optimize editor
directly, using that candidate as **Starting Seeds = self** and its originating
optimizer's bounds, scoring, limits and GPU settings. The original training suite
and protected Holdout plan remain intact; the selected report period never replaces
training. Stagnation is enabled with PB9 defaults (32,768 minimum and patience,
0.2% improvement), and the short Loop-trial limit becomes a 20,000,000-candidate
safety ceiling. Review the draft and use **Save & Queue**. This is a normal optimizer,
with no further AI rounds. Existing time and rental budget limits still apply.
The execution target is inherited too: a Vast Loop opens a Vast.ai optimizer,
with stagnation enabled. The owned draft retains all GUI provenance and coin
overrides until native Optimize validation; it does not pass through Backtest-only validation.
Queuing a saved Vast config shows its confirmed job immediately, including while
data preparation is still running; it does not wait for the next cloud inventory poll.

PB9 report summaries show native CAGR (as a percentage) and worst drawdown.
**Backtests** and **User evaluation** also show sortable **Gain** as a factor: final USD equity
divided by configured starting balance (1.3 × means a 30% increase). It uses the
same native equity artifact as Backtest Results, never a CAGR approximation.
Missing equity data or nonpositive starting capital leaves Gain unavailable.
For multiple reports the displayed factor is their arithmetic mean.
Training Gain is loaded automatically in small batches from existing native
backtest artifacts. It is display-only and does not change AI training metrics,
candidate selection or optimizer objectives. Opening the table does not rerun a backtest.
Unavailable metrics stay unavailable; CAGR is not ADG or a gain factor.

In **Backtests**, column sorting uses original metric values and timestamps,
independently of percentage rounding, decimal separators and date formatting.
Missing values stay last in either direction; sorting survives browser reload.
Numbers in this table use the browser locale for thousands and decimal separators.
Older completed PB9 summaries are re-read from their existing result artifacts,
including finished Loops previously marked as having no pending reports,
without rerunning simulations. Finished PB9 reports are upgraded in bounded
batches with one status write per batch. This is bounded to three failed read attempts.
Holdout/Full Time Range results remain excluded from AI training decisions.


### Local process ownership

New Linux jobs remain correctly assigned after system-clock changes. If an older timestamp-only record or unreadable process metadata prevents safe verification, PBGui keeps the job visible and reserves its capacity. Stop, restart and deletion may report that ownership cannot be verified (HTTP 409). Do not delete ownership files to bypass this protection; retain the exact queue filename and inspect the process evidence. Already running legacy jobs are not retroactively upgraded to kernel proof.

## Automatic image-startup replacement

In **AI Loops Config → Edit Selected → Run limits**, enable **Automatically replace stalled image downloads** and choose **Maximum automatic startup replacements** (1–5, default 5). Existing Loops keep this option off unless explicitly enabled. The policy is included in the saved definition and its approval preview.

After five minutes of verified absence of download progress, PBGui uses the same durable **Replace GPU and continue loop** workflow: collect what is available, end the owned rental, confirm provider deletion, exclude its machine within this replacement chain, then prepare/rent a compatible successor. Bytes and completed Docker layers count as progress; changing Retry countdowns do not. Missing/stale evidence and long observation gaps do not authorize a replacement. This monitors image download only, not a working optimizer's speed or GPU utilization.

The live rental panel and internal AI show the observed status and used/maximum automatic switches. The counter survives API restarts and Pause/Resume. All existing rental budgets, total spending caps, deadlines and optimizer-attempt limits remain unchanged; fewer than five switches may be possible. No machine is permanently blocked globally. When the automatic allowance is exhausted, PBGui ends the stalled rental and pauses after confirmed deletion. **Resume Selected** is an explicit manual retry within the remaining limits, not a reset of the automatic counter.

## Scoring comparison studies (PB9)

For a new PB9 Loop, choose **AI Loops Config → New Config / Edit Selected → Run limits → Research mode → Scoring comparison (PB9)** after selecting Local GPU or Vast.ai. Existing runs retain Adaptive search; changing a saved definition does not migrate an active run. The option becomes available after restarting the API with the new code. You can finish a current run before restarting.

The experiment plan updates automatically from the selected source and installed native metric catalogue. It lists every eligible metric and explains exclusions, including explicitly disabled HSL, inactive sides and completion as a validity condition. The original scoring is the baseline. Coverage probes use a common worst-window CAGR/Ulcer anchor and one additional metric; directions come from the native catalogue. Then the AI proposes the reviewed number of distinct two-/three-objective combinations. Finally the controller freezes the measured finalists and repeats their settings with independent controller-generated randomness. **Total runs per finalist** includes its exploratory trial. These are planned confirmations, not GPU-replacement retries or an unrestricted repeat permission.

Bounds, filters, strategy, windows, overrides and per-run work remain fixed throughout the study. No shortened screening runs, seed selection or population reuse are permitted. Interpretation and evaluation use fixed common CPU priorities: worst-window CAGR, maximum drawdown, time-weighted fill gap, Ulcer and recovery. Up to four distinct nominated candidates per trial receive independent CPU validation, with actual coverage shown. A study requires enough rounds/attempts and CPU validations for the full plan plus the baseline before saving or queueing; it never silently increases rental money, time or attempts. Technical recovery can still exhaust those allowances, leaving the plan explicitly incomplete. Missing/unqualified evidence is not zero or a successful confirmation. Fewer qualified finalists are shown explicitly rather than inventing results.

Open a study under **AI Loops Queue / Results → Open → Experiments** to see planned, active, evaluated and retry-required experiments, scoring combinations, exclusions and common CPU measurements/distributions. Status changes arrive automatically; browser reload retains the exact tab and selected run. Holdout and Full Time Range remain user-only reports and never influence study selection or ranking. Small numbers of repeated fixed-budget trials do not prove later deep-search performance.

After completing the study, create a newly reviewed **Adaptive search** definition from recommended optimizer settings to investigate Bounds/Limits. Generic Continue/re-baseline does not turn a completed study into a different experiment program. The study uses the existing queue, runner, pause/resume, GPU replacement and rental safeguards; no separate supervisor is added.


### Further confirmation runs

Open **PB9 → Optimize → AI Loops Results → Open → Experiments** on a completed study. In **Further confirmation runs**, select one or more scoring-setting rows (click or click-drag), enter **Total runs per setting**, **New loop hours** and, for Vast, a **New total rental budget USD**. Existing verified completed trials count toward that total, including complete trials that found no qualified candidate. For example, Sortino with one existing trial needs two additional runs to reach three; a selected Recovery control with three existing trials adds no GPU runs. Optional maximum attempts and CPU checks provide an explicitly reviewed recovery reserve.

**Review & queue confirmations** checks the source runtime and training data and shows credited trials, new rounds, a fresh baseline plus up to four CPU nominations per new trial, and the separate spending cap. Approval creates one linked waiting run. **AI Loops Queue → Start Selected** authorizes execution. It preserves the original source config, Bounds/Limits, overrides, windows, per-run work, rubric, common CPU criteria and instructions; it does not rerun catalogue coverage or rewrite the completed study. A changed source/runtime/data requires a new study rather than silently combining incomparable measurements. Historical jobs are comparison references, never child-owned processes or rentals.

The internal AI can read `get_pb9_ai_loop_runs` → `scoring_study.confirmation_options`, review `get_pb9_ai_loop_confirmation_preview`, and propose `propose_pb9_ai_loop_confirmation`. Use optimizer-setting operation IDs, not validation or Full Range result IDs. The proposal queues only; starting is a separate approval through the existing run tool. You need not restate or replace the original trading goals for a confirmation follow-up. Every additional Vast run requires a newly specified total budget; old authorizations are not reused.

Combined training summaries show successful trials separately from completed trials. Means and ranges describe qualified trial winners only. Two failed qualification repeats are not zero-valued observations and do not make a single strong result reproducible. Holdout/Full Range remain user-only reports; selecting a setting manually for follow-up does not admit those values to autonomous ranking. Selections, input drafts and the Experiments tab survive automatic updates and browser reload.
