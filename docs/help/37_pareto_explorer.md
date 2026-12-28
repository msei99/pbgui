# Pareto Explorer (PBv7 / PBv8 / PBv9)

Chart mode, axes, weights and the selected config are restored after a browser reload.

Custom Z-axis metrics are retained while viewing 2D plots and restored when returning to 3D.

Pareto Explorer helps you analyze PBv7, PBv8 and PBv9 optimize results, compare tradeoffs, shortlist configs, and create follow-up Optimize presets. It is designed for multi-objective results where no single metric is the whole answer.

## Where to Open It

- PBGui: **PBv7/PBv8/PBv9 -> Optimize -> Results**, or the matching **Pareto Explorer** navigation entry.

For PBv9 results, Backtest, Validation and preset handoffs use the installed PB9 result reader, so result-only fields are not passed on as authored settings. Shared `global` and `portfolio` parameters appear as dotted paths such as `global.risk.max_positions`. PB9 presets use native PB9 metrics (for example CAGR, Sortino and maximum drawdown fractions) and keep the run's limits unchanged. The same native candidate is available in **Strategy Explorer**.
- Open a result with **Pareto Explorer** from the Optimize results table or result sidebar.
- The page can start in fast pareto-only mode and later scan the full `all_results.bin` stream from the sidebar.

## Core Idea

PB9 charts use the native metric names and units, including the saved mean,
minimum or maximum reduction. Compressed full results use the same incremental
reader as PB8. Quick Views are offered when
their required metrics exist in the loaded result. **Use CAGR EW** switches
between the two CAGR variants when both exist. Risk metrics remain available
alongside weighted CAGR. The BTC switch applies to PB7/PB8.

PB9 **Risk Metrics** shows the reported metric values. Missing risk or activity
data stays unavailable. Activity details use gross turnover per day and
time-weighted holding hours when present. Multi-scenario robustness requires
multiple scenarios and contributes to ranking only when supported.

For definitions, units and objective/limit recommendations for all 27 native
metrics, select **PBv9 Optimize** in Guide and open **Metric reference**.

Every score, chart, and Pareto star is relative to the currently loaded and visible config set.

- Fast mode compares mainly the Passivbot pareto JSON candidates.
- Full mode scans all `all_results.bin` records, then compares the candidate subset retained by **Max Configs** and **Candidate Selection**.
- Display Range changes the visible slice, so rankings and visible Pareto stars can change.
- Treat rank and score as shortlisting signals, not as final live-trading decisions.

## Overview

Overview is the decision dashboard. Use it first after loading a result.

- **Top Champions** shows up to five distinct picks from the visible Pareto front. For PB9, **Perf** is the first configured scoring metric. **Score** normalizes it in the configured direction and multiplies it by **Rob** when multiple scenarios are available. **Rob** averages consistency across metrics using the spread of saved scenario values. Similar picks share a single card, so the card count can be much smaller than the Pareto count.
- **Insights** highlights obvious signals such as parameter-bound pressure or style diversity.
- **Pareto Front Preview** shows the shape of the current tradeoff frontier.
- **Robustness vs Performance** shows whether return is supported by consistency.
- With only one scenario, robustness may saturate at `1.00`; PBGui labels that case as lacking multi-scenario evidence rather than claiming proven consistency.
- The selected config details appear below the charts when a config is selected.

Recommended flow:

1. Scan Top Champions.
2. Click a champion or chart point.
3. Review Metrics, Trading Style, Robustness, Scenario Metrics, and Full Configuration.
4. Use **Run Backtest** before trusting a candidate.
5. Use **Create Optimize Preset from this Config** only after the config looks worth refining. PBGui preserves the result's PB7/PB8 generation.

PB8 full mode reconstructs incremental compressed `all_results.bin` entries before analysis. The first scan builds a source-validated checkpoint cache next to the result file. Later loads, including loads after an API restart, reuse that cache while the source file size and modification time remain unchanged. Nested PB8 bot parameters and bounds are shown as dotted paths and converted back to canonical nested config objects for presets and Backtest handoffs.

## Explorer

Explorer is for interactive tradeoff analysis.

- **Visualization** changes between 2D scatter, 3D scatter, 3D projections, and radar charts.
- **Quick Views** pick useful metric combinations for common decisions.
- **Custom** lets you choose X, Y, and optionally Z metrics manually.
- **Color by** adds one more metric dimension through point color.
- **Show all configs** compares the selected candidate against the full visible cloud instead of pareto points only.
- **Performance Priority**, **Risk Aversion**, and **Robustness Importance** drive the Best Match helper.

Use Explorer when you need to answer questions like:

- Is this config really on a good frontier, or just good by one metric?
- Which nearby config gives up little profit but reduces risk a lot?
- Does a radar candidate have a balanced profile or one extreme strength hiding weaknesses?

## Deep Intelligence Parameters

Parameters Intelligence explains how the optimize search behaved around parameter values.

- **Parameter Influence Heatmap** shows correlations between variable parameters and performance metrics.
- **Parameters Near Bounds** shows parameters close to their optimize bounds.
- **Top N Parameters** controls how many parameters are shown.

Use this tab before creating a follow-up preset. Parameters near bounds are good candidates for refinement because the optimizer may have wanted to search farther in that direction.

## Deep Intelligence Scenarios

Scenario Analysis compares the visible config set across loaded backtest scenarios.

- The metric selector chooses the value used for the scenario boxplots and statistics.
- The chart and statistic cards are aggregate views over the visible config set.
- This tab does not represent a single selected config; it shows how the visible population behaves under different scenarios.

Use it to avoid selecting a config that only looks good in one narrow scenario.

## Deep Intelligence Evolution

Optimization Evolution shows whether the optimize run was still finding meaningfully better configs over time. It needs Full Mode because the fast pareto JSON files do not preserve the original `all_results.bin` config index.

- **Metric** chooses the timeline value.
- **Show all configs** switches between pareto-only points and all visible configs.
- **Hide liquidation outliers** keeps extreme values from crushing the chart scale.
- **Meaningful Improvement (%)** ignores tiny best-so-far changes so noise does not look like progress.
- The blue **Best So Far** line shows the best value found up to each point.
- Clicking a point in Full Mode selects that config for inspection below the chart.

In Fast Mode this tab shows a hint instead of a chart. Use the sidebar **Scan all_results** button when you need the selected full-stream timeline.

Use the summary to decide whether another run is likely to help:

- **Last meaningful improvement** near the end suggests the search may still be productive.
- **Final 20% improvement** near zero suggests the run was already flattening out.
- **Suggested minimum iterations** gives a practical next-run target based on where the last meaningful improvement occurred.

## Deep Intelligence Correlations

Multi-Metric Correlation compares several configs across normalized risk/profile dimensions.

- **Selection Strategy** chooses how configs are picked: Top Performers, Diverse Styles, or Risk Spectrum.
- **Configs** controls how many traces appear in the radar.
- Weighted and BTC toggles choose the preferred metric variants when available.

Use it to compare candidate shapes quickly. A balanced radar is usually easier to validate than a config that wins one axis and loses several others.

## Settings and Loading

Settings controls what data is loaded.

- **Result Path** is the optimize result directory or pareto directory.
- **Max Configs** limits how many candidates are retained for interactive analysis; it does not limit how many source records are scanned.
- **Candidate Selection** controls the retained mix. Metric criteria keep top-ranked configs, while **coverage (optimize timeline)** samples the run evenly to expose a broader search-history range.
- **Persist defaults** saves the current loading preferences.
- Use the sidebar **Scan all_results** button for full mode. The Candidate Set card reports visible, selected, and scanned counts separately.
- Use **Show Passivbot Paretos** to switch back to fast pareto-only mode.

The first scan of a large result can take time. A successful scan creates a persistent cache, so the next load is much faster even after an API restart. The cache is rebuilt automatically when `all_results.bin` changes. If the interactive UI feels slow after loading, reduce Max Configs or work in pareto-only mode until you know which part of the result is worth deeper inspection.

Changing Result Path immediately clears the previous detail, selection, and pinned baseline. Late background-load, chart, detail, playground, preset, command-center, or Deep Intelligence responses from the previous result are ignored.

## Optimize Preset Refinement

The preset panel creates an Optimize config for the selected result's PBv7 or PBv8 generation and uses that version's save and queue APIs.

- Choose **Optimization goal** first. The default Balanced option keeps the run scoring.
- Keep the generated **Preset name** unless you need a custom name.
- Keep **Only adjust parameters near optimize bounds** enabled for normal refinement runs.
- Use **Bounds window (%)** to tighten search bounds around selected values.
- PB8 refinement presets automatically use the selected candidate as `Starting Seeds = self`. The known candidate is passed to PB8 with `--start` and evaluated inside the narrowed bounds instead of relying on a fresh stochastic population to rediscover it.
- Use **Risk adjustment** to tighten or relax risk-related bounds and limits.
- **Create Optimize Preset** saves the config and opens Optimize.
- **Create & Queue** saves and queues it without opening Optimize.

Use a small bounds window first. A tight window is useful for refinement, but too much tightening can hide better nearby regions.

## Best Practices

1. Start in Overview, not Deep Intelligence. First identify candidates worth studying.
2. Scan `all_results.bin` before making final decisions if it is available, and include **coverage** when you need alternatives beyond the metric leaders.
3. Use Display Range intentionally. A config that is strong in the top 500 may look ordinary in the top 5000.
4. Prefer balanced candidates with acceptable risk over the absolute highest profit point.
5. Always validate selected configs in Backtest before using them as a live candidate.
6. Use Deep Intelligence Parameters before creating a follow-up Optimize preset.
7. For refinement presets, adjust near-bound parameters first and keep bounds changes modest.
8. Compare at least two nearby alternatives before deciding. The best live candidate is often not the highest ranked point.

## Related

- PBv7/PBv8 Optimize: create and queue follow-up optimize runs.
- PBv7/PBv8 Backtest: validate a selected config before trusting it.
- Strategy Explorer: inspect one config visually after narrowing the shortlist. For PB8 and PB9, pin one candidate with **Pin Explorer Baseline**, select a different candidate from the same result, and open Strategy Explorer to compare both with native bounded replays. The baseline is temporary and page-local; changing the result or reloading clears it. Referenced sparse overrides must be available or PBGui blocks the handoff. Explorer fields within 5% of the active Optimize bounds are highlighted; runtime parameter ranges are the fallback when configured bounds are absent.



When PB8 omits GUI metadata in its output, recognized validation periods are grouped by candidate name and configuration fingerprint (excluding period-specific fields). Different configurations remain separate. Existing Explorer validation results are recognized too; no rerun is needed.

In Correlations, click a radar marker to select its configuration. The selected configuration details appear below the chart in both Pareto-only and full-history modes.

Queue Backtest and Queue Validation now add the selected candidates directly and keep the current chart, filters and selection. Open Queue is the only navigation action; its count includes pending and running jobs. The status shows whether existing autostart settings may launch queued jobs. Adding does not send a start command. Keep candidate dates, exchanges, balance and overrides as configured; change them in Backtests if needed. You can select and add further candidates while earlier batches are transferred in the background. Each click captures its configuration and validation mode; batches are submitted sequentially and the status shows waiting batches. Repeated submissions skip jobs already confirmed during this page session. Keep this page open until additions finish. While work is pending, Open Queue opens another tab so additions can continue. On a partial PB8 failure, retry continues with unconfirmed items using the same operation IDs.

Each holdout uses the exchanges saved in that window. If omitted, it inherits the candidate’s exchanges. Two windows with matching dates and different exchanges produce separate tests. Full-range validation keeps its own exchange selection.

**Scan all_results** is disabled while `all_results.bin` is unavailable. For Vast.ai runs, the full history becomes available after optimization finishes and the final results are downloaded. Hover over the disabled button for this explanation; the Pareto front remains usable during the run.
