# Strategy Explorer - Help

## Changing settings

Changing the exchange or coin clears manual market overrides. Changing the configuration clears previous simulation fills, comparisons and movie previews. Correct invalid JSON in **Raw Config** before starting another run. A browser reload restores the selected section and its controls in the same tab. PB7 reloads its strategy from the current server session.

In PB8 and PB9, manual exchange values affect the order snapshot only. The replay uses the market's historical data. Reference price and volatility come from the native candles. To use **Compare**, open a saved result or pin a different baseline in Pareto Explorer. For a stored result, clear **Use the stored fill range** to use the selected start date.

Use **Previous** and **Next** to browse more than 500 fills or movie frames. A separate notice indicates when the replay itself reached its fill limit.

## PB9 native replay

[Inside Passivbot 9 on YouTube](https://youtu.be/2sTH_vQIc_g) compares EMA Anchor and Trailing Martingale (16:18, English and German audio). Watch [why EMA Anchor can sell below entry](https://youtu.be/2sTH_vQIc_g?t=391) or [how a trailing entry follows a falling price](https://youtu.be/2sTH_vQIc_g?t=522). Pause your own replay before a fill and compare the order price with the trigger shown in the video.

When a backtest setting is missing, the Explorer uses the installed PB9 defaults for balance, dates and exchanges. Changing a strategy parameter leaves inherited settings untouched. Under **Analysis → Risk**, switching Long or Short on or off updates the available markets. If both sides are off, enable one here to resume, even after reloading the page.

Omitting a side’s `ignored_coins` inherits the global exclusion list. Setting it to `null` clears the exclusions for that side. **Compare** checks the effective settings, so copying an inherited value into a side does not create a distinct strategy.

Open **PBv9 → Strategy Explorer** to try an offline example with BTC and ETH, Long enabled and a start date seven days ago. The installed PB9 runtime needs matching market metadata, candles and warmup history. If the snapshot is unavailable, check the selected market, date and **Backtest → OHLCV Readiness**. You can still edit **Raw Config**.

- **Run** and **Backtest** open the editor’s current settings. **Analysis** displays inherited values. Editing a field changes that side in the Explorer only. **Raw Config** retains the native portfolio, global defaults and inline coin overrides.
- **Exchange / State** sets the market assumptions. Entry orders use a flat state and closes use a hypothetical position. **Simulation → PB9 Native Replay** starts flat and runs one market for up to 20,000 one-minute candles with up to 2,000 displayed fills.
- In **Backtest → Results**, select one result and open **Strategy Explorer → Compare**. A single-market replay can differ from a portfolio backtest because other markets share the original balance and exposure limits.
- In **Pareto Explorer**, click **Pin Explorer Baseline**, select another candidate from the same result and open **Strategy Explorer → Compare**. Both candidates must allow the selected market.
- **Movie Builder** uses replay candles and fills and supports MP4 export. Historical pending orders are unavailable. Keep the frame count times the step in minutes below 20,000, with at most 2,000 frames.

The handoff belongs to your session and expires after ten minutes of inactivity or an API restart. Reload restores the tab’s non-sensitive settings. Reopen the original result or Pareto comparison if its handoff expired.

PB8 snapshot preparation supports both flat and nested entry EMA parameters, including the exact geometric close-EMA span required by the native strategy. Existing configs need no flattening or manual EMA edits. This adapter correction does not make every native runtime or data window compatible; native errors remain visible and must be diagnosed separately.

PB7 configuration rejections are reported with HTTP 422 and a safe diagnostic category, known PB7 field names and migration guidance when supplied by the runtime. Input values and free-form exception text are excluded from browser, progress and log diagnostics, including quoted passwords/passphrases and values echoed by numeric parsers. A missing PB7 configuration runtime returns HTTP 503 with guidance to check the configured PB7 path and environment. These errors cover session loading, market selectors, snapshots, Simulation, Compare and Movie Builder. An incompatible PB8 checkout is not converted into a PB7 runtime automatically; use the runtime appropriate to the selected Explorer version.

If session loading fails, the source status shows **Session unavailable** instead of remaining on **Loading**. **Raw Config** remains available: valid edits recalculate automatically, and a successful snapshot clears the error without changing the selected stage. A rejected edit remains in the editor so it can be corrected. Unexpected internal failures show a general error rather than internal exception details.

For a safe manual editor check, use an isolated test instance without credentials, bot jobs or production data. Open **PBv7 → Strategy Explorer → Raw Config** with a compatible PB7 runtime, keep a copy of the successfully loaded test config, and change only `pbgui.note` to `GUI402`. Expect **JSON valid. Snapshot updated.** without leaving Raw Config. Temporarily replace the editor text with the single character `{`: expect **Invalid JSON/config** and retained text. Restore the valid test config to check automatic recovery. This checks client-side JSON validation, not an HTTP 422 from the backend. The automated browser tests inject backend failures through intercepted API responses; they do not supply a universally rejected config for manual use. Manual bootstrap failure checks require a separately prepared reproducing test instance, never a production runtime change.

PB8 default strategy metadata is reused for up to 30 seconds while the runtime is unchanged. Concurrent page loads share the same metadata calculation; snapshots and market selectors still load current data. Session, snapshot and market loading can briefly wait for one of the two helper slots. Sustained overload returns a retryable HTTP 503; replay, Compare and Movie Builder continue to reject overload immediately. A cold initial load can still take time. The shared request limit also covers fingerprint scans; warm metadata reads briefly reserve capacity and release it before returning.

If restoring this tab after a browser reload fails temporarily, PBGui keeps its saved non-sensitive config, selected stage, market selection and controls and reports **Session unavailable**. It does not replace them with defaults or present a current snapshot. After the temporary condition ends, a browser reload retries restoration. Inputs changed while restoration or market loading is pending remain in place after both successful and failed responses. Failed restoration leaves the previously saved browser context untouched; current inputs are saved again after successful restoration or a successful valid Raw Config edit, which recalculates automatically. Use **PBv8 → Strategy Explorer → Raw Config** for configuration inspection; no bot operation is needed. An automatic Movie rebuild queued during restoration is discarded if you change Movie settings or start **Generate Movie** before it runs, so it does not replace the newer request.

A ready PB8 runtime confirms static artifacts, not that native snapshot calculations succeed. A native calculation error such as `MissingEma` is returned as HTTP 422 by the snapshot endpoint; session bootstrap retains the editable config in an unavailable snapshot. The engine status is an error and candle availability is unknown: that failure alone does not establish missing candles or helper-slot overload. If a cached tab's restoration also fails, the saved non-sensitive config and controls remain intact. The native failure must be diagnosed against the matching PB8 build before treating the snapshot as usable.

An unavailable configured PB8 runtime is reported as HTTP 503 with details about the missing interpreter, CLI or Rust extension. Invalid request data remains HTTP 422; repair the runtime named in the error before retrying.

Completed simulation plots and fills remain visible when returning to the Simulation stage. Simulation and Compare cannot run at the same time.

Strategy Explorer is the shared visual debugging and analysis GUI for PB7, PB8 and PB9 strategies. The shared page adapts the engine, labels and controls to each version.

- A **Snapshot** at a chosen **Analysis Time**.
- A bounded **Simulation** or native replay with fills.
- A **Compare** workflow for stored results and fresh calculations.
- A **Movie Builder** for time-stepped replay.

PB7 keeps its existing local/PB7-engine behavior. PB8 uses native PB8 calculations and candle preparation.

---

## Using AI in the open Explorer

Open **AI** with **Include page context** enabled and keep this tab open. Ask the AI to inspect orders or chart candles, change a market or a numeric or boolean side parameter, run a simulation, or start **Compare** with the current settings. It can test up to four values of one parameter on temporary copies. Saved strategies and live bots stay unchanged.

Try “Simulate 5,000 candles and make a movie of the first exit.” You can also choose the first entry, the largest drawdown or a UTC start time. A scene starts a new replay around the original event. Earlier positions can differ. When only fill balances are available, drawdown measures realized balance changes between fills. Check for incomplete windows or truncated fills before drawing conclusions.

Ask the AI to play or pause the preview. For a file, ask it to export the movie as MP4, then click **Download MP4** in **Movie Builder**. The export uses the settings shown there.

## Core concepts

### Exchange / Coin
Strategy Explorer always works on one market:

- **Exchange**: for example `bybit`
- **Coin**: a market available to the selected config and local engine data

PB7 uses its configured local OHLCV sources. PB8 uses **PB8 native candles** and rejects an explicit OHLCV directory outside the approved PB8/PBGui roots. Without suitable candles, Strategy Explorer renders an explicit unavailable snapshot shell with the handed-off config and tuning fields, but it cannot calculate native ideal orders or replay the selected window.

Exchange and Coin are analysis selectors. Changing them does not rewrite the config's exchanges or its potentially different Long and Short approved-coin lists.

### Analysis Time (the most important control)
**Start Date** and **Start Time** select the first candle of the snapshot context window. **Analysis Time** is the right-edge candle where the snapshot is calculated.

- **Chart Context** extends forward from the selected start.
- The candle at the right edge of that bounded window supplies the snapshot price, indicators, and order state.
- PB7 retains its existing local/PB7-engine state behavior.
- PB8 calculates native ideal entry orders from a supplied **flat position**.
- PB8 calculates close orders separately from a **representative hypothetical position** at the selected price.

The PB8 snapshot explains strategy behavior for those supplied states. It is not a forecast of a live account, its positions, or its future orders.

### Context window
The chart shows the bounded window starting at Start Date/Start Time:

- **Chart Context** controls how much forward candle history is displayed and where the snapshot state is calculated.

---

## Variants / modes

### 1) Snapshot (single view)
The shared snapshot renders the entry and close orders, reference lines, and strategy parameters returned for the selected version.

PB8 derives tuning groups, field types, choices, and ranges from the installed PB8 runtime. Edits are written back to canonical nested PB8 paths while preserving the complete handed-off config.

For PB7, this is the existing PB7/Rust calculation view. For PB8, entry and close output comes from the two supplied-state calculations described above. PB8 close orders therefore illustrate one representative position, not the historical or live account state.

This mode helps answer questions such as:

- "How do these parameters shape entries and closes?"
- "Why is an order level tight or wide?"
- "How does changing one strategy parameter affect the snapshot?"

### 2) Simulation / native replay
The **Simulation** stage walks a selected candle window and records fills.

- **PBGui Simulation** is the existing PB7 local candle-walk.
- **PB7 Backtest Engine** uses the existing PB7 engine path.
- **PB8 Native Replay** runs a native PB8 backtest in memory without writing a result folder.

PB8 replay is deliberately bounded by the selected window and server limits: at most 20,000 replay candles and 2,000 displayed fills. It starts from PB8's native flat state; manual starting positions are unavailable because the native replay API does not accept them. It is historical replay, not live-account forecasting.

### 3) Compare
PB7 retains both existing compare choices:

- **PB7 Backtest Result vs PBGui Simulation vs PB7 Backtest Engine**
- **PBGui Simulation vs PB7 Backtest Engine**

PB8 provides **Stored PB8 Result vs Fresh PB8 Replay**. A PB8 result handoff keeps its validated result location server-side behind an owner-bound opaque draft ID; the browser does not receive or edit that path. Compare reads the stored fills and runs a fresh bounded native replay for the handed-off config and window. Compare refuses to report success unless a validated stored result or a runtime-distinct pinned config is present, and warns when the candle limit covers only part of a stored fill range.

### 4) Movie Builder
PB7 retains its three existing engines:

- **PBGui Simulation**: local replay with evolving grids and fills.
- **PB7 Backtest Engine**: PB7-engine fills/upcoming-fill view.
- **PB7 fills.csv (from backtest)**: visualization of recorded result fills without recomputation.

PB8 offers **PB8 Native Replay**. Its movie uses real step-aggregated candles and fills returned by the native PB8 replay. PB8 upstream does not expose a historical ideal-order trace for every frame, so PBGui cannot show exact historical resting entry/close ladders per candle. Empty per-frame order ladders are intentional. Fill-derived position annotations are available only through the displayed fill range and stop once the fill-display limit is reached.

---

## Direct PB8 handoffs
You can open the shared PB8 Strategy Explorer directly from:

- **PB8 Run**
- **PB8 Backtest**
- PB8 **Backtest Results**
- PB8 **Pareto Explorer** results

These handoffs pass the canonical config and applicable overrides through an authenticated opaque draft. If referenced sparse overrides cannot be loaded, PBGui blocks the handoff instead of opening an incomplete config. The PB8 Backtest Results handoff also retains validated stored-result provenance for **Compare** without exposing a filesystem path in the page or URL. It initially selects the result dataset's validated source exchange, the first approved coin with stored fills, and that fill's UTC time; validated dataset metadata is the fallback.

PB8 parameter fields within 5% of their active Optimize lower or upper bound are marked directly in the tuning panels. If the config has no Optimize bound for a field, the installed runtime's parameter range is used. To compare two Pareto candidates, select the first candidate, click **Pin Explorer Baseline**, select a different candidate from the same result, and open **Strategy Explorer**. The page-local baseline is cleared when the result changes or the page reloads. The owner-bound draft carries both configs and **Compare** runs both through the same native PB8 replay contract.

PB8 Strategy Explorer drafts belong to the current authenticated session and expire after 10 minutes without use; an API restart clears them immediately. Browser requests use the same-origin HttpOnly session cookie, never a rendered or stored bearer token. At most two native PB8 helper operations run concurrently. Runtime update contention or occupied helper slots return a retryable busy response. Changing config or operation controls supersedes older browser requests so late results cannot overwrite the current selection.

---

## Long/Short grid display (how to read it)
Strategy Explorer can show Long and/or Short depending on the config.

### Long
- **Long entry grid**: buy orders that open or increase a Long position.
- **Long close grid**: sell orders that reduce or close a Long position.

### Short
- **Short entry grid**: sell orders that open or increase a Short position.
- **Short close grid**: buy orders that reduce or close a Short position.

### Both sides active
When both Long and Short are enabled:

- Snapshot can show output for both sides.
- Movie Builder offers **Side** values `Auto`, `Long`, and `Short`.

Remember that PB8 snapshot closes use a separate representative hypothetical position for each side.

---

## Common gotchas

### "I don't see any orders/markers"
Check the selected market, side, and time window first:

- Analysis Time or the movie window may not overlap any fills.
- A PB8 side may be disabled by its risk/position settings.
- PB8 Movie Builder does not contain historical per-frame ideal-order ladders; use Snapshot to inspect native ideal orders for one supplied state.
- A PB8 Backtest Results handoff supplies stored-result provenance for Compare; verify that the selected fresh replay window covers the stored fills.

---

## Where to go next
- Read the tutorials in the Strategy Explorer docs selector inside the Strategy Explorer page.
