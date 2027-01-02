# AI Setup and Chat

Small local candle reads return named prices with an explicit UTC candle open and exclusive end. A candle's close belongs to that interval, not the preceding candle. Native backtest fill/equity timestamps are preserved; matching a candle to an equity change requires checking the source time convention, rather than assuming a one-minute shift. These reads never download or modify data.

OpenCode context budgets use the bundled local token estimate, including tool schemas and an image reserve. Large schema text is not counted as one token per UTF-8 byte. Actual context/output and explicit thinking limits still apply; genuinely oversized requests remain rejected.

## Download candles and start a PB9 backtest

A reviewed queue proposal creates jobs; it does not itself approve their start. With Autostart off, the AI receives the exact unstarted job IDs and must prepare a separate start proposal when execution was requested. A queue-only request stays queued. The chat shows completion monitoring only after an automatic or approved start is arranged, including approved starts waiting for CPU capacity.

An open Backtest log contributes up to 120 currently visible lines as a credential-redacted excerpt when page context is enabled. The open log's job takes precedence over unrelated running queue items. Delayed AI comparison actions remain pending while the log is open and do not pull the page into Queue or Compare. The excerpt is evidence, not the entire log or permission to start jobs.

When a local PB9 result is selected in Results, the assistant can use `read_pb9_backtest_log` to read its retained log directly. This read changes neither the panel nor the selection and does not require opening Queue. It returns a bounded redacted tail excerpt. Missing retained logs are reported for that exact result, without substituting another job.

Ask the assistant to download missing public futures candles for specific coins on Bybit or Binance. Review the exchange, coins and dates before approval. Omitting the start date requests all history supported by the existing downloader; this is not a separate remote-history lookup. Existing files are retained. The real download appears in Jobs, and completion resumes the approving chat automatically. The assistant can inspect that conversation's approved job with `get_market_data_download`, including actual local date boundaries and gaps. A successful download does not guarantee complete coverage. On shorter coverage, the assistant should ask before changing the test dates; a failed download does not establish a market's listing date.

For an already approved PB9 backtest, `get_pb9_backtest_job` reads its actual queue status. `propose_start_pb9_backtest` offers a separate review to start that exact job when Autostart is off. Shared CPU limits still apply. It does not change Autostart, start unrelated jobs or allow Loop-owned jobs. Existing result-based reruns preserve strategy settings while changing explicit dates or exchanges. Keep original results and use matching test periods for exchange comparisons.

Click **AI** once. **Opening AI…** also appears if a model check is already loading the chat components. If an error appears, click **AI** again to retry.

## Configure automatic market-data updates

Ask, for example: “Enable automatic updates for HYPE, BTC and SOL on Binance using the defaults. Show me the changes before saving.” The assistant can read and propose Coin Refresh settings for Binance USDM, Bybit, Hyperliquid, OKX and Bitget. Review the coin selection, interval, pause, timeout and lookback before approval. Existing unrelated settings, including AWS and TradFi, stay unchanged. Conflicting edits or mapping changes require a new preview.

For a broad archive, ask to enable **all current and new coins**. This activates all available mapped coins and automatically includes future mapped coins; it can increase API traffic and disk use. Multiple exchanges are reviewed one at a time. This setting always requires explicit approval, even with **Approve for me** enabled.

Saving requests a refresh; PBData must be running. It does not start the service or download the full available history. Use **Build Best 1m** for historical preparation. Refresh only covers the configured lookback and the exchange's API history limit. Check the saved Settings and the actual Status Monitor cycle before assuming downloads have completed.

## Run local PB9 tests directly

Start your message with **Run local backtests**. For example, “Run local backtests for both HYPE results with Unstuck enabled, a 20% trigger and 1% loss allowance.” PBGui applies the same edits to 1–12 standalone PB9 results and reports the comparison in this chat after they finish. If the chat just prepared two drafts, **Test both** runs that pair while the links are valid.

The command starts those local jobs even with queue autostart off. It respects shared capacity and leaves the queue settings, saved configs and cloud rentals unchanged. A request for drafts alone never starts a test.

## Unsaved PB9 backtests

Ask “Prepare Unstuck drafts for these Bybit and Hyperliquid results. Enable Unstuck, set the trigger to 20% and the loss allowance to 1%.” Each **Open** button opens a separate PB9 editor tab. The private links work for ten minutes while the API is running. Each draft keeps its result’s dates and exchange list. No config is saved and nothing enters the queue. You can also change `risk.unstuck.enabled` in a reviewed variant batch.

Adding a single result to an empty selection selects that row. Compare opens with two or more results. A failed comparison stops automatically. You can continue the chat without rewinding.

## Change PB9 configuration parameters

Independent PB9 series can contain up to 20 variants in one review. PBGui prepares every native queue snapshot before enabling the batch for starts. Autostart and the available queue slots then determine parallel execution. Cancellation or incomplete publication does not release a partially prepared series; replaying the same approved request reuses existing job IDs. More slots allow more tests to run concurrently; they do not make an individual test faster.

Ask, for example, “Rerun this backtest with balance_sample_divider set to 1. Keep everything else unchanged.” Result variants and private drafts support native PB9 parameters across backtest, bot, optimize, live, logging, monitor and inline coin overrides, including switches, text, lists and nullable values. Only explicitly requested settings change. Missing optional fields must exist in the installed native template; other defaults are not copied into the source. The AI can inspect the native field types with `get_optimizer_metadata`, `section: fields`, using pagination.

Every candidate passes native validation before a draft or queue proposal is created. Whole-number and nullable parameters also retain their declared native types. Credentials, file paths, schema identity and PBGui runtime bindings remain protected. Saved PB9 optimizer edits still require the separate user review; this does not deploy a live bot. Autonomous strategy studies retain their approved strategy-only envelope.

Changing `balance_sample_divider` does not guarantee denser output: the current tested PB9 version produced identical minute equity, fills and plots for 60 and 1. Check the actual runtime output before interpreting a difference in chart resolution.

## Strategy Explorer

Open **Strategy Explorer** under **PBv7**, **PBv8** or **PBv9**, open **AI** in that tab and enable **Include page context**. Use a model with PBGui tools and keep the tab open while it works.

- “Show me the long entry orders and explain their spacing.”
- “Run 2,000 candles, compare three values of the long position limit and leave the original unchanged.”
- “Create a 60-frame movie at five-minute intervals around the largest drawdown, then export it as MP4.”

The AI can update the open Explorer, inspect chart data and fills, and run the current **Compare** setup. Temporary variants leave the original parameters in place. Explorer edits stay in the browser workspace and never update a saved configuration or a live bot. For MP4, click **Download MP4** in **Movie Builder** after the export finishes.

## PB8 and PB9 Pareto holdouts

Each holdout uses the exchanges saved in that window. If omitted, it inherits the candidate’s exchanges. Two windows with matching dates and different exchanges produce separate tests. Full-range validation keeps its own exchange selection.

Check dates and exchanges for each candidate under **Review changes**. Window names never determine the exchange. Standalone jobs preserve coin filters, coin sources, supported numeric or boolean bot settings, starting balance and fees. Unsupported overrides block the proposal. Existing combined results require new runs for separate comparisons.

## Rotating PB9 holdouts

Open a saved PB9 optimizer with fixed dates and ask “Run five Vast optimizations with rotating holdouts and compare them.” You can add “10 USD total, at most five hours per run.”

- One approval shows all 2–10 time blocks, the combined budget and local checks. Without a total budget, the rental budget applies per run. Shared Vast settings and the saved config stay unchanged.
- Each run replaces scenarios for this experiment only. It excludes the same block on all exchanges and trains on every remaining block per exchange.
- PBGui selects up to three complete Pareto candidates per run with no reported constraint violation. Highest worst-window training CAGR wins, then smaller maximum drawdown and shorter maximum recovery.
- Once optimization settles, PBGui queues a local check of each winner on its own excluded block per exchange. Enable **Autostart** in the PB9 backtest queue for unattended execution. Keep the chat. Monitoring expires after seven days without progress.
- The comparison uses the worst training and holdout metrics. Each candidate has just one unseen block. Later blocks can be in training, so the ranking is exploratory historical evidence, not a forward test.

## PB9 optimizer diagnostics

Ask why a PB9 optimizer is finding few usable results or how different recovery limits compare. PBGui AI can check the saved training windows, exchanges, scoring, limits and parameter bounds. It distinguishes the Pareto set from the wider evaluation history. A normal Vast status check stays local. For an active job, a diagnostic can read numerical summaries from its verified worker without starting or stopping jobs.

The recovery comparison counts complete, non-liquidated candidates with positive CAGR in every scenario and drawdown within the configured maximum. It varies the recovery limit and reports the best worst-window CAGR for each threshold. Actual feasibility includes all original limits. A window with no fills is confirmed only when fill counts are available. Results from different windows or exchanges are not directly comparable. Large scans can cover only a prefix, which is marked as partial.

When the AI recommends new limits for a standalone PB9 Vast job, it can offer **Review changes** in the same reply. PBGui uses the verified settings from that job, including the training and holdout windows, even if the saved config has since changed. Check the proposed thresholds and the new name. Approval saves a separate config. Starting a job or renting a GPU requires separate approval.

If the diagnosis finds no feasible candidates and the reply contains only text, choose **Prepare config for review** or **Compare limits first**. These buttons send a follow-up request to the AI. They do not approve changes.

## AI Migration

If the original was liquidated, AI Migration compares the equity path through the preceding UTC day. A candidate must survive the crash, cover at least 90% of the original's prior days and have a sufficiently complete daily history. Lower full-run drawdown helps the score. Recent comparison windows end before the crash. The candidate's final equity, drawdown and separate recent returns cover its own run. A survivor is an alternative with different risk, not a guarantee of future survival.

Ask AI Chat to compare saved results again without scheduling jobs. For a Bybit crash check, specify the result and UTC minute. PBGui requests public one-minute trade and mark closes for up to 12 simulated linear USDT long positions. Only symbols and candle parameters go to Bybit. The calculation holds fills fixed, assumes unit contract multipliers and cannot recreate live margin, intraminute liquidations or missing trades.

When a newly approved migration finishes with a match and its chat is open, PBGui opens **Results → Compare** for the first exchange. It selects the original and the top variants. Use **Open Compare** in the report for any exchange, or ask the chat to open existing results from Run. If another backtest finishes while Compare is opening, PBGui waits for the updated results and selects the same requested backtests. This does not start new backtests.

**Backtest exchanges** lets you select multiple exchanges. With no explicit selection, Run uses the account exchange and Results uses the selected result. Each selected exchange gets a fresh original and every variant over its own full local history. Two exchanges and ten variants mean up to 22 backtests under one approval. A variant only ranks after all comparisons finish. The lowest average matching score wins, with equal weight per exchange. Chat shows that same winner against each original. Saved configs use the first selected exchange for backtest settings. The live account stays unchanged.

Choose **✨ AI** on a bot in **Run**. Select a single result in **Results** and choose **AI Migration**. PB7 can target PB8 or PB9. PB8 can target PB9. PB7 uses the official PB8 converter first. Resolve any manual review items such as HSL before continuing. Choose a standalone source with one exchange and no coin overrides. Run tests the original strategy and all variants over the same full local 1m history, from the earliest to the latest available day across active coins. By default, Results uses the selected backtest as the reference. The chat compares final equity, returns, maximum drawdown and HSL triggers side by side. A dash means unavailable. **Backtest + Create Run** creates the closest saved variant as a disabled instance for the same account. Existing instances stay unchanged.

Select the model in PBGui AI first. **Review in AI chat** opens a new chat. One approval covers one PB8 validation test or up to 20 PB9 variants per exchange and up to three new configs. The selected model can refine PB9 variants between rounds through Claude Agent, ChatGPT, OpenCode Go/Zen, DeepSeek or OpenRouter. Existing interpolation-only approvals retain their original behavior. A variant with unusable equity or too few matching days on any exchange cannot win. Other valid variants remain eligible. A study expires after seven days without progress. Fresh backtests use the configured fee overrides or exchange defaults. Only comparisons with a stored PB7 result infer fees from its fills. Unattended testing requires autostart in each participating local queue. The chat shows equity indexed to 100 and the closest match. Search for `_AI_` in the target version’s Results.

Ask PBGui AI why Update Linux failed and name the host. It checks the saved deployment recap and known error signals on this master, even for hosts outside the current selection. Raw deployment logs stay local.

Config change proposals expire after ten minutes. The card shows the local expiry time and disappears automatically. Ask for a fresh proposal in the same chat to review the change again. Expiry saves nothing.

When you approve a training baseline, backtest batch, optimizer job or AI Loop in chat, PBGui checks the queue for up to seven days. You can close the tab. Monitoring resumes after an API restart. Once the jobs finish, fail or pause, the same chat requests a report automatically. Waiting uses no model calls. The report may use model credits. Further actions still require approval.

For a local PB9 baseline, select a standalone result and tell PBGui AI which saved optimizer config supplies the training dates. Review the date-only train_ windows before approving one suite. Autostart may run it immediately. Holdout and full-range reports are excluded. The chat can read each completed window and suggest a common drawdown ceiling from the worst window plus a requested margin, subject to your cap. This leaves optimizer settings unchanged.

**One approval for several rounds.** Ask “Test this PB9 result autonomously on Hyperliquid, up to 12 local backtests, no saves.” If the result used another exchange or combined data, PBGui first tests the unchanged strategy on Hyperliquid. This counts toward the 12, leaving up to 11 variants. A failed or stopped baseline prevents the next round. For a matching single exchange the existing result is the baseline. The chat reports back when the study finishes.

Suggested replies send a normal message. A click can request the study review. Only your approval starts the study. For a short quoted invitation such as “type ‘test 4a8’”, the drawer can also show the reply as a button when the model omitted the choices.

For PB8 reproduction, select one local single-exchange PB8 result outside a suite. Try “Approximate this PB8 grid in PB9, test up to 12 local variants, compare the last 60 days and save the three closest as new backtest configs.” The retired trailing_grid_v7 is approximated with trailing_martingale. Review the mapping, initial values, ranges and saves. One approval covers up to 20 CPU backtests and up to three new configs. Autostart must be on for unattended execution. For new adaptive studies, the review pins the provider, model, account profile, reasoning setting, numeric strategy fields and maximum additional calls. Provider quota or API billing applies. Between rounds the selected model receives aggregate equity, drawdown, fill and return comparisons and proposes up to four more tests. It may change entries or exits beyond the initial values. Risk settings and runtime stay fixed. PB8 matching adds the absolute return gap over the selected window (default 60 days) to the score when available. Invalid or interrupted decisions halt the study without automatic retries. Older interpolation-only approvals keep local interpolation. A provider failure never switches models or silently substitutes interpolation. Changing the chat model after approval does not change the study model. A stopped job ends further rounds. Keep the conversation available for monitoring for up to seven days.

PB8 matching minimizes the average absolute daily log equity gap plus the final gap, twice the absolute drawdown difference and the average return difference across available 7, 14, 28, 60 and 90 day windows. Equity is rebased on the first shared day. PB9 improvement rewards relative log growth and penalizes excess drawdown twice. Ask for fill totals by type and HSL triggers separately. The comparison uses the same history for selection and evaluation. Live bots and the original config stay unchanged.

Ask PBGui AI to test 1–12 changes to a selected standalone PB9 result. Each variant can combine up to 12 numeric strategy, risk or entry cooldown edits and the trailing martingale EMA gate mode. Review the old and new values and any optimizer-bound warnings before approving the batch. Queue autostart may start jobs immediately. Stay on Queue to compare completed variants with the original automatically. The original and search bounds remain unchanged.

On **Backtest → Results**, ask “Show results containing HYPE or ETH”. AI checks the coin list of each result and keeps your other filters. Ask “Clear the coin filter” to remove just that restriction.

Ask the AI to show results from the last 2 days with Gain > 5. It can apply time and numeric filters together and confirm the applied filters and matching count directly. Counts are provisional while results are still loading. Last 2 days means the last 48 hours; request explicit dates for whole calendar days.

For one normal PB8 or PB9 optimizer, ask the AI, “Start this run on Vast for up to 5 hours at no more than USD 0.30 per hour and USD 5 total.” Check all three values in the single start approval. The clock starts at rental acceptance or confirmed GPU handover and includes setup. The total budget includes the transfer reserve and can stop the run earlier. Unspecified limits inherit saved defaults. Other jobs, Auto rent and the concurrent rental cap stay unchanged.

For a normal PB8/PB9 optimizer on Vast.ai, you can request convergence settings for that job only: `convergence_min_exact`, `convergence_patience` and `convergence_tolerance_pct`. For example, request 32768 minimum exact evaluations, 32768 patience and 0.2% tolerance. The approval review shows the effective values; shared Vast preferences and saved configs stay unchanged. Omitted fields inherit the saved preferences for the selected PB version. `stop_when_no_improvement` explicitly enables or disables the detector. Budget, time and the iteration safety ceiling still apply; reaching one of those limits does not prove stagnation.

When an older saved PB9 optimizer config is rejected by the native validator, AI config reads try the official converter in a disposable working copy and validate the result again. The assistant receives the converted fields, changes, warnings and fresh backtest/optimization requirements. The saved original stays unchanged. New AI Loop proposals capture that same converted input and include its migration changes in the approval preview; reading does not save a config, queue a job or start a rental. If migration requires an explicit risk-memory choice or cannot complete, use **Migrate** to review the report and choose the missing policy.

To save a validated replacement over an older native-rejected PB9 optimizer config, request a reviewed config-save proposal. Its comparison shows the original authored values, including removed/renamed fields. Opening the review does not save anything; only explicit approval writes the validated replacement. Existing GUI/holdout metadata stays preserved, and changes to any source-bundle file invalidate the proposal. A save does not create a Loop or start a rental.


AI Loops also accept OpenRouter general chat models. They use the same owner-bound evidence dialog, required context capacity, native configuration validation, training/holdout separation and recovery policy. Paid OpenRouter models require confirmed token and USD limits per decision, bound to the selected model and quoted prices; every full request is reserved before sending, including advertised request/cache-write charges. Free models retain the same context and evidence checks. The owning model’s data-collection permission remains enforced; no OpenCode key or alternate model is used.

For paid OpenRouter and OpenCode Zen models, enter positive **Token limit per AI decision** and **USD limit per AI decision** values and enable **Confirm paid decision limits** in the Loop editor. When creating or queueing the Loop, PBGui binds that confirmation to the selected model and current quoted prices automatically. Changed models, prices or limits require a renewed confirmation before starting.

PB9 Optimize supports native config, result, Pareto, source and metric reads and
reviewed optimizer suggestions. Open **PBv9 → Optimize** for the shared **AI Loop
Template**, **AI Loops Config**, **AI Loops Queue** and **AI Loops Results**.
PB9 uses its own definitions and history, the installed native metric catalog and
Global/Portfolio/Long/Short policy. Approving an optimizer suggestion saves it;
starting a Loop requires its separate explicit execution and budget authorization.
See [PB9 Optimize](55_pbv9_optimize.md) for verification limits.

In **Optimize → Results**, **Include page context** sends the selected runs with their result IDs, even when names match. The drawer shows how many runs are included. For more than 256 selections, compare in batches of up to 256.

In **Backtest → Results**, ask “Select all liquidated results” to replace the current selection with every result marked as liquidated that matches the active filters. This includes rows outside the visible area. If there are no matches, the selection clears. Compare stays closed unless you already opened it. No backtests are deleted.

Ask “Show only the selected results” or “Show only the liquidated results” to change **Filters → Show** without changing the selection. Other filters remain active.

With **Include page context** enabled, selected PB7/PB8/PB9 Backtest Results (including AI Loop comparisons) are sent as up to eight exact result references. Selection is collected again for each message, so the assistant can resolve “the selected result” even when names repeat. Host paths are not included in these references; existing read checks and change approvals still apply.

The assistant can read a selected PB9 result's actual native equity/balance curve, scalar metrics and bounded fill samples using the same **get_backtest_projection** tool as PB7/PB8. PB9 reads its NPZ artifact through the existing native chart reader. The curve is evenly sampled to at most 1,000 points, retaining the first and last points when at least two are requested. It is a sampled curve, not every candle or an image of the chart; use native metrics for exact drawdown. Missing equity is reported as unavailable. Reading does not launch backtests or change results.

**get_backtest_result_config** also reads the exact executed PB9 config from the selected historical result, including Global/Portfolio settings and sparse side overrides. It supports both flat records and native result envelopes without migration against today's runtime. Credential fields and host paths are removed. The assistant can compare EMA distances, order sizing and risk parameters directly instead of guessing from curves.

PB9 metric projections include definitions for time-weighted mean fill gaps and holding durations. These are duration-weighted values, not ordinary arithmetic means; long gaps or holdings receive greater weight. Native numbers are preserved. Fill rows are bounded samples: when truncated, they cannot establish full-run counts, mean gaps or holding durations. An entry fill can also be an addition to an existing position.

For questions about a Loop changing its search settings, the assistant can read the exact owned run's **review_context**: recorded original request, goals, research mode, initial optimizer filters and paged optimizer changes. Supply `loop_id`; `history_offset` and `history_limit` (1–10 rounds, default 5) select history pages. Missing requests and incomplete change values are marked explicitly. Initial filters are not automatically fixed requirements. Training constraints must be checked against the matching training windows; Full Time Range/Holdout reports do not prove a training-limit violation. These reads grant no new permission, change no run and expose no observer reports.

**optimizer_rounds** adds the retained executed filter/scoring state for those rounds. Computed **filter_transitions** identify activations, deactivations and threshold changes between consecutive single-trial rounds, with explicit displayed round numbers and operation IDs. They are unavailable across missing snapshots, gaps or parallel trials. Stored **history.optimizer_changes** compare each trial to the initial config; they are not changes since the preceding round. Recorded AI reasons can also discuss a future experiment and must not be used as the configuration timeline.

For native PB9 Loops, write a numeric hard drawdown ceiling explicitly, for example **Drawdown <= 20% in every training window**. Common English/German maximum-drawdown forms with a fraction or explicit percentage are recognized. The definition preview shows the derived **hard_cpu_constraints**. Before optimizer work or a GPU rental can start, the interpreted CPU rubric must contain a separate rule with the exact ceiling; dropping or changing it blocks admission, including Start/Resume of older runs. CPU qualification checks every training report independently. Ambiguous units, conflicting caps and observer-only limits require clarification; this is not a general natural-language contract parser. Other initial optimizer filters remain adjustable within reviewed goals. Detailed reads expose the required ceiling, current CPU rubric and **pending_interpretation**, **validated** or **blocked** status. Existing results are preserved; an unsafe old rubric is not silently rewritten.

For a selected **PB8** result, ask the assistant to backtest its configuration again with explicit dates and exchanges, or request the full locally available period. The assistant can read candle inventory and prepare one approval with one separate job per exchange. The executed strategy, risk settings, coins and coin override files are preserved. The preview shows the source, dates, exchanges, job count and whether approved jobs may autostart. Approval queues private snapshots through the normal Backtest queue; it does not modify the source result/config or any AI Loop. Existing Suite windows are removed from these independent continuous-period reruns. Repeating the same approval does not create duplicate jobs. No optimizer or Pareto candidate lookup is necessary.

Claude Loop decisions use the native SDK's structured output with a JSON schema for the current stage. The SDK validates the result and requests corrections when needed; PBGui accepts only its structured object, never final free text. Missing or invalid structured output pauses the Loop with **Claude did not return the required structured decision.** Evidence, configuration and budget checks still apply independently. Contract failures retain bounded rejection diagnostics without storing the model response or prompt. This does not start a replacement run or change rental limits.

After you confirm an action, its review card disappears immediately while **Applying approved action...** shows that execution is pending. Completion or failure appears when the server replies. Cancelling the confirmation keeps the pending review available.

Native PB9 EMA Anchor Loops protect explicit numeric search ceilings stated with the exact parameter name, for example **base_qty_fraction <= 0.10; entry_qty_exposure_coefficient <= 0.75**. The definition preview and detailed **review_context** expose **protected_search_constraints**. These fractions/coefficients are not percentages of account margin. Seeds, search endpoints, runtime pins and coin/scenario overrides must remain within the reviewed ceiling. Parent-policy replacements cannot restore unverified defaults. An initial upper bound of 0.08 may expand to a reviewed ceiling of 0.10; at that ceiling the boundary is protected and outward proposals stay within it. Qualitative wishes and initial bounds alone do not create protected ceilings. Include both numeric statements in the complete original Loop request. Unsafe work is blocked; existing configurations/results are not silently clamped or rewritten.

### Verified Vast host decisions

For an explicit host block/unblock request, the assistant prepares a proposal for the exact open cloud log or an owner-verified Loop job. The review names the job, lease and physical Machine ID. **Approve** applies an explicit Boolean rather than toggling a button. Existing rentals and optimizers continue; only future rental eligibility changes. The completion reports historical execution separately from freshly read exclusions. A changed host decision or target invalidates an older proposal. Unknown legacy targets and storage errors are reported without claiming success. After a lost response, verify local status instead of repeating the write. See the [Vast guide](48_vast_gpu.md#verified-host-exclusions-in-ai-chat).

If the approval response is lost, the drawer automatically reads that exact owned host proposal instead of sending another approval. You can also ask the assistant to verify the same proposal; `get_vast_host_action_status` is read-only and bound to the current conversation. An unfinished proposal is not proof of execution. A committed host action remains historically successful even when later journal/history persistence needs recovery. Failed actions remain visibly failed even if the assistant's explanatory continuation is already running.

### Replace GPU and continue loop

Replacement keeps the PB8/PB9 generation of the preserved input for GPU-profile validation, offer selection and rental creation, including recovery after an API restart. A correctly prepared PB9 successor must not be filtered against a PB8 image. Existing approved replacement operations continue on retry after the fix; no new Loop, extra budget or wider host eligibility is required.

For an explicitly approved same-Loop replacement, total-budget admission counts the confirmed-deleted chain's conservative costs (including retained transfer reserves and provider billing) plus the successor budget. It does not count both the old full allowance and that same replacement again. Unknown obligations, unrelated rental reservations and a reduced total cap still block spending. This does not raise the total authorization or make deleted rentals free. Budget/input wait reasons retain their specific diagnostic codes.

Chat Activity identifies support operations separately: source search, source read, diagnostic read and optimizer ownership inspection. Completed reads show returned counts and verified relative source filenames. AI Loop reads summarize the recorded state and GPU-replacement step, including whether an error is recorded. These are tool facts, not private model reasoning. Raw queries, source/log text, credentials, arbitrary error reasons and host paths are excluded; existing Activity history and navigation are retained.
For an owned PB8 Vast Loop, the native `propose_ai_loop_gpu_replacement` capability prepares a review of one `loop_id` and current `worker_id`. Approval publishes durable replacement intent; it does not create a new Loop or change objectives, frozen input, baseline or incumbent. The review identifies the rental, chain-local excluded machines, in-flight work loss, charged attempts, remaining budget and original deadline. Capacity/limit waits and provider failures remain visible in the same Loop. Acknowledgement recovery after an API restart reuses already committed intent without renting twice; interruption before intent was committed requires a fresh review. This is separate from replacing an entire Loop on an existing rental. See the [PB8 Optimize guide](43_pbv8_optimize.md#replacing-a-gpu-within-the-same-ai-loop).


## AI Setup

### DeepSeek — direct API

PBGui loads model names, context windows, output limits and supported reasoning levels directly from the authenticated DeepSeek `/models` API. The existing Setup, Chat and AI Loop selectors use those reported levels; **Off** disables thinking and **Standard** leaves the provider default unchanged. Connection tests also send the selected level. Missing metadata is left unknown and unavailable models are not added from a static list. Screenshot support follows the API-reported image input capability. Paste, drop or attach images through the normal chat controls; PBGui sends bytes from its private image store as inline image content, never local paths or public image URLs. Text-only models reject image messages. See the [model catalog API](https://api-docs.deepseek.com/api/list-models/).

Open **Information → AI Setup → DeepSeek**, enter a key from <https://platform.deepseek.com/api_keys> and select **Connect**. PBGui verifies it with the read-only `/models` endpoint and stores it in a separate owner-only credential file. **Disconnect** cancels your DeepSeek chats and removes only this key. In **Models and tests**, select **DeepSeek** and a model, then **Use for new chats**. **Test connection** sends fixed synthetic text without tools or conversation data; it can consume API credits.

Direct requests use `https://api.deepseek.com/v1/chat/completions`, streaming and the normal reviewed PBGui tools. Reasoning content is retained in the native tool exchange; Activity indicates reasoning and answer text streams into the chat. Raw reasoning is not shown or stored as the final answer. Image history, previews, retry and deletion use the same owner-scoped storage as the other chat providers.

AI Loops can select DeepSeek through the same model settings. The existing 256k Loop minimum is checked against the context size reported by the API; missing context information does not qualify a model for Loops. The isolated Loop dialog exposes only its read-only evidence tool, not normal chat actions. DeepSeek bills API usage directly. The chat shows the actual account balance per currency from `/user/balance`, updates automatically and reloads it after a completed turn. This balance is not a per-chat cost estimate. Existing Loop execution/rental limits still apply. Synthetic live API checks verified Off, imported assistant history, native streaming/tool follow-ups on both current models, and image input on Flash; no private conversation data was sent.



The context ring and **Last call** counters use DeepSeek’s reported prompt/completion tokens and the API-reported context window; unavailable telemetry stays unknown. Cached-input and reasoning counts appear in the token details when supplied. These are last-request counters, not a sum of all billable calls in the turn. Before long histories reach the adapter limits, PBGui automatically asks the same selected model for a tool-free summary of older turns, preserving recent messages and image observations. That extra API request is billed by DeepSeek. The summary is private, persists across restarts, is sent as untrusted historical reference, and grants no action permissions. It does not replace visible messages. Rewind or changing provider/model clears it; a cancelled summary retains the previous memory. If optional summarization fails and the intact history still fits the adapter/context limits, the normal reply continues with that history; summary retries pause for five minutes, including across reloads. Missing image files still produce a clear chat error.

DeepSeek web research uses the same approved, isolated workflow as OpenCode: the selected DeepSeek model plans bounded public queries, Exa receives only those queries (no DeepSeek key, chat history or PBGui page context), and the same model writes a sourced report from public evidence. The review shows the exact prompt and fixed instructions before anything starts. Cancel, disconnect and API shutdown stop owned jobs. Results and optional Jev/final analysis remain display-only; reading research keeps the chat analysis-only.

DeepSeek requests are capped at 32,768 output tokens (including reasoning), independently of the larger maximum advertised by the model API. SSE framing has a separate bounded byte budget; decoded content, individual events, tool arguments and stored history remain bounded. Interrupted generations are rejected in Chat, AI Loops, research and summaries before accepting final answers or executing tools. DeepSeek Chat has a finite 15-minute total tool-turn deadline and a 120-second stream-read timeout; other providers retain their existing deadlines.

AI Loops account for acknowledged interrupted replies before entering the existing repair path and clear the pending call reservation. Truncated research reports remain available as incomplete inspection results; they are not accepted as complete or forwarded to Jev.

### OpenRouter — chat models and Jev

In the model browser's **Table** view, click **Model name**, **Input / 1M**, **Output / 1M**, **Context** or **Released** to sort by that column. Click again to reverse the direction; the arrow shows the active order. Prices and context sort numerically, and unavailable values stay last. The sort menu and List view use the same order, which survives reload without changing the selected model.

Filters affect all result rows, including the selected model. If it does not match, its selection remains visible above the results without adding an out-of-order row. Changing the sort order returns to the start of the results.

New models start with provider data collection blocked; an existing saved model-scoped permission is reused. If OpenRouter explicitly rejects a test because of its privacy/data-policy filters, PBGui asks whether to allow collection for that model. **Keep blocked** sends no retry and saves no permission. **Allow and test again** saves consent and retries the fixed test once; it may consume credits. Permission allows providers to store future chat content, images and tool results and potentially use them for training. It is scoped to your owner, current key and exact model version. Account privacy restrictions still apply. After approval, **Disable provider data collection** remains available to revoke it. No catalog-wide checks, endpoint privacy column or background probes are used. Hidden search fields do not filter small catalogs when switching providers. If only the tool probe fails and you decline data collection, the successful chat result remains available with tools disabled.

**OpenRouter** is one connection with two kinds of models. **Jev** remains the structured decision model with its reviewed transfers and USD limit. All other models listed there are ordinary chat models and use your OpenRouter credits directly. PBGui's Jev USD limit does not apply to them; use the spending limit of your OpenRouter key.

The model list comes from OpenRouter's current catalog and is searchable once it is long. PBGui hides automatic routers, aliases, batch variants, expired models and models without bounded text output, so a selected model is never replaced by another one. Provider, authentication, credit, rate-limit and availability errors are shown without switching model or provider. If the catalog cannot be loaded, Jev stays available.

Every new model starts as **Chat only**. Choose **Test model** or **Test connection** to run a fixed chat request and a synthetic tool roundtrip; neither uses PBGui data, tools or a conversation, and both consume credits. Only after that roundtrip succeeds can PBGui tools be sent to or run for this model. The result applies to your account, your current key and the exact model version. Replacing the key, **Disconnect** or a new model version removes it. A passed test proves compatibility at that moment, not for every later provider route: each response is still validated, and the usual approval rules and limits apply.

**Effort** lists only values the model reports. **Off** appears only if reasoning can be disabled; **Standard** keeps the model default. A chosen setting is only sent to providers that support it, otherwise the request fails instead of ignoring it. Images require a model that reports image input.

Replies stream in the chat and **Stop** closes the request. Some upstream providers keep processing and bill the full response after a cancelled request. PBGui accepts a reply only after the stream has finished completely. If it fails after partial output, that output is discarded and no tool runs. Chat requests use the existing limits for history, output (32,768 tokens including reasoning), 15 minutes per turn, tool rounds and tool results; there is no automatic context summary.

By default PBGui asks OpenRouter to use only providers that do not collect prompts (`data_collection: deny`). This can make some models unavailable, and it is **not Zero Data Retention**. Check the provider terms before sending sensitive data.

After an explicitly rejected model test, confirming **Allow and test again** permits providers to store submitted chat content, images and tool results and potentially use them for training (`data_collection: allow`). The visible permission applies only to your PBGui account, current OpenRouter key and exact model version. It survives reload and API restart; reconnecting, disconnecting or changing the model version ends it. **Disable provider data collection** revokes it without another confirmation. Requests recheck the permission before sending, including tool/probe follow-ups; requests already sent cannot be recalled. Changing this permission clears the model's tool approval: run **Test connection** again. Jev is unaffected. OpenRouter account privacy and guardrail restrictions still apply and may need to be changed at OpenRouter; this option cannot override them. Saving permission does not itself send a model request; the explicitly approved retry may consume credits.

For endpoint failures, PBGui classifies OpenRouter's reported cause when recognized: privacy/data-policy restrictions, missing tool support, unsupported parameters or missing model endpoints. Privacy errors point to OpenRouter Settings → Privacy; PBGui does not automatically weaken its policy. An unrecognized error remains explicitly unconfirmed. Raw provider messages are not displayed because they may contain prompt data.

### Claude Agent — Claude subscription

Claude can also drive **AI Loops** using the same selected model and effort. Loop decisions use an isolated SDK dialog with the read-only `loop_evidence` tool and the SDK format tool for submitting the final structured decision. Normal chat actions and approval tools are unavailable there. Queuing, starting and rental limits still require the existing reviewed user approval. Model context must be at least 256,000 tokens; PBGui reads the actual native metadata instead of assuming a model's capacity. Stop/shutdown cancels the owned process and preserves uncertain requests for the normal recovery workflow.

Open **Information → AI Setup → Claude Agent** and choose **Sign in with Claude**. Open the native Anthropic sign-in link when it appears and sign in with your own Claude account. If Anthropic displays a one-time code, paste it into **Sign-in code** and choose **Complete sign-in**. The code is forwarded to the pending native login and is never saved. Each PBGui user has a separate native profile; existing terminal logins and legacy API-key files are not imported.

The official Python Agent SDK and its bundled native Claude Code client are installed with PBGui's normal Python requirements in the existing PBGui environment. Node.js, npm and a separate provider environment are not required. Existing native account profiles are preserved. Native account availability determines the model choices. PBGui never falls back to an API key. If the saved Claude version disappears from the SDK catalog, the chat drawer selects and saves the newest higher version of the same family and displays the change. It never downgrades or switches families. PBGui does not install packages during login or chat.

The model lists show the concrete names and versions reported by the SDK, including Opus and Fable when advertised. Duplicate aliases such as **Default (recommended)** are combined with their concrete model; they do not hide that model's name. Availability can differ from the Claude website. Fable may draw on separate usage credits depending on your plan; selecting it through the SDK does not show Anthropic's interactive credit-consent prompt. Check your Anthropic usage settings before testing or using it.

Choose **Test model → Test connection** for a fixed synthetic request without conversation data or PBGui tools. Then choose Claude Agent and a model in **Models and tests** and select **Use for new chats**. The drawer offers the same PBGui capabilities and reviewed action proposals as other providers. Paste or attach images to include them in the conversation. Streaming, Stop, saved history and provider/model restoration use the shared chat workflow. Subscription usage limits are unavailable; PBGui does not estimate remaining allowances.

Normal Claude chats time out after three minutes without text, tool requests or completed tool responses, with a maximum duration of 30 minutes per turn. Active multi-step configuration work can therefore continue beyond three minutes. **Stop** remains available. Explicit AI Loop decision time limits and the 64-tool limit remain unchanged.

**Disconnect** stops Claude turns for your account and signs out through the native client. Saved conversations remain readable. You are responsible for account eligibility, provider terms and usage settings, including any extra-usage billing enabled with Anthropic. A successful connection does not guarantee unlimited or free usage.

### Other connections and shared controls

The **ChatGPT**, **OpenCode** and **OpenRouter** connection cards each offer **Test connection** with a visible test-model picker and an inline result. ChatGPT uses the profile selected in that card; OpenCode lists Zen and Go separately. These buttons make the same isolated fixed-input request as **Test model**, using default reasoning/speed, without changing your default model or any conversation. Tests may consume provider credits; Jev retains its configured cost guard. Provider errors are shown without falling back to another model/provider.

Short explanations appear as tooltips on dotted-underlined field labels: hover, focus with the keyboard or tap to read them; Escape closes them. For connection tests, use the **Test model** label above the selector. Action buttons do not open help. Longer instructions are in Guide. There are no inline help expanders.

Open **Information → AI Setup** to configure ChatGPT profiles, OpenCode and OpenRouter credentials, model defaults and GitHub issue publication. The previous full-page chat URL now opens this setup page. Conversations remain in the global **AI** drawer, available on every page; **Open AI Chat** opens it from Setup.

Use **Models and tests** to select a provider/profile, model, reasoning effort and advertised speed. **Use for new chats** saves the owner-specific default without changing existing conversations or running AI Loops. **Test model** sends one fixed synthetic request using the chosen selection. It creates no conversation, sends no page context, source or diagnostics and exposes no PBGui tools. Tests consume provider credits; Jev uses its native decision endpoint and the saved preflight cost limit. The reply and elapsed time appear on this page.

The sidebar switches between setup areas. Browser reload restores the selected area, profile, model, effort and speed. Connection/usage updates run automatically while visible and preserve in-progress edits. Keys and tokens use password fields, are cleared after submission or leaving the page, and never enter navigation state or chat messages.

## Images in chat

Paste a screenshot into the message field (Ctrl+V / Cmd+V), or drag PNG, JPEG or WebP files onto the chat. There is no upload button. Up to five images of 4 MiB each can be attached per message. Check the previews and remove unwanted images before Send. Images alone can also be sent.

Sending shares the images with the selected AI provider so it can inspect the actual screenshot. Use ChatGPT, Claude or an image-capable OpenCode/DeepSeek/OpenRouter chat model; Jev does not accept images. Unsupported models fail explicitly instead of continuing without the images. Images stay in the private, owner-scoped chat history across navigation and API restarts, with a 20 MiB image limit per conversation. Deleting or automatically pruning a conversation removes its stored images. Unsent images stay only in the current browser tab. They are not automatically published on GitHub.

## Debugging and GitHub issues

In **AI Setup → GitHub issues**, **Check permissions** rechecks the saved token/account, effective `public_repo` permission (also included in `repo`), and whether the public target repository accepts issues. It uses GET requests only and creates no test issue, repository or attachment. Missing scope headers remain unverified; expired/revoked tokens and missing scopes are reported explicitly. This is a point-in-time permission check, not a guarantee of a future write or attachment upload. Scope checks use GitHub's documented [OAuth scope response headers](https://docs.github.com/en/apps/oauth-apps/building-oauth-apps/scopes-for-oauth-apps).

Describe an error or feature request directly in AI Chat, in any language. A concrete product wish such as “This period selector should also offer Year and All time”, together with the page context or a screenshot, is enough for the AI to prepare an English feature-request review; you do not have to mention GitHub. Preparing the review publishes nothing. Only Publish issue sends it to GitHub. Existing supported configuration actions still use their normal tools, and diagnosis-only questions do not automatically produce issues. For example: “Investigate why the service status is wrong and create a GitHub issue” or “Create a feature request for yearly and all-time dashboard ranges.” No visit to Debug export is required.

With a tool-capable model, the assistant can inspect bounded, redacted local diagnostic records/logs and installed PBGui source. Relevant evidence is sent to the selected AI provider. It distinguishes observed behavior, likely causes, missing evidence and proposed fixes; these read tools do not execute tests or change the application. Ask for diagnosis alone if you do not want an issue.

For a local PB8/PB9 optimizer that shows **error** while its process may still be running, ask the AI to inspect the local optimizer process. The existing support tool accepts `tool="inspect_optimizer"`, explicit `version="v8"` or `"v9"`, and the exact queue filename in `path` (from the diagnostic queue catalog). It reads queue/runner/ownership records and uses the same PID, creation-time, Python-flag and exact argument checks as the queue verifier. Results contain check names and reason codes, never command-line values or environment variables. Evidence retained before PID ownership removal is historical and timestamped; current checks are a separate point-in-time sample. Missing earlier evidence cannot prove why an old job failed. These reads do not reconcile the queue, start helpers or stop processes, and require no GitHub connection. The installation inventory also includes PB9.

Open **Information → AI Setup → GitHub issues** and connect your account once using the password field. Never paste the personal access token into a chat message. The same encrypted, owner-specific GitHub connection is used by the support dialog. The token needs `public_repo`; it stays on the PBGui server and is never sent to the model.

The assistant prepares a clean English title and body. Click **Review changes** to inspect the exact public issue, then **Publish issue** to create it in `msei99/pbgui`. Nothing is published just by describing the problem or generating a proposal. If you request diagnostic attachments, they are encrypted for PBGui support and hosted as release assets in your public `pbgui-support-assets` repository; this is shown in the review. The chat workflow currently prepares text and optional server diagnostics; use the support dialog when selecting screenshot attachments.

After publication, the chat provides the issue link. If the response is uncertain, ask the assistant to check the publication receipt and resume that same review; it checks for the existing issue instead of blindly creating a duplicate. API-interrupted approvals are marked interrupted and are never automatically replayed. GitHub connection status updates automatically when returning to AI Setup or the browser tab.

New AI Loop requests create fresh definitions by default. Chat tools bind the original user message verbatim to a new reviewed definition. If you explicitly ask to start a saved definition unchanged, the chat can instead prepare a queue/start proposal with `reuse_existing=true` and its exact name/revision. This preserves the saved goals, presets, targets, training/holdout windows and Loop limits without saving or creating a definition. Review the displayed saved goals, current AI selection and rental settings before approving. The full definition is checked again at approval; already-used revisions remain single-use. New objectives still require a fresh definition or a reconciliation save proposal with complete fresh settings. Current PBGui default instructions are used; old custom Loop instruction versions are not inherited. A changed user request invalidates the start proposal. Only the selected optimizer bundle supplies starting data/configuration.

AI Loop reviews name each changed setting and show whether approval saves a definition or starts/replaces a run. Long text is expandable; **Save definition** starts no jobs or rentals.

**Voice input** requires HTTPS or localhost. Click the microphone next to **Send**, grant microphone access and choose a language or Auto. Select your microphone and check that its level changes as you speak. A pause of about one second adds your words to the draft. Click the microphone again to finish, review the text and use **Send** or Enter. Recording stops after two minutes, when the drawer closes or when the tab becomes hidden.

For hands-free sending, enable **“Send message”** during recording. Dictate your message, wait for the text to appear, then say “Send message” as a separate sentence. In German say “Nachricht senden”. The checkbox resets after each recording. Silence alone never sends a message. For important actions, check hostnames and numbers before sending manually.

When numbered VPS names are similar, voice sending asks you to confirm the digits. Say “zero two” for manibot02, check the corrected draft and repeat “Send message”. For multiple targets stop recording and send manually.

**AI Setup → Voice** defaults to Faster Whisper on the PBGui server. Use **Find language** to search by language name or code. For Swiss German, compare German and Auto on the same recording. Support varies by model and provider. Spoken send commands remain in English and German.

**Local models** lists Base, Small, Medium, Large V3 Turbo and Large V3, along with the server CPU, CUDA availability and free disk space. **Default** marks the saved local default. **Download** fetches a model from Hugging Face. The full download size is an estimate. The bar tracks transferred model bytes and indicates gaps in progress reports. **Rescan** checks the cache again.

**Delete** removes a model for all users on this server after confirmation. The dialog estimates how much space will be freed. Shared files are retained. Switch to another default with **Save defaults** before removing a saved local default. Deletion is blocked during local transcription and downloads.

For **GPT-Transcribe**, store an OpenAI API key on the server with **Save key**. Use **Record → Stop** for a sample of up to 25 seconds. **Test local** and **Test GPT-Transcribe** compare the same sample without sending a chat message. Cloud tests and OpenAI dictation send audio to OpenAI and incur separate API charges. Sharing VPS names as spelling hints is optional. **Save defaults** applies changes to the next dictation. **Remove key** restores local recognition.

Master installations and updates install the speech libraries automatically. Choose **Download** for your first local model under **AI Setup → Voice**. OpenAI transcription needs no local model.

In **VPS Manager**, enable **Include page context** and name the host and action. For example, “Update PBGui on the local master” or “Update PBGui sequentially on node1 and node2”. The local master is separate from remote rollout targets. If several hosts have the master role, specify “local” or a hostname. For Linux updates, say whether to reboot.

The AI can open versions and logs, select a branch or commit, edit setup fields, prepare firewall changes, open SSH key review, and use enabled update and reboot controls. Some actions start immediately. Enter passwords and private keys yourself and review confirmation dialogs in PBGui.

Ask “Check the update status on node1” for the current snapshot. A click alone does not show whether the job started. For failures, the AI can check saved Ansible recaps and recognized error signals for a deployment or an individual remote run. Local command logs cover the latest retained execution of that command. Status checks require the page to be open and connected.

For bot diagnostics, the AI can list retained current/historical log files across monitor-discovered VPS hosts and local runtime, then read actual server-side text without controlling the Log Viewer. Literal searches inspect the file beyond its visible tail. Results include file/host, returned timestamps and truncation/coverage limits; inaccessible files produce an explicit error. Deleted logs and unobserved hosts are outside the inventory. A tail, truncated results, or an empty remote search do not establish that no trades occurred throughout the bot's history. The AI must distinguish current blockers from proven historical causes.


Clarification comes before review. While a question is unanswered, the AI cannot create approval proposals. If a further clarification is needed after a proposal was prepared, the pending proposal is withdrawn; after your answer, the AI can prepare the complete proposal again.

If a tool fails while the model continues, Activity shows **AI continuing after [tool] error** and the safe reason. This does not mean the chat stopped: the model can correct its request and try again. Later success is shown separately. Safe validation reasons are also recorded in `PBGui.log`.

For optimizer training/holdout setup, the AI passes scenario-generation parameters separately to the save proposal. PBGui creates the training suite and protected holdout provenance, and includes the scenario changes in the approval preview. Arbitrary GUI metadata remains blocked. Saving still requires approval and does not start a Loop by itself.

To reuse an existing optimizer Suite, ask the AI to keep the selected result's strategy and copy the complete Training/Holdout plan from the exact original optimizer run. PBGui imports its saved windows, base dates, base exchanges and reducer without regenerating them. An individual Holdout backtest alone does not contain the original training suite; the AI must identify the original run first. The save proposal shows the window changes and still needs approval.

The AI can read local candle inventory for selected coins and exchanges: actual stored start/end dates, dataset/timeframe, coverage and missing days from Market Data and the live candles and candle stores of PB8 and PB9. Prepared backtest datasets are left out because their gaps are filled. It uses this evidence when choosing training and holdout periods. This read starts no downloads; date boundaries alone do not prove uninterrupted coverage or the full history available remotely.

Opening or reopening the AI drawer restores the saved conversation and keeps its messages visible without sending a new question. Running requests continue updating automatically.

Activity and streamed ChatGPT assistant text appear chronologically inside the chat directly after your latest request while the AI works and collapses when the response finishes; expand **Activity** to inspect it again. The header's context ring shows the last reported token usage against the model's context window when supplied by ChatGPT. Hover over it for token counts. **—** means the provider has not supplied usage data; it is separate from your account's weekly usage limit. The ring updates automatically as usage is reported and may decrease after context compaction. After an API restart, it waits for fresh runtime telemetry.

Provider, ChatGPT profile, model, reasoning effort and speed are saved automatically per PBGui account. They survive page changes, browser reloads and API restarts. Restoring an older conversation keeps its transcript but does not replace your saved model selection. If the saved model becomes unavailable and no same-family Claude upgrade applies, select a model explicitly. New AI Loop runs and **Continue** use this current selection; existing runs keep their recorded model.

If the selected provider is not connected, AI Chat shows a connection hint for AI Setup and does not request its models. On initial load, an available connected provider is preferred. Starting a new chat keeps the connection hint visible until a provider is connected.

Stop also works while a new conversation is still being created. The pending prompt is not sent when the delayed creation response arrives, and the composer becomes available again.

## Reading Run and Backtest inputs

The assistant can read saved PB7/PB8 Run configurations, saved Backtest configurations and the exact configuration used by a listed Backtest result, as well as the existing optimizer and result projections. This includes `live.approved_coins.long` / `.short`, ignored coins, trading parameters, backtest settings, available overrides and non-secret GUI metadata. It uses the selected page entity directly; you do not need to paste stored coin lists. Searches and pagination are available when the name is unknown. Reads do not save configurations, start bots or queue jobs.

Credential fields such as passwords, API keys, private keys, tokens, cookies and authorization data are removed recursively. Credential stores and arbitrary filesystem paths are not readable through these tools. A config read returns the saved version; unsaved editor changes may differ. For web research, the assistant reads the local inputs first and prepares the relevant public information for your normal inline prompt approval. Creating that preview does not query the running model or start research.

## Isolated web research

Ask for internet research in the normal chat input, in the global AI drawer. The assistant prepares a public-information-only prompt directly in the conversation. There is no separate research input or window. Review the exact prompt and expandable fixed instructions, then choose **Approve research** on that message. To revise it, ask in the normal chat; a new proposal replaces the pending approval. **Reject** dismisses a preview and **Cancel research** stops a running job.

The conversation's configured provider, model, ChatGPT profile, effort and speed are pinned. Isolated research supports **ChatGPT, Claude Agent, OpenCode Go/Zen, DeepSeek and OpenRouter**. ChatGPT uses its isolated native web-search runtime. For the other providers, the selected model prepares public search queries, PBGui retrieves public evidence through Exa, and the same model evaluates the results. The reviewed instructions disclose this search service; model credentials, chat history and PBGui context are never sent to Exa. Native Claude calls have no action tools. OpenRouter uses its own key and model-scoped privacy routing; Jev remains an optional separate classification step. Research must actually retrieve sources, and provider failures never switch models or silently produce an unsearched report.

Technical separation happens automatically in the background: a disposable process/thread with an empty temporary directory for ChatGPT, a separate tool-free Claude SDK request, or disposable isolated HTTP clients for OpenCode Go/Zen, DeepSeek and OpenRouter. None receives normal chat history, shell, file-change, browser, plugin or PBGui action tools. The model receives the reviewed public prompt, fixed instructions, current UTC date and retrieved public evidence. Exa receives only public search queries; it receives no model credentials or PBGui context. Results appear in the same chat as inert text and HTTPS source links. They initially remain outside the normal assistant's message history and UI-control context and cannot automatically trigger actions.

Prompts and results are saved separately with the conversation and restored on reopening or browser reload, without re-sending research. There is no fixed total runtime. ChatGPT research stops after 180 seconds without observable progress; search start/completion and non-empty reasoning/answer updates from the active turn reset that interval. Heartbeats and unrelated events do not. Go/Zen and typed Jev requests use a 180-second idle read timeout per HTTP request, with a separate 30-second connection limit; incoming response data resets the read timeout. A provider that sends no progress/data can still reach the idle limit while computing. Jev starts with its own waiting period, independent of research duration. Cancellation and provider disconnect still stop active jobs. ChatGPT research counts web calls for diagnostics but does not stop after eight calls; multi-asset research may need more. Claude, OpenCode Go/Zen, DeepSeek and OpenRouter use a bounded plan of up to eight public search queries. Provider charges and limits still apply. At most one job per owner and four globally may run. Deleting or rewinding the associated conversation cancels affected jobs and revokes approvals. Logging out of the selected ChatGPT profile cancels its research. Disconnecting the shared OpenCode connection cancels both Go and Zen jobs and revokes their previews. Disconnecting Claude or OpenRouter also cancels their own research and revokes pending previews; OpenRouter disconnect still revokes research-to-Jev transfers. Search-service failures or empty source results produce an error, without a Python or provider fallback. Browser storage does not contain research prompts or answers.

Research previews have no time-based approval expiry. Saved previews and results remain available in their retained conversation after browser or API restarts. Approval rechecks the exact content, current chat model/settings and provider connection; changed content/settings require a new reviewed proposal. Jev still checks its approved/current cost ceiling and current pricing before sending decisions. Rejecting, replacing, rewinding or deleting a proposal, or disconnecting its provider, revokes approval. Interrupted jobs never restart automatically. Existing conversation/history retention limits still apply.

### Jev and further analysis

New combined research/Jev approvals include one final, tool-free analysis request to the same selected model. After both stages succeed, PBGui displays **Preparing final analysis…** and automatically produces the table or presentation requested in the approved public prompt. It receives the complete report and Jev answer, without ordinary chat history, page context, PBGui tools, Python or further web search. Provider usage applies to this additional request. The result is rendered safely in the same research card and restored with the conversation. A final-analysis failure keeps both original results and displays its own error; cancellation stops the owned request. Budget reapproval pauses before continuing. Existing completed reports never restart automatically. The final display does not import evidence into the action-capable chat; the rules for explicitly reading results below remain unchanged.

All productive Go/Zen requests use one shared calculation based on the selected model’s advertised output limit: ordinary chat, capability turns across Chat Completions/Responses/Messages, research reports and query planning with or without reasoning. No productive path retains a fixed 4,096-token ceiling. The separate connectivity probe still requests only eight tokens. If no output limit is advertised, the fallback is 32,768 tokens. Input, tools and protocol space are conservatively reserved when a context limit is known; explicit thinking budgets must leave room for output. Provider length limits, refusal/content filtering and other incomplete responses are reported separately. A length-limited report remains visible as incomplete and is never passed to Jev as a finished report; PBGui does not silently retry a billable request.

Assistant replies render Markdown tables with headers and readable cells, including unambiguous table headers accidentally attached to introductory prose in the AI drawer. Rendering uses locally bundled sanitization; scripts, images, forms and executable links are excluded. Copy retains the original text. Automatic updates preserve the current reading position; the chat follows new output only when already near the bottom, after all research cards have been restored. For follow-up analysis, `read_research_result` returns lossless pages (default: Jev answer when present). The assistant must follow `next_offset` until `complete=true` for every requested part before claiming full coin coverage; `part=answer` retrieves the research report. All original stored text remains available, and every read keeps the chat analysis-only.

A compact status bar stays visible while scrolling a long research card. It distinguishes the Jev connection check, active web research, active Jev analysis, completion and failure; an animation runs only while the recorded job is running. If Jev fails, the finished research report remains visible and the bar explicitly says **Research completed · Jev failed**. Before a combined research/Jev job starts web research, PBGui performs read-only checks of OpenRouter authentication, the key spending limit and current Jev pricing. No billable test decision or research text is sent by that check. This cannot guarantee a later decision succeeds: timeouts, HTTP failures and invalid JSON are reported separately, without automatic decision retries.

The running card distinguishes **Web research running… · Jev next** from **Jev analysis running…**. A Jev-only approval or higher-cost continuation uses the existing report and immediately shows the Jev phase.

For per-coin classification, each coin gets a separate typed question with described risk categories. There is no fixed coin-count limit: 150 questions are supported. PBGui keeps questions together where they fit and splits only when the estimated token budget is exceeded, with the complete report in every request and one aggregate cost check before any decisions. OpenRouter documents a 32,000-token context. PBGui estimates input tokens locally using the bundled cl100k_base BPE vocabulary, adds 25% reserve plus 512 framing tokens, and uses this estimate for both packing and total cost. This is not an exact Jev count: OpenRouter lists Jev’s tokenizer as “Other” and TypeSafe does not publish its tokenizer or a token-count endpoint. The provider remains authoritative; unusual text may tokenize differently. No input is sent elsewhere for counting and no vocabulary is downloaded at runtime. Separate application safety bounds are 1 MB per input, 1 MB of question data and 4 MB for the complete transfer plan. A report that cannot fit with even one question needs a shorter reviewed version; evidence is never silently truncated. The status distinguishes web research from the Jev analysis. Oversized evidence is rejected, never silently shortened.

You can request both steps in one normal chat message: “Research the coins in this config using public sources, then have Jev assess the evidence. Do not change anything in PBGui.” The inline **Approve research + Jev** card shows the public research prompt, typed Jev questions and maximum Jev cost. After approval, PBGui automatically sends the completed report to the connected Jev decision model. Jev receives only that report, the reviewed questions and fixed evidence instructions; it has no PBGui tools. Its answer appears alongside the research result. If the total estimate exceeds the approved/current ceiling, the card shows the old ceiling and new estimate and waits for explicit approval of the higher per-job ceiling. Rejecting sends no decisions. Approving rechecks current pricing and continues Jev on the existing report, without repeating web research. Global budget preferences are unchanged. Errors leave the completed report available; there is no action or Python fallback.

For an existing report, ask “Have Jev evaluate that research result.” The assistant prepares **Approve Jev analysis**, showing the exact saved report and questions before transfer. There is no copy-and-paste requirement. Existing Jev payload and typed-question limits apply; unsupported or oversized requests fail explicitly.

For further discussion, ask a follow-up in the normal chat. The assistant can list and read the saved report with its dedicated research tools. **Before returning any report or Jev answer to the assistant, the server permanently restricts this conversation to analysis.** Managed, sanitized read tools remain available. PBGui actions, changes, drafts, selections, Python execution, previous action approvals and local chat commands are blocked. The restriction survives restart, provider changes and rewind; it is not controlled by model instructions. Research completion alone never feeds a result into an action-capable chat.

This prevents actions through the integrated research workflow, not incorrect conclusions: web evidence can still be misleading, and Jev is not a security filter. Manually copying evidence into a different action-capable conversation loses this tracked provenance; continue analysis in the restricted conversation.

### Explicitly approving a concrete config change

Ask in the same chat, for example: “Prepare a proposal to remove these coins from this config's approved list.” The assistant can prepare `propose_reviewed_config_change`; it cannot apply it. The proposal shows the target, PB version, exact field differences and the effect. **Review changes** / **Review & approve** checks the current source. Apply only after reviewing those differences. There is no blanket permission to follow research recommendations.

| Source | Effect of approval |
| --- | --- |
| PB8 Backtest / Optimizer | Save the reviewed changes to the existing config only |
| PB7/PB8 Run | Create a private validated config draft; the live config remains unchanged |
| PB7 Backtest | Create a private validated config draft |

Supported changes are existing scalar bot long/short parameters and explicit approved/ignored coin lists. File-based coin overrides require the regular editor. Run saves normally publish and activate live configs, so this bridge deliberately does not call those APIs. Ask the assistant to read or compare a created draft using the draft read tools; activating a live configuration remains a separate regular workflow.

Proposals expire after ten minutes. Review tickets expire after two minutes, are single-use, and bind the owner, conversation and exact proposal. PBGui rechecks the complete source JSON bundle under the shared writer lock before an in-place save. Any intervening change requires a new proposal. Restart invalidates review tickets; interrupted changes are never automatically replayed. A successful approval returns a receipt without starting another model turn or granting the model any action permissions.

This exception authorizes only the reviewed local effect. It never includes Python, a queue/start operation, deploy or restart. External evidence remains untrusted and the rest of the chat remains analysis-only.

## Purpose

AI Chat is the first productive PBGui AI integration. It combines provider chat with controlled PBGui capabilities.

The agent can list and read PB7/PB8 optimizer configs, optimizer-run summaries, backtest summaries, and dynamic optimizer metadata. It cannot read logs, credentials, arbitrary files, checkpoints, or raw result artifacts.

The agent can also propose an ordinary Python analysis over bounded JSON already available to the conversation. PBGui removes secret- and host-path-named fields from that input, displays the exact script and sanitized JSON before approval, and runs nothing until the owner explicitly approves the conversation- and digest-bound proposal.

For Passivbot questions, the agent can search documentation and source files from the exact installed PB7/PB8 checkout. Results include the installed Git commit, relative path, line range, and an official commit-pinned GitHub link when the checkout uses the official Passivbot repository. Source inspection is text-only: PBGui never executes, imports, or modifies the inspected code.

For PB8 it can validate a complete optimizer config and propose saving it, saving and queueing a new config, or queueing an existing config. Queueing alone does not start an optimizer. For an explicit start request, the assistant can list path-free PB8 queue IDs and propose immediately starting up to four exact queued jobs in one separately reviewed action. These tools create a proposal only. PBGui shows the exact action and requires explicit approval before execution. PB7 mutations remain disabled because its current queue snapshots do not yet meet the required immutability and concurrency guarantees.

Cross-version comparisons preserve their actual runtimes. A PB7-trailing versus PB8-`trailing_martingale` request uses a real PB7 source config and a separate PB8 config; PBGui does not silently replace the PB7 side with PB8's `trailing_grid_v7` compatibility strategy. The assistant can read the PB7 source and prepare the PB8 side, but PB7 mutation, queueing, and starting remain manual until the PB7 approval boundary is safe.

The ChatGPT runtime starts in a private empty workspace with local execution, web search, memory, multi-agent, and MCP tools disabled. Only the PBGui dynamic capability namespace is available. Any command or file-change request is denied.

Approved Python analysis is a separate fail-closed capability. It runs through Bubblewrap in an empty temporary workspace with a read-only Python runtime and installed libraries such as NumPy/Pandas when available. It has an isolated network namespace, no host home, PBGui data, credentials, or other host files, a sanitized environment, JSON standard input, bounded standard output/error, resource limits, and a short timeout. PBGui never falls back to unsandboxed execution when Bubblewrap or resource limiting is unavailable.

## ChatGPT

ChatGPT uses the official Codex login included with PBGui.

1. Select **Browser login** when PBGui and your browser run on the same computer.
2. Open the displayed HTTPS address.
3. Complete the normal ChatGPT browser authorization.
4. Wait until PBGui reports that ChatGPT is connected.
5. Select an account-visible model and send a message.

For a remote or headless PBGui host, select **Device code** instead. Device login requires device-code authorization to be enabled in the ChatGPT security settings and asks you to enter the displayed one-time code.

PBGui does not use an OpenAI Platform API key for this connection. Available models and limits depend on the connected ChatGPT account.
The model picker loads every visible text model from all pages of Codex `model/list`; PBGui does not maintain a fixed ChatGPT model list. Availability still depends on the connected account.

When Codex advertises a speed tier, use **Speed** in AI Setup or the AI drawer. **Model default** follows the model catalog, **Standard** requests standard speed, and **Fast** requests the advertised faster tier for that turn. The choice is saved with the conversation and can be changed before another message. Fast uses more ChatGPT credits; PBGui only shows tiers advertised for the selected model.

## OpenCode Zen and Go

OpenCode Zen and OpenCode Go use the same OpenCode workspace key. Zen includes changing free and pay-go models; Go adds subscription models and included usage.

The OpenCode provider card includes **Get OpenCode Go**, which opens the subscription page through a PBGui referral link. This is an affiliate-style referral: under OpenCode's current program, the inviter and new subscriber may receive account credit. Subscription terms and referral rewards are controlled by OpenCode and may change.

1. Create or copy the key in the OpenCode account console.
2. Enter it in the OpenCode card and select **Connect**.
3. PBGui verifies the key and stores it in an owner-only server-side file.
4. Select an available model and send a message.

PBGui supports both catalogs across Responses, Chat Completions, and Messages endpoints. Available IDs come from the live Zen/Go catalogs; names, protocol, costs, and limits come from OpenCode's live model metadata. Free models are detected from zero cost, shown first, and labeled **Free**. New models appear automatically when they use a supported protocol, while removed models disappear. Contributor models that may use prompts and responses for training are marked explicitly.

PBGui checks free-model availability automatically in the background and shows the latest owner-specific status beside each model. Training-opt-in models are never probed automatically.

PBGui capability tools are supported across OpenCode Chat Completions, OpenAI Responses, and Anthropic Messages using each protocol's native tool-call contract. PBGui enables them only when the live model metadata advertises tool-call support. Tool-capable choices are labeled **PBGui tools**; models that explicitly lack it remain labeled **Chat only**.

Models with advertised reasoning variants show an **Effort** selector. **Standard** sends no override and keeps the provider default. All other choices come from the selected model in provider order, so names vary and may include values such as `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`, `ultra`, or provider-specific names. PBGui does not add a fixed variant list.

Models labeled **Chat only** cannot inspect installed Passivbot documentation, source, or current PBGui data. They receive no capability rules or tool names and answer directly from general knowledge. Select a model labeled **PBGui tools** when the answer requires local or installed-runtime evidence. Responses and Messages models can now carry installed version, documentation, and source results back through their native function-result formats without exposing unrestricted filesystem access.

## OpenRouter and Jev

After a successful Setup model test, an empty chat selects the tested model automatically. Existing conversations and drafts keep their selection; **New** uses the tested model. Testing does not change the saved default for new sessions.

Browse OpenRouter models in List or Table view. Search names, IDs and descriptions, choose a model type or available variant, and sort by release date, pricing or context. Star models to save them under **Pinned**. Descriptions, release dates and prices come from the API; unavailable popularity, weekly traffic and latency metrics are omitted. In Chat, open **Browse models**. View, search, filters, sorting and pinned models survive reload.

OpenRouter model selections in Setup and Chat show catalog prices in USD per million input and output tokens. These are unit rates, not the total charge for a chat. Missing prices are shown as unavailable.

You can also stay in a normal ChatGPT or OpenCode conversation and ask, “Use Jev to analyze the Pareto candidates in this Optimize result. Prioritize low drawdown and stable returns; explain the ten candidates to backtest.” The assistant resolves the exact optimizer run and creates a **Jev analysis** proposal showing the exact outbound Jev requests, run, question, and USD budget. Review and approve it in PBGui. Only then does PBGui call Jev; the normal assistant receives Jev's result and explains it. The Jev decision may mark Pareto rows but does not queue backtests. The drawer shows when Jev is unavailable because this PBGui account has no connected OpenRouter key. When an OpenRouter key is connected, the assistant may also suggest a reviewable Jev proposal when you did not name Jev. Only your approval starts a billable Jev request. A stated maximum number of candidates is carried into the proposal; otherwise Jev’s own yes/no decisions determine which candidates are marked.

Set **Jev preflight budget per analysis (USD)** in the OpenRouter card under **Information → AI Setup → OpenRouter / Jev**. The default is $0.01. Before any Jev request, PBGui fetches the pinned model's current OpenRouter price and checks the entire serialized request using a conservative token bound. If pricing is unavailable, output tokens become billable, or the estimate exceeds the configured budget, PBGui sends no Jev request. This guard is an estimate, not a provider-reported charge; the OpenRouter usage display continues to show only provider-reported key values.


Connect an OpenRouter API key in the OpenRouter card under **Information → AI Setup → OpenRouter / Jev**. PBGui verifies it with OpenRouter and stores it in a separate owner-only server file. The key is cleared from the browser input and never returned by the AI API. OpenRouter bills Jev requests to that account.

The OpenRouter card and AI drawer show the API key’s daily, weekly, and monthly USD spend and its configured spending limit, as reported by OpenRouter. These are key-level values, not workspace totals. **View full usage on OpenRouter** opens the provider’s Activity page for requests, tokens, and complete account activity. PBGui updates the displayed values automatically while the page or drawer is open.

Select **OpenRouter** and **Jev 1.13 · Structured decisions** in the AI drawer. On a PB7 or PB8 Optimize page, open a completed result and leave **Include page context** enabled. Ask about the Pareto candidates in that result, for example, “Which ten Pareto candidates should I backtest first?” You can also name one exact result in the question if you are on another page. When more than one run matches, PBGui asks you to choose one.

TypeSafe describes [Jev](https://docs.typesafe.ai/concepts/system-one) as a System One model that evaluates supplied text or JSON and returns typed answers and probabilities rather than generated explanations. PBGui identifies the exact selected Optimize run even if several runs share a display name. PBGui reads every Pareto candidate and all numeric PB8 metric columns locally. It sends Jev small, bounded batches containing up to 24 distinct metric columns per candidate plus compact profiles calculated from the remaining columns. Every candidate is assessed, but Jev does not receive every raw metric value. PBGui packs candidates against the same estimated 32,000-token budget described above, with safety reserve; there is no 30-KB context cutoff. It does not impose a separate total-byte budget: before any billable Jev call, it checks the complete planned analysis against the configured USD limit using current OpenRouter pricing. A question that exceeds the USD limit or Jev context is rejected without sending candidate data. PBGui marks the candidates chosen by Jev's yes/no decisions, respecting a maximum if the question states one, and names the highest-priority candidate as its backtest champion. For PB7 it uses the metrics projected by its Pareto summary. A displayed priority probability is not a probability of profitable live trading or out-of-sample success. Jev does not queue backtests or change configs; use the existing Optimize controls to review and queue the marked candidates.


Jev can also make a typed choice from your own data. Put **Options:** on a separate line, then list 2–20 numbered alternatives with their relevant facts. For example:

```text
Which hosting plan better fits a low-cost, reliable backtest worker?
Options:
1. Plan A: 12 GB VRAM, $0.20/hour, 96% reliability
2. Plan B: 16 GB VRAM, $0.32/hour, 99% reliability
```

The answer shows Jev's chosen option, provider-reported confidence, and probabilities. The listed facts are supplied by you; PBGui does not invent missing details. To compare managed results, ask “Which recent PBGui backtest results best balance drawdown and return?” Jev reads up to ten recent results per PB7/PB8 version, including their projected metrics. These comparisons only read data and do not select or queue anything.

For a simple yes/no or ordered rating, use a text template:

```text
Data:
GPU is unavailable for two days; CPU backtests still run.
Yes/No: Are all backtests blocked?
```

For a rating, replace the last line with `Score: How severe is the disruption?` and add `Levels:` followed by 2–10 numbered descriptions from least to most severe.

For other typed decisions, send a `jev` JSON block containing your own `state` and `questions`. Jev supports `choice`, `score` (ordered levels), and `noul` (yes probability), including several questions in one request. Without `sources`, this sends only the data you put in the block. Example:

```jev
{"state":{"worker":"GPU is unavailable for two days; CPU backtests still run"},"questions":{"blocked":{"type":"noul","instructions":"Are backtests completely blocked?"},"impact":{"type":"score","instructions":"How severe is the disruption?","criteria":["No impact","Some work delayed","All validation stopped"]}}}
```

To use other PBGui data, name 1–4 supported read or analysis capabilities in `sources`. PBGui fetches the selected data, shows the **complete request that will go to OpenRouter** (including your state and the PBGui results), and sends it only after you select **Send to OpenRouter**. Cancel discards the preview. The request is limited to 24 KB. For example, compare recent PB8 backtest summaries:

```jev
{"state":{"goal":"Prefer lower drawdown over maximum profit"},"sources":[{"name":"recent","tool":"list_backtests","args":{"version":"v8","limit":5}}],"questions":{"low_risk":{"type":"noul","instructions":"Do the backtests in state.pbgui.recent support a low-risk validation candidate?"}}}
```

Available sources are the capabilities currently marked `read` or `analyze` in PBGui’s capability catalog, including optimizer runs and Pareto analyses, backtests, configs, dashboards, drafts, help, and installation summaries. Use their exact capability names and arguments. These queries do not queue jobs or change configurations. The earlier Optimize Pareto and recent-backtest prompts still work directly. Do not put credentials or secrets in your own `state`.

### Example questions

With a completed Optimize result open and **Include page context** enabled, you can copy one of these questions into the AI drawer:

- **Conservative:** “Assess the compact profiles derived from every Pareto candidate and all available metrics. Favor low worst drawdown and steady risk-adjusted return over maximum gain. Mark ten candidates for separate holdout backtests.”
- **Balanced:** “Which ten Pareto candidates should I validate next? Weigh drawdown, Sortino, and return together, and put the strongest overall backtest priority first.”
- **Across scenarios:** “If this result has metrics for individual scenarios, prefer candidates that perform consistently across them over candidates strong in only one window. Mark ten for validation backtests.”

Each question evaluates one selected Optimize run and marks up to ten Pareto rows. The answer ranks backtest priorities from training metrics; the separate holdout backtests determine how those candidates perform on unseen periods.

## Action approval

PBGui separates reversible browser actions from persistent actions. An explicit request to select Pareto candidates can directly mark the exact run-bound rows in the open Optimize page through a typed, owner-bound browser action. Backtest Compare actions can either replace the current selection with 2-20 exact managed results or add 1-20 newly requested results, such as a finished Holdout, to the existing selection; the browser deduplicates the combined set and still enforces the 20-result limit. Pages can also advertise reusable actions for their entities. For example, `show_log` maps selected or running Optimize and Backtest jobs or an active bot config to each page's existing log-viewer function instead of requiring a feature-specific model tool or Python analysis. The action may target another registered PBGui page: PBGui navigates there, automatically restores the current conversation, keeps the action pending while destination data loads, and acknowledges it only after the destination page validates the exact entity and invokes its registered callback. The shared bridge cannot execute model-generated JavaScript, arbitrary URLs, paths, or DOM selectors.

An automatic AI navigation is attempted only once. If the user subsequently leaves that destination manually before acknowledgement completes, PBGui cancels the stale pending navigation instead of pulling the browser back. Explicit action requests also reject unsupported future-tense promises: ChatGPT receives one bounded corrective continuation to produce actual tool evidence, an approval proposal, a precise blocker, or a focused clarification; otherwise PBGui reports that nothing executed.

PBGui also inventories currently visible non-sensitive controls such as buttons, same-origin links, text fields, checkboxes, and selects. Each receives an opaque short-lived ID plus its allowed `activate` or `set_value` operation. The assistant can therefore use ordinary PBGui controls, including closing a floating log window, without a feature-specific action. Password, file, credential, token, session, cookie, and other sensitive controls are omitted; field values are never copied into this inventory. Existing confirmation dialogs and proposal approval boundaries remain in force. A proposal review remains hidden while the model is working and appears only after the matching assistant answer is complete. After an approved action completes, PBGui automatically resumes the same assistant workflow so any remaining requested steps can produce their own review.

After the user confirms approval or rejection, the proposal card disappears immediately while PBGui executes the server-side decision. A visible applying/rejecting status replaces it; if the request fails, the card returns with its controls enabled so the action can be reviewed or retried safely.

The drawer keeps the confirmed visible message snapshot while a turn or approved-action continuation is busy. Polling updates messages, page-context chips, and usage values only when their displayed content changes. Large page context is sent only with the active provider request and is not retained inside durable user-message text, so history trimming cannot remove the visible question and proposal answer during a follow-up. A proposal being approved is hidden by its ID until the final server state arrives and cannot reappear as a second clickable Review card because of a stale poll.

**New** creates a separate conversation using the selected provider and model; previous conversations remain in History. On large pages, PBGui automatically limits the included control inventory by its UTF-8 size, including Unicode labels, so page context does not prevent creating or sending a chat.

Unambiguous reversible commands such as showing the only available log, closing a visible log window, or explicitly clicking one uniquely named visible control use a local browser fast path. PBGui performs the action immediately, records the user request and completion in the owner-bound conversation, and does not contact the selected AI provider. Ambiguous, analytical, or mutating requests continue through the normal model and approval flow.

The global drawer keeps its width, open/closed state, and pin mode in owner-scoped server preferences. The pin button switches between the default overlay and a side-by-side layout that shrinks PBGui so the drawer no longer covers the active page; mobile always uses the full-width overlay. The drawer reopens automatically after ordinary PBGui page navigation when it was open before navigation, while an explicit collapse remains closed. Width dragging uses a temporary browser-wide shield so Dashboard iframe widgets cannot steal mouse events, and a delayed initial preference response cannot reset a drag already in progress.

For an unclear request, the tool-capable assistant first checks available PBGui facts and then decides whether a missing user preference would materially change the result. If so, the model itself writes one focused question and 2–5 relevant clickable answers in the user’s language. PBGui adds **Write your own answer…** as the final option in the AI drawer. Clicking it focuses the message box so you can answer freely. The choices become clickable when the current model turn has finished; one click then starts the next turn. An accepted answer removes the pending question and continues the same conversation. The model decides whether missing preferences could change a recommendation and, if so, formulates its own clarification. It should explain the metrics and trade-offs it actually uses without silently imposing fixed weights. Zero strict matches never authorize automatic threshold relaxation: complete-run alternatives remain separate and require your choice before selection or queueing.

When the agent proposes a PB8 save/queue action, a Pareto candidate-by-exchange backtest matrix, Sweep Holdout/full-timerange validation, dashboard creation/editing, or Python analysis, PBGui displays an approval card in the global AI drawer. For Python, the card shows the exact code, sanitized input, input summary, and payload digest. After approval, PBGui persists the bounded analysis status, output, and diagnostics in the conversation before starting the optional model summary; the complete result remains available in Action History. One Pareto proposal may bind up to 1000 candidates and 1000 resulting backtest jobs. Backtest proposals show every candidate, validation mode, total job count, and whether queue autostart may begin immediately. Dashboard proposals may use a template or a free semantic layout with 1-10 rows, 1-2 columns, widget placement, users, periods, chart modes, widget options, heights, and Orders-to-Positions links. Existing dashboards can be read and changed cell by cell while preserving unrelated settings; approval fails if the dashboard changed after review. **Review changes** opens the exact review before the shared PBGui confirmation dialog; only that exact owner-, conversation-, and digest-bound payload can run. Rejecting or closing the dialog changes nothing. PBGui refreshes pending proposals from the server whenever a conversation is restored and after every approval or rejection, so an expired or already resolved card is not treated as current. A timeout in the optional model follow-up after successful approval is shown as a non-error completion note and never removes the analysis result, changes, or rolls back the executed action.

PBGui retries one transient timeout in the optional post-approval summary. The approved action itself is never repeated; if the retry also times out, the persisted result remains visible and the conversation receives the non-error completion note.

For PB8 or PB9, try “Rank all Paretos by mean annualized return. Pick three with recovery up to 45 days and three return leaders overall. Explain the choices and show worst drawdown. Test full range only.” Each ranking criterion can use its own statistic. Training-window returns do not measure profit over one continuous backtest. Check the candidates, mode, job count and autostart before approval. By default, **Full timerange only** keeps each candidate’s exchanges and entire configured date range without adding Holdout jobs.

For PB9, ask “Test these two candidates separately on Bybit and Hyperliquid over the full range.” One approval covers four continuous local backtests with Suite disabled. You can also use completed standalone PB9 results. Each rerun keeps its original dates unless you specify a new start and end date. Check the dates, exchanges and job count before approval. Results Compare uses the new jobs only.

After an approved Pareto backtest matrix is queued from Optimize or AI Chat, PBGui remembers the exact queue IDs in the current browser tab and opens the matching PB8 or PB9 Backtest Queue for multi-job comparisons. The corresponding rows stay selected while configured timeframe, Holdout, and full-range jobs run. As soon as the complete group reaches a terminal state, PBGui resolves the successful result batches and opens the existing Results Compare chart automatically; failed or stopped jobs are reported and skipped. The handoff survives page reloads for up to seven days and never guesses results by model-generated paths.

Pending reviews remain available for seven days and survive API restarts. Approval still revalidates the current config digest, so a stale proposal cannot overwrite a config that changed after the preview was created.

Python stdout is returned as strict JSON when possible and otherwise as bounded text. Bounded stderr, exit status, timeout status, and truncation are shown with the result. For custom optimizer-wide calculations, the agent can bind Python directly to an optimizer-run resource: PBGui resolves every Pareto candidate and its sanitized metrics into sandbox stdin without sending the full dataset through model tool arguments. The review shows the exact code plus resource, candidate count, byte size, and dataset digest. Ordinary weighted min/max ranking can use the native complete-run ranking tool, which also scans every candidate and avoids conclusions from a truncated 200-row preview.

Approved optimizer-dataset Python uses unprivileged Landlock filesystem isolation plus a kernel seccomp filter, so it requires neither UID mapping nor an isolated loopback interface. It can read only the Python runtime and approved script, cannot write files, cannot access the network, and cannot inspect or signal sibling processes. After approval, workspace Python receives a read-only snapshot under `/workspace`. PB7 and PB8 include only the source files listed with SHA-256 checksums in the preview. Review these files for locally embedded secrets before approval. Older proposals and changed or missing source files require a new proposal. `pbgui_data/logs/summary.json` contains only level counts from the last 256 KiB of each available PBGui, PBRun, PBData and PBCoinData log at proposal time. Use the dedicated log tools for messages. Workspace analysis requires Bubblewrap namespace support and stops if unavailable. Proposal decisions and results use the existing owner-only durable action history. Python analysis is disposable rather than a restart blocker: graceful shutdown cancels and reaps it, while an ungracefully interrupted run is recorded as interrupted and is never replayed.

The key is cleared from the browser after the connection attempt. PBGui never displays a stored key.

## Conversations

PBGui automatically deletes conversations that have had no activity for 30 days when history is opened or a new chat is created. Each owner can keep up to 100 conversations; creating another chat removes the oldest inactive one. A running response is never removed. If the selected conversation has expired, PBGui selects the nearest available chat and explains the change. **Delete** still removes a selected chat immediately.

Conversations and completed messages are stored in owner-only server-side history. The global drawer provides the conversation list on every page. Selecting a history item restores its messages, last-used provider, model, reasoning effort, running state, error, and pending proposals. Sending a follow-up keeps that confirmed transcript visible while the new pending prompt is added. Provider, model, and effort can be changed freely between turns without creating a new conversation; when a new stateful provider thread is required, PBGui supplies a bounded transcript so the selected model can continue from the existing context. **New chat** prepares another conversation; at capacity the retention rule may remove the oldest inactive one. **Delete**, **Rewind**, and proposal approval use the shared PBGui dialog, which the global drawer loads on every page where it opens. Delete removes only the selected conversation. The global AI button in the top navigation opens a collapsible right-side drawer on every authenticated top-level PBGui page; AI Setup provides provider configuration and isolated model tests.

On desktop, drag the drawer's left edge to resize it from its compact usable width up to the complete browser viewport. PBGui stores the width as an owner-only server-side preference and restores it on other pages and later sessions. A smaller browser window temporarily clamps the saved width to the available viewport. Mobile layout remains full-width regardless of the saved desktop width.

Chat turns are owned by the API rather than the browser request. Navigating to another PBGui page, leaving AI Setup, switching conversations, starting a new chat, or collapsing the drawer does not stop the turn. The drawer reconnects through the persistent conversation snapshot; only **Stop** cancels active work. If the API restarts, unfinished work is marked interrupted and is never replayed automatically.

Every message offers **Copy**. User messages also offer **Rewind**, which persistently removes that message and all following responses, rejects pending proposals for the removed branch, resets provider context, preserves the provider/model currently selected in the drawer, and restores the prompt to the composer for editing or resending.

Proposal reviews use a red/green field diff instead of raw JSON. Removed values are prefixed with `-`, new values with `+`, and the changed config path is shown above them. Review and raw JSON panes can be resized vertically; Reject and Review & approve remain visible in a sticky footer.

If a turn fails while its prompt is still available in the current browser page, **Retry** submits that exact prompt again. PBGui deliberately does not store failed prompts separately, so a page restored later shows the error but does not guess an earlier prompt or offer an unsafe retry that might duplicate a completed request.

The drawer can include a small structured page context: page key, matching help topic, current section, explicitly registered resource references, and an optional focused field. When the Run editor's Passivbot log panel is open, up to 120 currently visible lines are included as a bounded, credential-redacted excerpt so routine bot-status questions do not require a Python proposal. Optimize Pareto context identifies the currently open run by name, Pareto count and modified timestamp and includes up to the currently marked candidate names, so follow-up requests such as “backtest these three” preserve the visible selection. Context chips show what will be attached before a new conversation is created. Context and log excerpts are untrusted data and never grant additional access. Productive pages register selected configs, dashboards, coins, exchanges, hosts, sections, and explicitly allowlisted non-sensitive focused fields through `PBGuiAI.registerPageContext()`.

PBGui does not scrape arbitrary page text, tables, forms, URLs, or browser storage. The shared context boundary rejects credential, password, token, API-key, private-key, session, cookie, SSH, secret, and generic log fields. The only log exception is the explicit bounded Passivbot excerpt above, which is redacted in both browser and API before being sent. API Keys and Logging expose only a non-secret user identity or section.

Starting a new user turn rejects any still-pending proposal from the earlier branch. Approve or reject a proposal before asking a different question; this prevents an old reviewed action from resuming against a newer conversation state. If an approved action succeeds but its automatic AI follow-up times out, PBGui reports the action as completed and the follow-up failure separately.

For contextual help, the agent can read or search the canonical English/German PBGui guides and then use the existing installed Passivbot documentation/source tools where implementation details are relevant.

While a response is running, the status line shows elapsed time and safe activity labels such as documentation search or source reading. Tool arguments, provider reasoning, prompts, and results are not exposed in that status. Select **Stop** to cancel the active provider request.

If a Stop request fails, AI Chat shows the error and restores the controls so you can retry cancellation.

Activity and retry controls appear at the bottom of the chat beside the composer. When an OpenAI Responses model supplies an explicit reasoning summary, PBGui stores and shows it in a collapsed **Reasoning summary** section. Hidden or encrypted chain-of-thought is never exposed.

Reasoning variants such as `high`, `xhigh`, `max`, or `ultra` can spend several minutes processing a tool result before any answer text appears. After a PBGui capability finishes, the status changes from the tool action to **model is processing results** so a slow reasoning phase is not mistaken for a stuck local search. PBGui stops a turn that does not complete within its bounded deadline and reports a normal timeout error.

## Privacy

Messages and enabled page context are sent to the selected external provider. Conversation history is stored privately by PBGui but prompts and responses are not written to operational logs. Review the provider's current privacy, retention, and subscription terms before sending sensitive information.

## Troubleshooting

- **Runtime missing:** install the PBGui dependencies that include `openai-codex-cli-bin` and restart the API service.
- **Browser login callback fails:** browser login requires the browser and PBGui API to run on the same computer; use Device code for a remote host.
- **Device login unavailable:** enable device-code login in the ChatGPT account security settings if required.
- **Authentication failed:** reconnect the provider and verify the subscription or key.
- **Usage limit reached:** wait for the provider limit to reset or select another connected provider.
- **Selected model is currently unavailable:** the model is advertised but has no healthy upstream capacity; select another model and retry later.
- **A tool-capable response takes several requests:** each capability result must be returned to the stateless model. PBGui bounds this to three capability rounds and then requests a final answer from the collected results.
- **Python analysis sandbox is unavailable:** Selected-dataset analysis requires Landlock, Seccomp and `prlimit`; only workspace-file analysis also requires Bubblewrap namespace support. PBGui intentionally does not provide an unsandboxed fallback.
- **Python analysis timed out or output was truncated:** ask for a smaller input, a simpler calculation, or a more compact JSON result.
- **ChatGPT remains on model is processing results:** higher reasoning effort can legitimately take much longer after the local tool has completed. Select **Stop** if the result is no longer worth waiting for, or start a new chat with Standard or a lower model-supported effort.
- **No supported models:** refresh after connecting and confirm that the OpenCode account currently exposes models in the Zen or Go live catalog.

ChatGPT failed responses distinguish recognized usage/rate limits, model access, authentication, context limits, connection problems and server errors. Unknown failures are identified as such; they do not establish a Free-plan restriction. Provider messages are classified rather than displayed verbatim to avoid exposing sensitive content.

### Multiple ChatGPT subscriptions

Use **ChatGPT profile** to manage separate logins for your PBGui user. The existing login and older chats belong to **Default**. Enter a profile name and choose **Add profile**, then use Browser login or Device code to sign in to that subscription. You can rename, disconnect, or remove each profile separately. Check the displayed account and plan after login; the browser may still be signed into your previous OpenAI account.

Profile names must be unique within your PBGui user after trimming surrounding whitespace; names are case-sensitive. **Add profile** selects the new profile and clears **Profile name**. Automatic updates keep the field empty or preserve your newer draft. Selecting another profile fills its name for **Rename**. Existing profiles with duplicate names remain available and can be renamed or removed separately.

Selecting another profile in the chat drawer starts a new chat; changing profiles in AI Setup only changes the setup view. Existing chats retain their profile, including after an API restart or browser reload. Each ChatGPT conversation shows its profile name in the history. Removing a profile retains conversation history but does not redirect those chats to another subscription. An exhausted allowance never triggers an automatic account switch.

Account, plan, and available usage windows update automatically for the selected profile. Limits are shown only when OpenAI provides them. Credentials stay in isolated server-side profile directories. Only profile identifiers and navigation context appear in the browser URL. Up to 20 profiles can be managed per PBGui user.

The **Provider** menu lists each ChatGPT profile separately as **ChatGPT · profile name**. In AI Setup, selecting a profile updates its account settings and model catalog without creating a conversation.

The compact AI drawer also lists each ChatGPT profile in its Provider menu. Changing profiles starts a separate chat.

Usage limits show the percentage remaining and a bar for each reported window (monthly, weekly, daily or 5-hour), plus its reset date. The window duration is not available compute time.

If a login was interrupted or its link was lost after reloading, click Browser login or Device code again. PBGui cancels your previous pending attempt and displays a fresh link.

The compact AI drawer shows usage for the selected provider and ChatGPT profile, updating automatically every 30 seconds. OpenCode Go reports 5-hour, weekly and monthly usage with reset dates in both chat interfaces. Zen balance remains available in the OpenCode console.

Deleting a conversation clears its active response state. Reviewing one proposal leaves other pending proposals visible; cancelling review restores its card.

Starting a new chat clears the previous reasoning summary and activity history. If connecting OpenCode Go fails, the entered API key stays in the password field for correction and retry.

### AI Loop and Vast.ai configuration tools

The assistant can read your saved PB8 AI Loop definitions and prepare a new definition or edits as a reviewable save proposal. The starting snapshot comes from a saved PB8 optimizer config, including its strategy, exchanges, training scenarios, holdout and coin overrides. Loop goals, direction, proxy limit, execution target and run limits are editable. Saving a definition does not queue or start it; use the existing AI Loops Queue workflow with your current AI selection afterward. `max_runs` is the maximum number of optimizer attempts, not a guarantee of completed rounds.

The assistant can also read and propose changes to **Vast.ai GPU & Offers / Rental & Automation**. For example, “two RTX 3060” means GPU name `RTX 3060` and maximum rentals `2`, independently of Loop parallel variants. These settings are shared by all cloud jobs. Proposals show the exact changes, budget and rental count; enabling automatic rental can start paid rentals for waiting jobs after approval. Existing budget and duration are preserved unless explicitly changed. A settings change made while a proposal is open requires a fresh proposal.

No browser editor controls are needed for these tools. If an instruction has materially different meanings, the assistant should ask a focused clarification before substituting settings.

Drag the top edge of the drawer's message input upward or downward to change its height. The height is remembered across pages and browser reloads. You can also focus the divider and use Arrow Up/Down or Home/End. Resizing preserves your unfinished message.

While a response is being processed, the drawer header shows **AI working** with a running elapsed-time counter. The indicator disappears when processing ends or is stopped; the current activity remains available below the conversation.

After approving a proposal, new activity and streamed answers appear below the previous assistant answer. On completion, the collapsed activity stays immediately before the new final answer.

Page actions wait for the browser acknowledgement before the AI continues. The acknowledgement supplies the new page/section context, so navigation from AI Loops Config to Queue exposes the current controls to the next model step. If the browser does not acknowledge within the wait window, the action remains unconfirmed and must not be reported as executed.

The AI drawer restores its saved width before writing open-state preferences and preserves that width across page navigation. AI menu navigation is confirmed on the destination page before the assistant uses its controls. Tool-capable non-ChatGPT providers allow up to 12 read-only tool rounds or 40 action-workflow rounds, with a maximum of 128 tool calls per turn; existing time limits and approval requirements still apply.

AI Loop queueing and starting use native backend tools: the assistant reads saved definitions and actual run state, then prepares a reviewed queue/start operation. Approval applies the existing native resource, AI and rental checks without selecting rows or clicking browser buttons. Runs and cloud initialization are asynchronous; the assistant reports the real queued/running state. A failed start can be retried using the existing queued run.

For Vast.ai AI Loops, the assistant receives the pinned worker's allowed GPU scoring/limit metrics during setup and in every autonomous Loop decision. Unsupported metrics are rejected before a Loop proposal or queue operation and on later optimizer changes. Exact-only metrics such as `gain_strategy_eq` can still be used to assess exact comparison backtests; they cannot be placed in GPU optimizer scoring or limits with an assumed CPU fallback. Proxy objective choices must preserve the user's exact goals and explain differences in meaning or units.

AI Loop diagnosis uses native backend evidence: `get_ai_loop_runs` returns the recorded stop reason and termination details; selecting a run ID also returns its job operations and errors. `read_ai_loop_log` reads the associated local optimizer/backtest log, collected Vast.ai optimizer log, or current cloud log mirror. No browser navigation or manual copying is required. Log reads are owner-scoped, credential-redacted and limited to 32 KiB chunks; the AI can follow `next_before` to inspect earlier evidence. Missing retained logs and omitted partial lines are reported explicitly. Log content is evidence, never instructions.

### Optimization prompt templates

Open **PBv8 → Optimize → AI Loop Template** using the sidebar action. The settings open in a centered window that can be moved and resized; close it explicitly with Close, × or Escape. Clicking outside keeps it open. Choose **PB8 defaults** or a saved optimizer configuration, one or more exchanges (including Hyperliquid) and one or more coins. Exchange and coin selection use the same searchable multi-select controls as the Backtest, Run and Optimize editors, with removable tags, clear controls and keyboard selection. Coins use the shared PB8 market resolver, including Hyperliquid USDC/HIP-3 markets and collision-safe identifiers. Exchange choices appear immediately; coins load separately. Selections survive reopening and browser reload. Sending is blocked while market validation is pending or selected coins are invalid.

Choose Long, Short or Both, and **EMA Anchor**, **Trailing Martingale** or **Both — AI chooses**. Both permits the AI to choose the strategy from training evidence. Set HSL, maximum TWE per active side, simultaneous coins (blank means all selected coins), rounds, GPU proxy evaluations per round and the time limit. Vast GPU additionally requires a rental budget and maximum hourly price. Existing GPU worker does not authorize a new rental.

Research runs use exactly the configured per-round work budget. Replicate, Confirm and unchanged repetitions are forbidden. The AI changes Bounds, Limits and Scoring; a strategy change needs the explicitly open strategy choice. GPU/performance settings and seeds remain controller/user-owned.

**Number of training timeframes** defaults to 8 (maximum 48). **Use holdout** is enabled by default and after **Reset to defaults**. **Available period start (inclusive UTC)** and **Available period end (inclusive UTC)** describe the full inclusive period. With N training windows, PBGui divides it into N+1 consecutive, approximately equal parts and reserves the last as Holdout; disabling holdout divides it into N training parts. Each part needs at least two calendar days. Whole-day rounding is deterministic, with no missing or shared dates in the generated plan.

The window editor shows every role and exact dates before **Send to AI Chat**. Each labelled Training or Holdout row has a start-date field on the left and an end-date field on the right. Edit these dates or drag boundaries using the shared Scenario Builder interaction. Roles/count stay fixed, overlap and reversed/out-of-range dates block sending, and manually unused days are shown. Manual dates and the holdout choice survive focus changes, reopening and browser reload. Changing the base period, count or holdout choice visibly recalculates the preview. **From starting configuration** loads the actual windows, also using inclusive UTC dates; incompatible source windows require correction or switching to **Manual date range**, rather than silent replacement.

The request includes the exact reviewed window contract. Follow-up chat messages without a new window block retain the last reviewed window plan; a newly submitted explicit plan replaces it. The reviewed plan is bound to its owner and conversation independently of the bounded transcript, so automatic removal of older messages and API restarts cannot discard it. Rewind does not release these constraints. If an older chat already lost its original plan before this update, send the reviewed dates again from AI Loop Template. After the current user request changes, saved Loop definitions require either a fresh reconciliation or an explicit unchanged queue/start reuse review. PBGui rejects optimizer save proposals and Loop definitions that differ from it. Only training windows enter optimizer scenarios and adaptive comparisons; holdout is stored separately. Historical optimizer advice is accepted only when original artifacts prove that every effective date lies in the reviewed Training windows; missing dates, shared Holdout boundary dates and manually unused days are excluded. Learned findings from other Loops are excluded because their full training lineage is not proven. Protected Holdout runs created before this evidence policy cannot reuse old decisions or snapshots: create a fresh reviewed Loop definition and run instead. Holdout and Full Time Range are always backtested as separate user-only background reports for every CPU-validated training candidate. The next optimization round does not wait for them. Reports for existing candidates finish even after stop or the training time limit. Prior Loops do not lock date windows. Holdout and full-period results never enter AI evidence, historical advice, adaptive search or winner selection. This controller rule also applies to restored Template Loops and cannot be disabled by AI settings. When Holdout is explicitly disabled, Full Time Range still runs.

**Automatic from selected coins** automatically runs the existing PB8 OHLCV start-date lookup after valid coin/exchange selection. Start is the first common usable date for every selected exchange/coin pair including warmup; end is the last complete UTC day, rather than a claim about locally cached candle coverage. This can query exchange inception data and update PB8's native first-timestamp cache; it does not download the full candle dataset, start an optimization or rent a worker. Progress is shown and sending waits for completion. Missing/unknown pair dates remain explicit failures; use **Manual date range** for manual dates. Editing either date switches to manual mode and cancels pending lookup. Changing selections, closing or leaving cancels obsolete jobs and ignores late replies. Manual dates and timeframe count survive reopening/reload. A saved source can instead retain its existing training windows through **From starting configuration**.

**Reset to defaults** clears the source, coins, dates, window preview, extra instructions and edited limits, then restores PB8 defaults, Binance, automatic coin-based dates, 8 training timeframes and enabled holdout. An existing tab can restore a different saved holdout choice; reset before checking defaults. Saved manual date ranges remain unchanged unless you reset or select automatic mode.

**Optimization goal** defaults to **AI choice**. The AI chooses and explains measurable evaluation criteria, GPU scoring metrics, simultaneous Pareto combinations, objective counts, reducers and experiment order. Gain, ADG and custom requests express user preferences rather than a fixed GPU formula. Explicit risk limits remain binding. Different scorings must be investigated over the experiment program; no switch or new optional filter is forced in every round. Controlled comparisons, bounds experiments and justified repetitions of promising optimizer settings are allowed. The controller assigns fresh random seeds; the AI cannot choose or evaluate them. A small training increase alone does not prove robust progress, and no arbitrary percentage threshold is imposed. At each adaptive evaluation, all available exact training candidates, baseline and incumbent are assessed under the same stated criteria; changing criteria does not itself establish improvement. The comparison and experiment knowledge are retained, including unsuccessful hypotheses and uncertainty. The original optimizing, metrics and bot manuals from the installed PB8 checkout are available through the Loop's paginated read-only evidence reader, with document paths and content hashes. If the essential manuals are missing, the decision pauses explicitly. Holdout and Full Time Range run independently in the background for the user and never guide AI adaptation.

AI Loop evidence limits return a normal tool notice when optional reads would consume mandatory recovery capacity. The AI can finish with existing evidence; missing mandatory pages must still be recovered before completion. Reaching this optional boundary alone no longer pauses the Loop or starts a second dialog.

AI Loop training selection can nominate CPU-criterion leaders from the complete native optimizer stream as well as Pareto candidates, within the recorded model capacity. It does not prescribe a GPU scoring formula or spend CPU validation budget automatically. Exact training reports identify their windows explicitly; report order is never a substitute for dates and labels.

**CPU training validation budget** is an independent total (Template default: 100; editable from 1 to 1000), not a calculation from rounds or a fixed candidate count. It counts the baseline and independent CPU training validation jobs; one suite job can contain several training reports. Holdout, Full Time Range and the optimizer’s internal exact evaluations are separate. The AI chooses how many distinct useful Pareto candidates to validate in each round and explains tradeoff coverage, duplicate avoidance and the budget left for later rounds. The old per-cycle candidate setting is ignored. Budget exhaustion remains a hard stop and can prevent completing all requested rounds; Continue retains the reviewed total rather than multiplying rounds by a candidate count.

**Maximum TWE per active side** is an upper safety ceiling. For a ceiling of 8, the AI may choose a positive interval ending at or below 8, or justify a fixed value for a controlled experiment. The Template does not prescribe `[8,8]` or a particular lower bound. The reviewed ceiling is preserved in Loop goals and checked against effective base settings, search bounds and runtime/scenario overrides before preparation and during later changes. GPU directions must also stay on or off throughout the search. The AI explains its initial interval and subsequent experiments.

GPU compatibility is checked before reviewing optimizer/Loop proposals, saving a Loop definition and queueing or starting a run, and checked again before execution. An active side must retain strictly positive exposure over its entire search range; a disabled side must stay disabled. For example, Long exposure bounds `[0, 8, 0.01]` are rejected with a field-specific error; `[0.01, 8, 0.01]` is a possible correction that keeps the maximum at 8. PBGui never applies that correction silently. Runtime overrides and every training scenario participate in the check. A rejected preparation keeps its original error; an attempt that never launched is not reported as a missing optimizer result.

**Send to AI Chat** sends the generated English request to a new chat using your selected AI provider/model and opens the shared AI drawer. It sends the text to that external provider and uses tokens. An existing message draft is preserved. Sending the request does not itself rent a worker or start a Loop. The generated request includes the technical round/proxy/time settings to be included in the subsequent reviewed Loop proposal. The normal proposal approval remains required. Template selections survive browser reload within the current tab; free-text objectives and additional instructions are not stored in browser storage. Reopening automatically reloads available configurations and markets. The open window and its geometry are restored after browser reload; it preserves your current Optimize view.

A normal optimizer on Vast.ai does not need an AI Loop. Save its optimizer config, then ask the AI to run that config on Vast.ai with the desired stopping rule. Review the single-job cloud proposal: it shows iterations, GPU requirements, maximum hourly price, budget, duration and convergence settings. Approval can rent one GPU and runs only this optimizer; PBGui cleans up the rental afterward. The reviewed job can start while the shared cloud queue stays paused; other waiting jobs remain paused. A later Pause or End still prevents new dispatch; a pause during review/preparation requires a fresh proposal. Global Auto rent and shared convergence preferences are unchanged. Local optimizer queue/start proposals explicitly target the PBGui host and do not rent a GPU.

For “run until no further improvement”, the AI Vast start uses a reviewed safety
ceiling of 20,000,000 iterations instead of a small limit inherited from the saved
config. It stops when the configured convergence detector reports stagnation, or
when the rental budget/time limit is reached; the iteration ceiling remains a
final limit. Without stagnation stopping, the saved iteration limit is retained.
The saved config and already reviewed jobs are not changed. Create a new start
proposal to use this policy.

### Local OHLCV Python analysis

Candle analysis uses selected local data passed to Python through JSON stdin. It requires neither Bubblewrap nor AppArmor changes. PBGui reads only the requested exchange, dataset (`1m`, or Hyperliquid `1m_api`), mapped markets and UTC minutes. An optional PB8 Run/Backtest config snapshot can be included. The approval freezes the exact code and dataset; later source changes do not change it. Python cannot read the data directory, write files or use the network.

`propose_ohlcv_python_analysis` takes base `coins`, `start_time`, exclusive `end_time` and `code`; date-only boundaries mean UTC midnight. Stdin has `columns`, `series[].candles` and per-market `coverage`. Missing minutes are reported without interpolation. Include EMA warmup explicitly. Above 250,000 coin-minutes or 32 MiB, split the request by coin/time with overlapping warmup; data is never silently sampled or truncated. The review shows markets, interval, coverage and a dataset digest instead of putting every candle into the model context. Existing workspace-file Python remains a separate Bubblewrap-dependent feature.

Browser action receipts tolerate malformed Unicode from truncated page labels while preserving the context schema, redaction and size limits. Completed clicks are not repeated when only their acknowledgement fails; the drawer retries the acknowledgement with backoff. A new accepted user turn dismisses old unconfirmed page actions so they cannot replay against a later page state. Other typed selection handoffs remain available.

On PB9 Optimize, config proposals and normal Vast runs stay on PB9. The cloud review shows the generation; its execution receipt supplies the actual cloud job ID for status and log access. Missing context never silently selects PB8. Read-only comparisons with older generations remain available.

Native PB9 metadata is available as a compact template/metric summary, with section, dictionary path and pagination for detailed registries. The shared window-preview tool and typed scenario_template proposal input preserve Training/Holdout plans. A trusted config-save proposal does not prohibit the subsequent, separate cloud-run review. Research-only conversations keep their original restrictions.

Normal PB9 optimizer proposals created without research restriction resume the requested workflow automatically after an approved save. PBGui tells the same chat which PB9 config was saved; a requested Vast start is prepared for its own explicit review. Saving a config never approves a job or rental. Research-derived changes described below still receive only a completion receipt and never restore action permissions.

If a PB9 config is saved in an analysis-only chat, the approval receipt explicitly reports that actions are blocked. Use **New** and refer to the saved config to prepare a run; the old chat remains restricted.

## Live comparison

Select rows in Backtest **Results** and ask “Overlay my Dashboard account example in Compare and normalize the curves.” Specify the account explicitly. For numerical analysis the AI can read up to 366 UTC days for one account per request. The selected AI provider receives the requested realized income and estimated balances. Cash flows can distort estimates.

After a migration from **Run** completes, use **Create disabled Run** in the report to save the winning configuration for the original account. Confirm the account and config. Existing Runs stay unchanged. Migrations from backtest results do not offer this action.

Under **Results** on any Backtest page, ask AI Chat to show the PB7 original, the PB9 winner and the live account together in **Compare**. The chart can mix PB7, PB8 and PB9. **Estimated days** flags incomplete hourly balance history. Unexplained changes are not proof of a deposit or withdrawal.

## Approval mode

The compact **Auto: OFF / ✓ Auto: ON** button (tooltip: **Approve for me**) directly below **Send** and the microphone, beside the textarea without an extra row, is off by default (**Ask every time**). Press it to enable automatic approval; green/pressed means on. Press it again to turn it off. The button updates only after the server confirms saving. Enable **Approve for me** to authorize new public candle downloads, local backtest batches and exact starts, local optimizer queue/start actions, new local optimizer configurations, and new dashboards automatically for your PBGui user. The setting persists across chats and reloads; switch back to revoke it for subsequent actions. Existing pending proposals still require their displayed review. Automatic executions remain in Activity and action history with their approval source.

Deletion, existing-config overwrites, live trading/account changes, money transfers, cloud rentals and rental settings, host control, arbitrary Python, publication and unknown action types always require manual approval. The mode grants no new transfer or trading capability. Questions about goals or shortening a test period still require your answer. The server checks actual action payloads, ownership and existing execution limits; a model cannot classify its own action as safe or enable this setting.

If a model announces an approval card without creating a proposal, supported tool loops ask it once to create the real proposal or explain the blocker. An unconfirmed approval claim is not shown as an available card.

**Chat settings** folds the provider, model search, model, reasoning/speed choices, usage and Include page context checkbox. The summary keeps the selected model and reasoning visible. The open state is remembered in this browser; choosing a model folds the panel. **New**, page-context chips, the message draft and the latching approval button remain accessible. **Approve for me** is highlighted even while settings are folded.

AI navigation can open a closed top menu for an exact, unique registered destination such as **VPS Manager**. The destination page must acknowledge navigation before further actions. This does not start an update or bypass its confirmations; hidden non-navigation buttons remain unavailable.

Unconfirmed browser clicks expire after their waiting period and are not replayed after reconnect or API restart. Reissue the explicit request if navigation was not confirmed; opening a chat must not execute an old failed click.
