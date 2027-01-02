# AI provider parity audit

Mani's requirement, recorded 2027-01-01: shared PBGui AI functions must not be arbitrarily restricted to individual providers. See the mandatory [architecture standard](../architecture.md#ai-provider-neutrality). This audit records observed code behavior, not approval of existing restrictions or a claim about who originally chose them.

## Corrected gaps in v2.20.8

| Workflow | Current restriction | Evidence | Status |
| --- | --- | --- | --- |
| Adaptive PB9 strategy studies and migration refinement | Existing implementation planned AI follow-up rounds only through Claude; other providers used interpolation. | `backend/ai/ai_strategy_advisor.py`, `ai_strategy_study.py`, authenticated selection in `ai_chat.py`, migration UI. | Included in v2.20.8 for Claude Agent, ChatGPT, OpenCode Go/Zen, DeepSeek and OpenRouter. 321 focused offline tests passed. Live-provider validation remains pending. Old interpolation approvals preserve their reviewed behavior. |
| Approved web research | The previous research entry points excluded Claude Agent and OpenRouter. All six providers are now accepted locally; ChatGPT retains native isolated search and the other adapters share reviewed query planning, Exa retrieval and source-backed reporting. | `backend/ai/ai_research.py`: provider allowlists in both entry points; provider execution, cancellation and synthesis adapters. | Included in v2.20.8, including key isolation, source requirement, optional final synthesis, owner-scoped cancellation and disconnect revocation. Offline regression coverage passed; live-provider validation remains pending. |
| Autonomous AI Loops | The previous preflight/API schema excluded OpenRouter. OpenRouter now uses the shared evidence dialog, model-bound privacy routing, context checks and durable decision ledger locally. | `backend/loops/pb8_loop_ai.py`, `pb8_loop_ai_v2.py`, `pb8_loop_ai_policy.py`, shared Loop API and OpenRouter transport. | Included in v2.20.8, including native and JSON evidence readers, retained reasoning signatures, reviewed paid-model token/USD limits, request/cache-write charges and bounded retry/cancel behavior. Offline tests cover both the adapter boundary and full HTTP reader roundtrip; live-provider validation remains pending. |

## Differences requiring review or explicit capability reporting

- Chat tool budgets differ: ChatGPT and Claude have a 64-tool hard limit; other tool-capable chat adapters use different round/call bounds. Check whether each difference is necessary and justified. This audit does not assert that all providers must use an identical raw token or API request limit.
- The Claude drawer can automatically replace a disappeared model with a newer version of the same family and display that change. Review this behavior against exact model selection and explicit user choice. Do not extend it to other providers or background approvals without authorization.
- Fast/service tiers, reasoning values, image input, authentication and reported usage genuinely depend on provider/model APIs. These are native options, not evidence that general PBGui workflows should be exclusive. Missing API support must be stated accurately.
- Jev is an explicitly named third-party classification service requiring its own OpenRouter connection. Keep this dependency explicit and distinguish it from general result analysis, which must remain available to the selected general model.

## Shared foundation already present

Coin Refresh read/configuration now uses the common capability registry, approval persistence and executors for all integrated providers. Offline coverage checks identical tool schemas across Codex, Responses, Messages and chat-completion transports, real temporary settings persistence, owner/conversation isolation, stale previews and replay after restart. On 2027-01-02, a genuine OpenCode Go `gpt-6-luna` chat on the isolated demo read Binance settings, proposed restricting updates to BTC/HYPE/SOL with defaults, awaited approval, saved through the real approval API and read back the exact result. An additional all-coins recommendation remained an unsaved preview. This is live evidence for Go, not live verification of every provider. The change adds the specific previously missing Market Data capability; it does not claim universal coverage of every PBGui operation.

The chat-completion, Responses and Messages tool catalogs are generated from the common `AICapabilityService._tool_specs()` registry. ChatGPT's tool handler and other agents route actions through authenticated `_dispatch_page_capability`. Preserve this common authorization path rather than creating provider-specific business rules.

## Completion criteria

For each gap: verify the full workflow, implement the missing adapter using the same business/evidence contracts, test approved model/account binding and background recovery, expose truthful limits in the UI and EN/DE help, and record offline versus live verification separately. Do not silently reroute tasks, substitute interpolation or treat a documented gap as an approved exception. Further product fixes and releases remain separate authorized work; this audit itself changes no provider connections, running videos, model calls or runtime configuration.
