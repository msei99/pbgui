# Copilot instructions (pbgui)

## ⛔ MANDATORY — Before finishing ANY task

These three steps are REQUIRED after every change, no exception:

1. **Changelog** — Add entry to `releases/unreleased.md`. NEVER skip, even for small fixes.
2. **serial.txt** — If ANY file under `api/`, `PBApiServer.py`, or any module imported at API startup was changed: increment `api/serial.txt` by 1.
3. **Commit/push** — ALWAYS ask user before committing or pushing.

Failure to do steps 1–2 is a bug, not an oversight.

---

## Release workflow

- Release steps are in `RELEASING.md`.
- For each release `vX.YY`:
  - `pbgui_purefunc.py`: bump `PBGUI_VERSION`.
  - Move `releases/unreleased.md` notes into `releases/vX.YY.md` and update `CHANGELOG.md`.
  - `api/serial.txt`: increment so running clients show the restart requirement.
  - Commit: `Release vX.YY`, tag `vX.YY`, push branch + tags.

## Project conventions

- **Mandatory AI provider neutrality:** Follow [the architecture standard](../docs/architecture.md#ai-provider-neutrality) and [provider parity audit](../docs/roadmap/AI_PROVIDER_PARITY.md). Implement shared PBGui AI capabilities across integrated providers with common orchestration and isolated protocol adapters. Provider-exclusive business features, silent interpolation and provider/model substitution are forbidden. Exceptions require a verified technical reason and Mani's explicit approval; agent convenience or missing adapter work is not a reason.

- **Required project-wide stack:** Python, FastAPI and browser Vanilla JS; see [docs/architecture.md](../docs/architecture.md). Do not add Node.js, npm packages or JavaScript server/build/test runtimes. Use the existing PBGui Python environment and compatible Python packages. Treat existing Node-based tooling as migration work, not permission to add more.

- FastAPI UI routes live under `api/`; pure helpers live in `pbgui_purefunc.py`.
- Exchange operations (CCXT, market fetch, symbol info) belong in `Exchange.py`.
- Database operations belong in `Database.py`.
- Use `:material/...:` icon buttons for compact inline navigation (e.g. `:material/arrow_left:` / `:material/arrow_right:` for month navigation). Prefer material icons for concise controls consistent with existing UI.
- When showing/exporting configs as JSON, use real JSON serialization (`json.dumps`) so `null/true/false` are preserved (avoid Python `None/True/False` formatting).

## Chat trigger phrases

- If the user writes `Bitte in Todo festhalten:`, store the content in `docs/roadmap/TODO.md` (do not store it in repository root files).
- If the user writes `Merke Dir:`, store the content as a persistent instruction in this file (`.github/copilot-instructions.md`) under `## Persistent Notes`.

## Persistent Notes

- Future `Merke Dir:` entries must be appended here as short bullet points.
- Before writing any `Merke Dir:` entry to the file, show the planned text as a proposal and wait for user confirmation.
- Always write `Merke Dir:` entries in English, even if the user submits them in German.
- **NEVER make large unsolicited design changes**: no module rewrites, file deletions, architecture overhauls, or replacing/deleting existing code without explicit user confirmation. Always propose first, ask, wait for "Yes" — then implement.
- **Never extend the scope of a task on your own**: if you think something additional should be done, ask first — never silently do more than was requested.
- **Stop immediately when the original request is satisfied**: do not write additional scripts, run extra tests, or take further actions beyond exactly what was asked. If something seems useful, ask first — never just do it.
- **Always ask before committing and pushing**: never commit or push code without explicit user confirmation first.
- **Never deploy/copy files to manibot01 (or any remote server) without explicit user permission**: do not use `rsync`, `scp`, `ssh` file writes, or any other method to push changes to remote servers unless the user explicitly asks for it in the current request.
- **Symbol resolution always uses the mapping file** (`data/coindata/{exchange}/mapping.json`) — never ad-hoc CCXT market fetches or hardcoded prefix lists. For USDT linear perps filter on `quote == "USDT"` and `swap == True`. See `bybit_best_1m.py` (`_get_bybit_usdt_symbol`) and `binance_best_1m.py` (`_get_binance_symbol`) as reference implementations.
- GUI language is English throughout; only guides/tutorials are offered in both English and German.
- **Logging architecture (3-tier model)**:
  - **Tier 1 — Daemon logs** (each own file): services with their own long-running daemon loop. Do NOT add to `LOG_GROUPS` — they get `data/logs/{service}.log` automatically.
  - **Tier 2 — Data pipeline logs** (each own file): data pipeline components (database, exchange, market data, sync). Do NOT add to `LOG_GROUPS`.
  - **Tier 3 — `PBGui.log`**: UI helper classes without their own daemon loop. MUST be added to `LOG_GROUPS` in `logging_helpers.py` (single source of truth for routing).
  - Routing is handled via the `LOG_GROUPS` dict in `logging_helpers.py` — **never** hardcode the `logfile=` parameter at call sites.
  - The service tag (e.g. `[VPSManager]`) is always embedded in each log entry → grep works even in a shared file.
  - All logs go to `data/logs/` — never to any other directory.
  - **No direct `print()` or `logging.xxx`** in GUI modules — exclusively use `_log('ServiceName', msg, level='...')` via `from logging_helpers import human_log as _log`.
- **FastAPI-only UI**: new and rewritten GUI code must use FastAPI + Vanilla JS (REST endpoints + WebSocket, no JS frameworks). Do not reintroduce Streamlit pages, polling fragments, or custom components.
- **API server restart detection via `api/serial.txt`**: The file `api/serial.txt` contains a single integer (e.g. `1`). The running server reads it at startup and compares via inotify/SSE. **Whenever you change FastAPI code that requires a server restart** (any file under `api/`, `PBApiServer.py`, or any module imported at startup), you MUST increment the number in `api/serial.txt` by 1. This triggers the orange "Restart" button in the nav bar for all connected users. Never forget to bump the serial after API-level changes.
- **Changelog discipline**: After every feature or bugfix, immediately add an entry to `releases/unreleased.md`. Never finish a task without updating the changelog.
- **Changelog versioning rule**: Keep unreleased work only in `releases/unreleased.md`. When releasing, move those notes into a dedicated `releases/vX.YY.md` file and update `CHANGELOG.md`.
- **README rule**: `README.md` is no longer the release-history source. Keep release notes in `CHANGELOG.md` and `releases/`, and keep the technical version in `pbgui_purefunc.py`.
- **Log viewer integration pattern**: All log viewing in FastAPI pages MUST use the shared `LogViewerPanel` class (`frontend/js/log_viewer_panel.js`). Include via `<script src="/app/js/log_viewer_panel.js?v=N"></script>`. Create with `new LogViewerPanel({containerId, wsBase, token, defaultHost, defaultFile, defaultService, presets, showRestart, height, onFileChange})`. Public API: `open()`, `close()`, `setHost(h)`, `setService(s)`, `setFile(f)`, `fetchFile(f)`. Supports local file mode (host=`'local'`) and VPS service mode (host=hostname). For rotated log files (`.1`, `.2`, etc.), use the `onFileChange` callback to load rotation data via the logging API and offer a version dropdown; switch via `fetchFile(rotatedName)`. Never write inline log viewer code in individual pages.
- **Always use `pb7_config.py` for passivbot configs**: Loading and saving any passivbot config (backtest, optimizer, live) MUST go through `load_pb7_config` / `save_pb7_config` from `pb7_config.py`. Never read or write config JSON files with raw `json.load`/`json.dump` alone. The pattern is: **Load**: `json.load()` once to extract `pbgui` section, then `load_prepared_config()` for passivbot normalization/migration, `strip_config_metadata()` to remove `_raw`/`_transform_log`, re-attach `pbgui`. **Save**: `json.dump()` the full dict (passivbot + pbgui sections) as-is — passivbot normalizes on next load. **Exception — Override config files (COIN.json)**: These are sparse diffs containing only override params (`bot.long`/`bot.short` + `live`). **Load**: `json.load()` then `prepare_config()` (from `config.load`) with `live: {}` injected if missing, then `strip_config_metadata()`. **Save**: raw `json.dump()` — write exactly what the frontend sends (sparse override dict). Do NOT use `load_pb7_config`/`save_pb7_config` for override files.

## Repo boundaries (important)

- Do not modify PB7/PB8 bot code (e.g. workspace folders `pb7/`, `pb8/`, or upstream Passivbot repositories) unless the user explicitly asks/approves first.

## Guides & tutorials (pattern)

- New user-facing guides/tutorials MUST be Markdown files in:
  - `docs/help/` (EN)
  - `docs/help_de/` (DE)
- The first Markdown line MUST be a `# Title` heading; the central Help index uses it as the label.

- Any page that introduces a new guide/tutorial MUST add a persistent `Guide` button in the page header (top-right), opening an in-page modal (Language toggle + Topic select).

- Header placement MUST follow the existing FastAPI page-header pattern.

- Topic preselection MUST be done via substring match (e.g. default_topic contains "PBData").

- DO NOT place the Guide button inside the body, expanders, or between inputs.

- If a Help modal already exists on the page/module, reuse that behavior (do not invent a new modal flow).
  - Prefer opening the modal (don’t navigate away) so user context is preserved.

- **Guide sync is mandatory for user-facing changes**:
  - If a page’s visible behavior, labels, workflow, defaults, or warnings change, update the matching guide(s) in the same task.
  - For pages with EN+DE guides, update both `docs/help/...` and `docs/help_de/...` together.
  - This explicitly includes the API Keys page and `20_api_keys.md` when API key or TradFi provider UX changes.
  - Before finishing, verify guide parity by checking changed UI strings/options against guide text.
  - Do not leave placeholder-only translations when a full EN guide exists; provide a real DE update.

## Backups before mass edits

- **ALWAYS** create backup before using sed/awk/Python scripts for mass edits (>10 locations).
- Pattern: `cp file.py file.py.backup` before edits, `rm file.py.backup` after verification.
- Or use git: `git add file.py && git commit -m "WIP: before mass edit"` then `git restore file.py` if needed.
- Especially critical for: `sed -i`, regex replacements, multi-file changes.

## Commit messages

- Keep commit messages short and user-focused.
- Describe WHAT was added/changed, not HOW or debugging details.
- Example: "Added step parameters to optimizer" ✅
- Not: "Fixed bugs in st.number_input, corrected parentheses, added WIDGET_STEP..." ❌

## Passivbot documentation

- Official docs: https://github.com/enarjord/passivbot/tree/master
- Configuration reference: https://github.com/enarjord/passivbot/blob/master/docs/configuration.md
- Use original help texts from `docs/configuration.md` when adding parameters to GUI

## Python versions

- Default: PBGui uses Python 3.12.
- PBGui supports PB7/PB8 only, not PB6.

## Logging

- **ALL logs** MUST go to `data/logs/` directory.
- **NEVER** create log files in data directories (`coindata/`, `caches/`, etc.).
- **Never** use the standard Python `logging` module or `print()` in GUI modules.
- Exclusively use `_log('ServiceName', msg, level='...')` via `from logging_helpers import human_log as _log`.
- Log file routing is determined by `LOG_GROUPS` in `logging_helpers.py` (see 3-tier model in `## Persistent Notes`).
- Always pass tracebacks via `meta={'traceback': traceback.format_exc()}` — never use `traceback.print_exc()`.

## Module responsibilities

- `pbgui_purefunc.py`: Pure Python helpers
- `Exchange.py`: Exchange operations (CCXT, market fetch, symbol info)
- `Database.py`: Database operations
- `PBCoinData.py`: CMC API, symbol lists, dynamic ignore
- `PBRun.py`: Live instances, bot status

## Data organization

- `coindata/`: CMC data, exchange mappings
- `data/`: User data, instances, configs
- `data/logs/`: All logs (pattern: `{ModuleName}.log`)

## Error handling

- Always log exceptions before showing popup
- Rate limiting: use `sleep()` between API calls
- Retry only for transient errors (Network, Timeout)
- Never blanket catch without logging

## File operations

- Atomic writes (write to temp file, then rename) are required for any file that could be read by another process during writing, or where a partial write would leave the file in a corrupt state (e.g. config files, PID files, JSON data files). Not needed for log files or one-time creation.
- When reading files, always sanitize content (e.g. `.strip()`) and handle parse errors (`ValueError`, `JSONDecodeError`, etc.) explicitly — never assume well-formed input.
- Check `Path.exists()` before read
- JSON with `indent=4` for readability
- Never overwrite on fetch/parse failure
- Use `pathlib.Path` instead of string concatenation

## Naming conventions

- `snake_case` for variables/functions
- `PascalCase` for classes
- Private methods: `_leading_underscore`
- Constants: `UPPER_CASE`

## Testing

- **ALWAYS** use `venv_pbgui` virtual environment for running PBGui tests.
- Test command: `/home/mani/software/venv_pbgui/bin/python -m pytest tests/`
- Test structure follows Passivbot conventions:
  - Tests organized in subdirectories: `market_data/`, `config/`, `ui/`
  - Test files: `test_*.py`, functions: `test_*()`
  - Use test classes to group related tests
  - Use `@pytest.mark.parametrize` for multiple similar cases
  - Document with docstrings: module, class, and function level
- Write clear, focused tests with descriptive names and assertion messages.
- See `tests/README.md` for complete testing documentation.

---

## ⛔ REMINDER — BEFORE YOU FINISH (check this every single time)

1. ✅ **Changelog** added to `releases/unreleased.md`?
2. ✅ **`api/serial.txt`** incremented if `api/`, `PBApiServer.py`, or frontend files changed?
3. ✅ **Not committing/pushing** without explicit user confirmation?

If any answer is NO — go back and fix it before responding.
