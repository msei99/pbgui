# PBGUI Services Overview

A stopped service or disabled autostart does not mean systemd migration is pending. Manage these settings with the existing Start/Stop and Enable/Disable controls. Migration remains necessary for missing required units or legacy startup files.

If PBData settings fail to load, the settings panel shows an error and a Retry button.

The Services page shows and controls all PBGui background services in one place.

## Service overview

The page opens with a card grid showing all services at a glance. While the service status is loading, cards show “Loading status…” and action buttons appear after the status arrives. Each card displays:

- The service name
- A status indicator (green dot = running, red dot = stopped)
- Action buttons: **Start** when stopped, **Stop + Restart** when running

Click a card to open that service's detail panel.

While status is loading, the overview and detail panels show **Loading status…**, with neutral sidebar and status indicators and no service action buttons. If a status request fails, they show **Status unavailable** instead of reporting services as stopped. Service actions remain hidden until a successful status update. Polling retries automatically every five seconds while the page is visible and resumes when you return; recovery restores the current status and actions without resetting your panel, tab, or unsaved settings. Worker and migration status are independent of these service status failures.

The Overview also includes a dedicated **Workers** card. It opens the admin-only worker area for queue workers, sync/watcher workers, and internal helper tasks.

Overview reads live worker state directly; detailed queue statistics are loaded when opening Workers. Status updates run automatically.

| Service | Purpose |
|---|---|
| **PBCluster** | Replicates Cluster Sync state and materializes approved V7/API-key changes to joined nodes |
| **PBRun** | Starts/stops local Passivbot bot processes and manages dynamic coin filters |
| **PBData** | Fetches account data (balances, positions, orders, history, executions) via REST and live prices via public WebSocket |
| **PBCoinData** | Uses the shared CMC credential pool, fetches CoinMarketCap data, and builds exchange symbol mappings for dynamic filters |
| **PBAPIServer** | Runs the FastAPI backend (REST + WebSocket) that powers the Dashboard, VPS Monitor, Job Queue, live alert handling, and all real-time features |

## Starting and stopping services

Use the **Start**, **Stop**, or **Restart** buttons on each card or in the control strip at the top of a service's detail panel. Changes take effect immediately.

The clicked API Server restart button shows progress until the request finishes, including in the compact card view. A temporary failure while loading a service's **Settings** does not lock the tab; reopening it retries the request.

## Service detail panels

Under **System → PBGUI Services**, saving **Settings** for **PBCoinData**, **PBData** or **PBAPIServer** shows a result above the service panels, even if you switch panels before the request finishes. Success includes the server's apply message when available. Each result has its own **Close** button; errors stay visible until explicitly closed, and another service's success does not replace them. Existing inline feedback remains available.

Save requests, including reading the response body, time out after 15 seconds. **Save unconfirmed** means a timeout or connection interruption prevented confirmation; the server may already have saved the settings. There is no automatic retry. Check the persisted settings before deciding to save again. Panel switches preserve your inputs and do not cancel the save. Leaving the page cancels pending client requests; returning from the browser cache shows a persistent service-specific **Save unconfirmed** result for each interrupted save without reviving old requests, timers or locks. Already completed results are not reclassified; newer inputs, dialogs and results are preserved. Browser reload restores the panel and tab and loads persisted settings; it does not preserve an unsaved draft.

Click a service card (or its sidebar entry) to open a dedicated detail panel with:

- A control strip showing the service status and action buttons
- Tabs for different views (where available):
  - **Log**: Live filtered log viewer
  - **Pool**: CMC key lifecycle, readiness, usage, cooldown and lease status (PBCoinData only)
  - **Settings**: Service-specific configuration
  - **Status**: Runtime status (PBData only)

Use the sidebar on the left to switch between services or return to the Overview.

## Workers panel

Open **System → PBGUI Services → Workers → Market Data Queue** to inspect the embedded Jobs Monitor. The authenticated standalone entry is `/api/jobs/main_page` beneath your PBGui application prefix. Both this entry and static monitor embeds keep API, WebSocket, notification, and stylesheet requests on the same origin and retain the application prefix. Existing `embed`, `exchange`, and `job_type` URL parameters also work on the standalone entry.

The **Workers** sidebar entry opens a dedicated admin panel inside the Services page. It is intended for operations and troubleshooting, not for day-to-day bot usage.

The panel groups workers into:

- **Queue Workers**: shared Market Data queue worker plus separate PB7/PB8 Backtest and Optimize queue controllers and the **PB9 Optimize Queue** controller. Stopping a PB8 or PB9 controller pauses automatic scheduling only; detached optimizer jobs continue running.
- **Sync / Watchers**: API key file sync watcher, V7 config sync watcher
- **Internal Helpers**: archive sync and HLCVS cleanup background tasks

For each worker you can inspect:

- Running/stopped state
- Small runtime statistics such as queued items, active jobs, connected hosts, or watchdog state
- Start/Stop/Restart actions where supported
- A local log viewer when the worker writes its own log file

Stop and Restart actions in the Workers panel ask for confirmation before the command is sent.

Some workers expose a monitor instead of a dedicated local log. For example, the shared Market Data queue worker uses the Job Monitor because job logs are tracked per queued job. In those cases selecting the worker embeds the monitor directly in the right-hand log pane, keeps it in place during worker refreshes, and lets you stay inside the Services page. The embedded Job Monitor now exposes `View` for full job details and `Run` on pending rows; `Run` requests one extra manual same-type parallel slot, so one selected pending job can start alongside the already running job of that type. Run and Cancel actions show their pending state and reject repeated clicks until fresh job state arrives. Active rows also keep a stable queue/start order now, so live progress updates no longer reshuffle two running jobs against each other. `View` and `Log` dialogs are clamped to the visible browser viewport as well, and they now track both the outer page scroll offset and clipping parent panels, so their close button stays reachable even when the monitor sits inside a taller embedded region whose header is already above the visible browser window.

## Typical startup sequence

A healthy setup usually starts services in this order:

1. **PBCoinData** — builds symbol mappings; CMC-backed dynamic filters require an active materialized pool key
2. **PBRun** — starts bot processes (uses mappings from PBCoinData)
3. **PBData** — provides live market data for the Dashboard
4. **PBCluster** — handles Cluster Sync for joined nodes when cluster mode is enabled
5. **PBAPIServer** — enables Dashboard, VPS Monitor, Job Queue, and real-time features
6. **PBAPIServer VPS Monitoring Alerts** — configure Telegram routing and in-GUI alert visibility inside the API server settings when needed

Stored Telegram Bot Tokens and Chat IDs are write-only. The settings page shows only whether both values are configured. Leaving the fields blank preserves the stored values; enter a new value to replace it, or select the explicit clear option to remove both credentials.

## Troubleshooting

## When settings apply

PBData and PBCoinData settings are validated and applied by their owner on the
next scheduling cycle. VPS Monitor hosts, thresholds, Telegram routing, and UI
settings are watched and applied live. API bind host, port, CORS, and SSH log
wiring are startup invariants and require an API restart; PBRun identity and
PB7 paths require the owning service to restart. PBCluster, Monitor Agent,
remote INIs, request-local values, and job-local worker settings deliberately
have no global INI watcher.

- A service shows a red dot but should be running: check the corresponding log in the service's Log tab for errors
- **PBRun** lists look stale: confirm **PBCoinData** built its mappings successfully first
- After config change: restart the affected service via the Restart button

Settings saves are locked while pending. Validation errors identify the affected field rather than displaying a generic object.

The navigation Restart action shows progress immediately after confirmation and ignores duplicate clicks. PBGui reconnects automatically and verifies that a new API instance is running before reloading the current page. A lost restart response is checked without automatically submitting another restart.

Restart uses the established direct workflow: PBGui checks protected work, schedules the outdated local services through systemd, and confirms success only after scheduling. The browser then reconnects and verifies the replacement API. While protected work such as a PB9 inspection is running, the request stays queued and displays its reason. It continues automatically as soon as the work finishes; do not click Restart again. Waiting does not consume the reconnect timeout. Browser reload restores the pending restart progress. With no protected work there is no added waiting interval. Detached bot, backtest and optimizer processes remain independently owned.

PBCoinData ownership verification accepts coherent NAS automounts unrelated to its evidence paths. Ambiguous mounts over protected paths still report Unknown. Hidden tabs release their navigation status stream and reconnect automatically when shown.

Press Escape to close the active Services Monitor Help, Prices, result, CMC key, or CMC authority dialog. A CMC dialog remains open while its mutation is in progress.

The Prices dialog updates prices automatically every five seconds and ages every second, preserving text selection and scroll position. Updates pause while the browser tab is hidden and resume immediately on return. Concurrent viewers share a server snapshot for up to three seconds.

If the code version changes during a restart, PBGui performs one follow-up restart after the replacement API is available. The progress display identifies services still running older code. Persistent failures remain visible instead of repeatedly restarting services.

Remote PBGui updates and branch switches restart PBData when it was already running, while preserving its existing autostart setting. An inactive PBData is not started by the update.

Each reconnect status request has a five-second deadline; an unanswered request is retried automatically instead of freezing the progress indicator.

Restart closes disposable GET event streams before the API drains connections. Credential checks still run; unchanged private files retain their metadata so valid scan evidence can be reused. AI action recovery remains mandatory before readiness; only retention cleanup of terminal records runs afterward.

The PBGui-managed API server also closes its read streams before draining connections on external systemd stops and SIGTERM. This prevents open event streams from exhausting the graceful-shutdown timeout. Independent bot, backtest and optimization processes retain their own lifecycles.

API restart uses a shared source-read barrier: background config reads can continue, while real installations and source updates retain their exclusive barrier. Interrupted analysis recovery runs before unrelated controller warmups; approved-action replay still completes before readiness.

Both restart entry points use the live API instance. While an accepted restart drains connections, new GET polls receive a temporary 503 with Retry-After; the browser reconnects automatically.

Both the navigation Restart action and the API Server Restart action include an
outdated local VPSMonitor before restarting the API. Its startup serial is
checked independently of older RPC capabilities. A reachable legacy monitor
without a startup serial is upgraded once through the same action; a current
monitor is left running. Remote VPS services and trading bots are not restarted.

The status display samples current operation owners; the restart action additionally checks persisted recovery and deployment gates before accepting the handoff.

Browser tabs share passive restart-status checks. Completed inspections remain available for three seconds, measured from completion so a slow scan cannot expire before its result is consumed. The display cache is invalidated when the code serial or runtime restart reasons change; restart actions still run their complete checks afresh. Slow display checks return a temporary retry response instead of holding every tab open. Pareto analysis and exchange WebSocket dependencies load on first use rather than during the API import.

When VPSMonitor starts or restarts, its initial SSH connections have up to 60 seconds to re-establish before a new offline alarm is created. This runs in the background and does not delay API restart; connection status remains visible. A first successful connection ends this allowance for that host, so a later disconnect is reported normally. Authentication failures are reported immediately. A host still unreachable after the interval generates the normal alarm. Existing active alerts stay active until actual recovery; reconnecting successfully without a preceding outage does not send a recovery notification.
