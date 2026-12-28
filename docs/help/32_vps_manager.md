# VPS Manager

PBGui updates and version switches stop if Git finds modified, staged or untracked files. Review `git status` and save your changes first. Normal updates require a fast-forward. Setup leaves existing checkouts untouched.

For older installations, update the controlling master first. If its own update is blocked by legacy Cluster Sync files, use the latest web installer. Then choose **Update PBGui** on each VPS. The updated installer and master recognise the two legacy files in the PBGui root before fetching. No manual Git exclusions are needed. PBCluster checks for a verified duplicate after synchronization.

Overview columns initially fit their contents. Scroll horizontally within the table to reach PB9 GitHub and Reset view. Hover over a shortened custom commit to see its full hash. Double-click the right edge of a header to fit that column again and save its width in this browser. Press Home on the focused separator to restore the default.

If an Ubuntu security package download returns HTTP 404 during the upgrade, PBGui retries once using archive.ubuntu.com with temporary package lists. Signature checks remain enabled. System sources stay unchanged. Check the final Ansible recap to see whether recovery succeeded.

## Passivbot v9.0.0 release targets

Normal **Install/Update PB8** uses the final v8.2.1 release commit, never the
current `master` branch. PB9 uses its separately reviewed release pin. Version
cards and update buttons compare with those same pins, including offline; a
matching detached checkout is labelled **pinned**. A custom version selection
remains explicit. PB8 normal updates return to the approved release; PB9 normal updates preserve the host's saved choice.


### PB9 Versions

Open **System → VPS Manager → Local Master or a VPS → PB9 Versions**.
Choose **Recommended**, an official `v9` release tag, **Latest master**, or a
full 40-character commit from the official Passivbot repository. The page resolves
and displays the exact commit automatically before **Install selected PB9 version**
becomes available. A changed upstream reference requires another review; opening
the page, choosing a version or resolving a commit never starts an installation.

The choice is saved **on that host only after a successful verified installation**.
Normal **Update PB9**, bulk runtime updates and PBGui updates preserve it. A tag or
commit remains fixed; Latest master follows the latest official master when you
explicitly update it. Choose Recommended and install it to return to PBGui's tested
source. Rollbacks use the same config checks and matching binary-wheel verification.
An incompatible enabled/running config must be reviewed before changing versions.

New Vast jobs require the local PB9 commit and schema to match the worker.
Install **Recommended** (`6cbb0431`) to use the same Bybit coin ages on both.
Existing rentals keep their original image.
The form, host and exact view survive browser reloads; live updates preserve edits.
Official tags are loaded only while this panel is in use. Other hosts are unchanged.
Remote version status needs the updated PBGui monitor agent to report its saved
choice; the installer still reads and honors that host's preference directly.

Before replacing PB9, the updater stages the target wheel, matching Rust
extension and source in a private environment and validates enabled or still-running
managed live configs. Disabled instances with a confirmed absent local process
are kept unchanged and do not block the runtime update, even if their stored
config uses an older schema. The task log names these retained instances. They
stay disabled and must have a reviewed compatible config before being enabled.
An enabled or still-running incompatible config blocks the update before runtime
invalidation or bot stops; the error names it and explains the next step.
No instance needs to be deleted merely to update PB9.
Ordinary PB9 policy edits wait until the update finishes; Cluster changes remain
pending and reconcile automatically afterwards. Protective **panic**,
**graceful_stop** and **tp_only** changes remain available. PB8-only updates do
not block PB9 edits. Long staging work does not hold the live-config lock.
Unchanged, valid runtimes still skip replacement and restarts.

New VPS setup offers PB9 alone or in combination with PB7/PB8. Each generation
has its own source and environment; all use the shared PBRun service. Existing
masters retain their separate **Install PB9 / Update PB9** maintenance action.

PB7, PB8 and PB9 updates compare the verified wheel contents with the installed Python and Rust files. An unchanged, valid runtime is reported as unchanged and does not reinstall dependencies or restart bots/PBRun. A missing deployment receipt or stopped PBRun alone does not force wheel replacement. Missing optional dependencies can be installed without reinstalling identical bot wheels. Changed or missing wheel files still require installation and validation; checks may prepare or transfer a cached bundle before reporting an unchanged runtime.

The Wheel update warning verifies the installed source commit and Rust binary against the deployment receipt; it does not mean a new Passivbot version was published. Legacy flat and package-layout Rust copies are accepted together only when every copy matches the receipt. No files are removed to clear the indicator.

The PB9 update button uses the same source and wheel status as its version card: orange when an update or runtime repair is required, green only when the runtime is ready and its source is verified current. The reviewed release comparison is available offline. Development revisions can share the same `v9.0.0.dev0` version number; compare the displayed commits. Colors update automatically on local masters and remote hosts.

While local-master details are loading, the sidebar shows **Loading local status...** instead of installation/update actions or cache warnings. Navigation remains available. Tasks and the actual cache status appear automatically when the details arrive, including after reloading the current view.

Installed systemd services count as migrated even when stopped or autostart is disabled. Use the existing Services Start/Stop and Enable/Disable controls to manage those states; they do not require another migration. Missing required units or remaining legacy startup files still require migration.

Starting Update Linux or another VPS command saves its required settings locally; it does not implicitly apply firewall or swap changes. Only the explicit Apply/Save configuration action may start Apply VPS Config.


**Guide** opens help above VPS Manager without changing the current view or unsaved inputs. If its topic or content request fails, a visible error alert replaces the loading state; details are logged in the browser console. After connectivity returns, select a topic again or close and reopen Guide.

If the connection drops while **Read VPS settings** is running, the progress panel reports the interruption. After reconnecting, retry the read; it is not replayed automatically.

The **VPS Manager** page lets you add, configure, and maintain remote VPS servers that run Passivbot instances.
Each VPS is managed via Ansible playbooks executed from the Master (local) server.

The default menu entry **System -> VPS Manager** opens the standalone **FastAPI** page.

Under **Settings → VPS Logging**, **Save Log Settings** saves locally in PBGui. While awaiting a reply, it is disabled and shows **Saving...**, including after switching views and returning. Unsaved size edits remain intact during live updates and while a save is pending; edits made after sending require another save. Errors, disconnects and a 30-second response timeout release the button without automatic retries. A timeout or disconnect leaves the save outcome unknown; the backend may still finish. This action does not deploy settings to VPS hosts.

An open VPS Manager input dialog is retained when save feedback arrives; the notification appears above it without replacing its input or moving focus. With no dialog open, save errors still show the normal error window.

---

The host detail **Updates** card counts currently installable upgrades. Packages deferred by apt appear separately in its status line and remain accessible in the details. Deferred-only batches do not turn the card red or highlight **Update Linux**; planned installations and removals still trigger the update warning. Stale or unavailable package data keeps its warning.

## Overview table

The main view shows a table with all servers (Master + VPS) and their current status.

| Column | Description |
|--------|-------------|
| **Name** | Server hostname (Master shown as local) |
| **Role** | 🧠 Master / 💻 VPS |
| **Online** | ✅ reachable / ❌ offline |
| **Bots** | Count of unique running bots currently reported for that VPS |
| **Started** | Last boot time |
| **Updates** | Security updates in red / normal (non-security) updates in blue, for example **3 / 2**. Click the counts for package details. **0 / 0** means no currently installable updates; **? / ?** means classification is incomplete (the pending total remains visible), and **N/A** means no usable count. When APT defers packages, known security/normal counts remain visible; an entirely deferred batch shows **0 / 0**. Hover over the counts for the number of unclassified deferred updates. |
| **PBGui / PBGui Branch / PBGui GitHub** | Installed version, branch, and whether it matches GitHub origin |
| **PB7 / PB7 Branch / PB7 GitHub** | PB7 version, branch, and whether it matches GitHub origin. When PB7 is not installed, all three columns show **-** without a warning icon. |
| **PB8 / PB8 Branch / PB8 GitHub** | PB8 version, branch, and whether it matches the current upstream PB8 revision |
| **PB9 / PB9 Branch / PB9 GitHub** | PB9 version, Python version, branch/commit and comparison with the host-selected PB9 target (Recommended uses the reviewed release pin). Uses the same wheel/runtime warnings as PB8. An absent PB9 installation shows **-**; a blocked installation keeps its warning. |

New PB9 columns appear automatically in previously saved table layouts. Existing hidden columns, sorting and selections are preserved. Running PB9 bots are included in the VPS bot count. GitHub comparisons use the monitor's background cache; opening this table does not fetch Git data.

The Linux Updates dialog closes with either **×** in its header or **Close** at the bottom. A previous password-validation dialog no longer leaves its close button disabled. Normal updates include non-security kernel upgrades; new installations and package removals are listed separately in the details. Stale cached counts retain their visible stale warning.

Overview interactions:

- Click a column header to sort by that column; click the same header again to reverse the sort order.
- Each column header includes a **Hide column** (✕) button while more than one column is visible. Its centered click target is at least 24 × 24 px; clicking it hides only that column without changing the sorting. You can also focus the button with Tab and activate it with Enter or Space.
- The **Reset view** (↺) button at the far right of the header row has the same minimum target size and restores the default Overview columns and default sorting.
- Column visibility and sorting are saved locally in the browser.
- Click and drag across VPS rows to select multiple deploy targets from the Overview table.

Left sidebar:

| Button | Action |
|--------|--------|
| **Add VPS** | Open the add / initialize form |
| **Overview / Settings / History** | Switch between the live Overview table, shared deploy settings, and recent deploy history |
| **Import by Hostname** | Open the manual hostname import dialog from the **Import Host** sidebar section; the hostname must already resolve via local `/etc/hosts` |
| **Import Cluster Nodes** | Preview and import safe SSH metadata from Cluster Sync nodes into local VPS Manager host entries; secrets are not imported |
| **Check Linux Updates** | Recheck package status concurrently on the selected VPS rows and immediately publish each successful result |

The overview uses the normal shared PBGui FastAPI shell. When you switch to **Master** or a specific **VPS**, the left sidebar changes into the view-specific action list. The main overview area stays focused on the table, while host import stays available from the sidebar as a manual hostname-based action or as an **Import Cluster Nodes** action after joining an existing Cluster Sync state.

The Master and VPS detail headers repeat PBGui, PB7, and PB8 version cards with their branch/commit and update status. Installed host facts come from the same monitor-agent snapshot as the Overview row. Upstream branch heads come from the persistent VPSMonitor release cache, so rendering the page never runs Git or network probes.

If a PB8 installation or update ends before validation, VPS Manager keeps the checkout visible but marks PB8 as unavailable. The Overview cell shows a red warning, the detail view displays **PB8 Update Required** with the recorded reason, and the dedicated **Update PB8** action is highlighted until a successful update removes the runtime-invalid marker.

The normal **Update PB8** action intentionally returns PB8 to a detached checkout at the reviewed v8.2.1 release commit. When that detached commit exactly matches the verified upstream revision, VPS Manager labels it `pinned` instead of showing the low-level Git state as `unknown`. **PB8 Versions** can install a selected branch from the official repository or a fork configured on the controlling master.

PB8 updates show one migration notice before starting, including combined PBGui/PB8 actions and bulk runtime updates that include PB8 hosts. After the update, open affected PB8 Run configs, review the marked migration changes and click **Save** to create and send the new config version. Old HSL configs may fail to restart until the updated host receives the migrated config. The v8.6 HSL migration removes yellow/orange tiers; re-backtest configs with active HSL. Optionally, update a VPS with no PB8 bots first, move bots there and save their migrated configs, then update the vacated VPS and repeat. The notice does not create an additional migration wizard or alter config versioning.

**Import Cluster Nodes** reads the local materialized `cluster_nodes` state and imports non-local nodes that have SSH metadata, regardless of their Cluster Sync mode. Disabled Cluster Sync nodes can still be imported into VPS Manager; disabled only means PBCluster should not replicate through that node. The import writes only safe local VPS Manager metadata such as hostname, SSH host, SSH user, SSH port and Remote PBGui Dir; passwords and private keys are not imported. CMC secrets are never VPS Manager fields: Cluster Sync materializes sealed pool generations separately. If local `/etc/hosts` is missing or points the hostname at a different IP, the import preview shows the required host entry changes and the apply step asks for the local sudo password before writing them. The modal asks for each imported host's VPS user password; rows left without a password are skipped, while entered passwords are used once to refresh remote settings, install the monitoring SSH key and keep the password only in the current browser/API session for later SSH-backed actions. Reloading the preview preserves these unsaved password drafts, and a failed import start returns to the preview so the request can be corrected and retried.

The page keeps a live WebSocket connection for overview rows, progress logs, and branch state. The persistent VPSMonitor service checks PBGui, PB7, and PB8 upstream branch heads in the background every 60 seconds, retains the last known result across API restarts, and marks it stale when a transient Git check fails. Master and VPS update colors therefore update automatically even while the page is closed. PB7's verified pinned commit remains current by policy even when upstream `master` advances. Full branch histories and custom remote/fork commits are loaded only when branch management requests them. Browser authentication is cookie-only; PBGui never renders the session token into this page or sends a browser Bearer header.

The PBGui background check always reads the official repository, independently of the controlling master's selected `origin`. A host that reports a different PBGui source shows **custom source** instead of a misleading official update indicator. The monitor agent sends only this source classification, never the remote URL or credentials. Hosts with older agent metadata continue using the previous comparison until their PBGui agent is updated.

The local Master row always displays the PBGui version imported by the currently running API process. A stale monitor-agent cache may still supply last-known package or PB7/PB8 details, but it can no longer replace the live local PBGui version with an obsolete value. Update button colors remain commit-based and require a verified cached upstream head; stale cache text alone never claims that an update is available.

After a manual PBGui code update, a still-running older VPSMonitor may not expose the release cache yet. Version cards remain orange instead of claiming an update, and runtime update buttons stay neutral until a verified upstream comparison exists. The shared top-navigation **Restart** prompt detects this capability mismatch and reloads VPSMonitor before restarting the API.

Live updates do not close the **VPS** selector anymore while you are choosing another host from the sidebar.

Live refreshes now update only the changed status regions, so typing in Add/Edit forms keeps the cursor in place and opened password reveal fields stay open while new monitor or progress data arrives.

---

If loading VPS details fails, PBGui reports **Failed to load VPS details. Please try again.** and logs a controlled message in the browser console. Repeated failures for the current host show one notification until a valid detail request succeeds or the host context changes. An open input dialog, its values, buttons, pending callback and focus stay intact; the message appears above it. Last loaded data, selections and unsaved edits remain available, and the existing automatic updates continue. Cancelled or outdated requests stay silent. If the current host returns HTTP 404, PBGui explains that it is no longer available and returns to **Overview**; browser reload then restores Overview.

Status updates automatically when entering or returning to a host and after reconnection. There are no manual Refresh or Reload controls. Branch-history **+50** and **All** remain available. Browser reload restores the VPS overview, settings and branch destinations encoded in the URL, including Overview after a missing-host response.

## Master management

If loading Master details fails, PBGui reports **Failed to load master details. Please try again.** and logs the error in the browser console. Repeated failures in the same context show one notification until a current detail request succeeds or you leave and return to Master. An open dialog, including its password input and pending action, stays intact; the message appears above it without taking focus. Failed requests preserve the current selection, edits and last loaded data; existing automatic updates continue.

Open **Master** in the left control rail to manage the local server.

Sidebar actions:

| Button | Action |
|--------|--------|
| **Overview** | Return to the main VPS Manager overview |
| **Back to Master Overview** | Return from branch/log subviews to the normal Master detail view |
| **Task Logs** | Open the dedicated shared log-viewer screen for stored Master playbook logs |
| **Host Logs** | Open the dedicated shared log-viewer screen for local service logs and file targets |
| **PBGui Versions** | Open the PBGui version selection |
| **PB7 Branch** | Open the PB7 branch management view |
| **PB8 Versions** | Choose an official or configured fork branch and install PB8 |
| **Update PBGui and PB7 / Update PBGui and PB8** | Update PBGui together with the selected runtime; combined PB7+PB8 hosts offer both actions |
| **Update PBGui** | Update only PBGui |
| **Install PB7 / Update PB7** | Install a missing PB7 runtime or update the existing PB7 checkout and virtualenv |
| **Install PB8 / Update PB8** | Install PB8 from the final v8.2.1 release pin, or update the existing separate PB8 checkout and virtualenv |
| **Update Linux** | Run Linux package updates (optional reboot checkbox) |
| **Reboot Master** | Restart the local server |
| **Install or Update rustup** | Install or refresh the Rust toolchain |

During a master PBGui update, only the current task log opens. The page reconnects automatically after an API restart. Reloading this view reopens the log without starting another update. Use **Task Logs** for previous runs.

In the **Monitor** bot table, **HL Limit** appears immediately before **CPU** for each mapped Hyperliquid bot, whether PB7, PB8 or PB9. The usage percentage appears above the actual Used/Cap counters. Bots sharing a wallet show the same address limit; bots without a known Hyperliquid account show a dash. The VPS running the bot queries `userRateLimit` once per unique local wallet every five minutes; Masters read the VPS agent cache. **nRequestsUsed**, **nRequestsCap**, remaining requests, and sample time describe the cumulative address action quota; they are not the IP REST weight limit. A failed read keeps the last successful sample marked **Stale**. The browser receives cached values and does not create additional Hyperliquid requests. Click a bot’s HL Limit value to open its 24-hour **Used** and **Cap** history in the same chart window as CPU and memory. Successful five-minute samples are stored on the Master and remain available after an API restart; gaps indicate missed samples. History begins with the first sample after this feature is installed. When a main account has used its full request quota, the history window lets you enter an exact whole number of request credits (1–100,000) and shows the cost at 0.0005 USDC per credit. **Buy credits** asks for explicit confirmation, then signs one `reserveRequestWeight` action using the saved Hyperliquid credentials. The charge comes from that main account’s Perps USDC balance; vault accounts are not supported. PBGui does not retry a purchase after an uncertain exchange response. A successful action triggers an immediate limit check and updates the chart automatically when available.

If an automatic update of an open HL Limit history fails or takes more than 15 seconds (including reading its JSON response), the chart subtitle shows **Failed to update rate limit history. Displaying cached data.** and the browser console records the error. The existing chart, selection and credit input remain intact. The next successful automatic history update restores the normal subtitle. Cancelled or obsolete requests do not show an error after closing or switching history, or losing authentication.

The **Master** content area also contains:
- a live status grid for CoinData / last command state
- **PBGui Versions** to search, select, and install branches from configured controller remotes
- **PB7 Branch Management** with optional custom remote / fork URL support
- **PB8 Versions** to choose a branch from the official repository or a fork configured on the controlling master, then install it
- a **Monitor** section with server metrics plus runtime-labelled PB7 and PB8 activity from live processes and Cluster Sync desired state
- a **Progress** section with separate status buckets; when a sidebar action starts a master ansible task, the main pane switches to the shared **Command Log Viewer** for the full output, and **Home** returns to the normal master overview

The bot tables in **Monitor** and **Remote Monitor** show a **PB7** or **PB8** badge beside every bot name, including after live updates. This identifies the runtime even when PB7 and PB8 bots share a name.

PB7 branch management displays the selected source and target and enables **Switch Local Branch** when they differ. The remote branch may remain **Use local branch target**; PBGui then fetches the same branch name from the selected remote. **PB8 Versions** loads branches automatically in a searchable table, sorted by the branch head's commit time (newest first). Select a repository when more than one is configured, search and select a row, then click **Install PB8**. This also works when PB8 is not installed yet.

For an older PB8 revision of `master` or another branch, choose the branch, then pick a commit from **Commit** or paste its full 40-character SHA. **Load older commits** extends the list in groups of 50. The selection survives browser reloads. The target verifies branch ancestry before checkout; the controlling master builds the wheel for the exact selected commit.

In cluster mode, **Update PBGui** and PBGui branch switches sync the local PBCluster systemd user unit and restart PBCluster. PBCluster is also visible in local service monitoring and service-control views. A manual `git pull` does not restart PBCluster; use `systemctl --user restart pbgui-pbcluster.service` afterward.

PB8 uses `<install_dir>/pb8` and `<install_dir>/venv_pb8`, validates the PB8 CLI, Rust extension, V8 config schema, and source fingerprint, and then saves `pb8dir` and `pb8venv` in `pbgui.ini`. Local and remote masters receive the full PB8 profile for backtest and optimize. Managed VPS runners receive only the minimal live profile, use pip without a download cache, and enable the shared PBRun controller for PB8 live supervision. An existing managed PB8 live bot is restarted exactly once after all update validation succeeds, so it loads the new PB8 version; a failed update does not trigger that restart. A first remote PB8 installation requires at least 3 GiB free on the installation filesystem. A validated existing PB8 runtime remains updateable below that first-install reserve. The playbook reports free space plus PB8 checkout/venv sizes before and after either operation. RAM size is not an installation gate.

A first remote PB7 installation requires at least 512 MiB free before the Git checkout. The playbook separately checks unpacked wheel and dependency capacity before stopping bots. PB7 wheels are built on the controlling master and copied to the target; the VPS does not run rustup or compile Rust. Existing installations remain updateable below the initial reserve if the binary capacity check passes. The PB7/PB8 version column shows **Wheel update** until its checkout and installed Rust binary match a validated wheel receipt. After both installed runtimes use verified wheels, the VPS update removes their Rust build targets, unused account Rust/Cargo toolchain and caches, and the obsolete Ubuntu `rustup` package. An unrelated Rust toolchain or Cargo binary keeps shared tools in place; masters keep their build tools.

Overview bulk updates follow what is installed on each selected host. **Update Passivbot (PB7/PB8/PB9)** and **Update PBGui + Passivbot (PB7/PB8/PB9)** update the installed generations in PB7, PB8, PB9 order using their existing guarded playbooks. PB9 participates only when fresh telemetry confirms its installation; the bulk action does not add PB9 to other hosts or add PB7/PB8 to a PB9-only host. Mixed selections retain one parallel or sequential rollout, including remote masters. Combined updates run PBGui first and retain its deferred API restart until the complete runner exits. Rollout action, mode, debug, and reboot selections are saved immediately and restored after a page reload.

Deployment progress includes imported runtime playbooks and their wheel tasks. It follows task positions, not elapsed time: a long download or build can keep the same percentage until the next task. Early handler runs do not advance to the end of the plan; completion is confirmed by the terminal run outcome.
Combined local-master PBGui/runtime updates defer the API restart until every imported runtime update and validation step has finished. The command log remains open during this work and receives its terminal status before the API restarts.
Successful Master PBGui updates also restart an active PBRun controller so it adopts the new code serial automatically; intentionally stopped PBRun services remain stopped.
When PB8 is not installed, **Install PB8** is shown as a filled blue action so it remains distinct from routine update buttons.

---

## VPS management

Click a VPS card in the left rail to open its detail view.

Sidebar actions:

| Button | Action |
|--------|--------|
| **Overview** | Return to the main VPS Manager overview |
| **Hostname selector** | Switch directly between saved VPS hosts without leaving the VPS context |
| **Back** | Return from branch/log/setup subviews to the normal VPS detail view |
| **Task Logs** | Open the dedicated shared log-viewer screen for all stored VPS playbook logs and their history |
| **Host Logs** | Open the dedicated shared log-viewer screen for VPS service logs and file targets |
| **Change VPS** | Open the VPS configuration view for saved host settings |
| **PBGui Versions** | Open the PBGui version selection |
| **PB7 Branch** | Open the PB7 branch management view |
| **PB8 Versions** | Choose an official or configured fork branch and install PB8 |
| **Initialize** | Run initial VPS setup wizard |
| **Delete VPS** | Remove this VPS from PBGui |
| **Update PBGui** | Update PBGui on this VPS |
| **Install PB7 / Update PB7** | Install PB7 on a PB8-only host or update an existing PB7 runtime |
| **Update PBGui and PB7 / Update PBGui and PB8** | Update PBGui together with the selected runtime; combined PB7+PB8 hosts offer both actions |
| **Install PB8 / Update PB8** | Installation is available when fresh telemetry reports a supported role and at least 3 GiB free disk; an already validated PB8 runtime can be updated without the first-install reserve |
| **Check Linux Updates** | Run a current read-only package simulation through VPSMonitor and immediately replace this host's cached count and details |
| **Update Linux** | Run `apt upgrade` (optional reboot checkbox) |
| **Reboot VPS** | Restart the VPS |
| **Cleanup VPS** | Remove old packages and logs |

PB8 full-profile binary updates select optional `gpu-cuda` dependencies on a supported Linux/WSL2 target with a working NVIDIA driver and a compatible PB8 revision. CPU hosts keep the CPU full profile, and VPS live-only profiles do not install GPU packages. Install the NVIDIA driver before updating PB8. The separate installer GPU selector also supports `gpu-mps` on Apple Silicon; Apple Silicon is not supported by the central Linux wheel update path. See **PBv8 Optimize** for runtime checks and GPU settings.

The **VPS** content area also contains:
- a setup/config grid for password, swap, and firewall fields; **Apply VPS Changes** saves changes locally and applies changed swap and firewall settings on the VPS
- **Apply VPS Changes** remains available for valid settings even when the target is already saved, so an interrupted swap resize can be retried. PBGui asks for the VPS user password if needed and compares the target with active remote swap before starting a resize. **Read VPS settings** loads the actual remote swap size; read failures leave the saved size intact.
- After a browser reload, Change VPS waits for the saved configuration before showing editable fields, including the saved swap size.
- After applying swap or firewall changes, the task viewer opens the log for that specific run, including output already written before the viewer opened.
- **PBGui Versions**, **PB7 Branch Management**, and **PB8 Versions** with the same version installation workflow as the Master page
- a **Remote Monitor** section with server metrics plus runtime-labelled PB7 and PB8 activity from detailed process metrics and Cluster Sync fallbacks
- a **Progress** section with separate status buckets for init, setup and update runs; use the sidebar action buttons to open the shared **Command Log Viewer** whenever you need the full ansible output

In cluster mode, **Update PBGui** and PBGui branch switches on a VPS sync PBCluster service files and restart PBCluster, PBRun and PBCoinData where those services are configured. VPS systemd migration checks include PBCluster, and the remote service/host log views expose `PBCluster.log`. Pure VPS runners still do not need `pbgui-api.service` or `PBApiServer.py`.

Combined PBGui/runtime updates defer their API restart through a transient systemd unit until the complete Ansible runner exits. The restart unit disables systemd's own environment expansion so Bash PID/start-time checks remain intact and cannot terminate a later PB7/PB8 install imported by the same playbook.

PB7 branch management retains its remote and commit controls. **PB8 Versions** instead lists branches from the official Passivbot repository and any credential-free fork remotes configured on the controlling master. The table sorts all branches by the head commit's timestamp, newest first; it does not show CI or pull request status. If timestamps cannot be retrieved, dates show **Unknown** and names remain available. The installed branch is the initial selection when available. Choose the repository when that selector appears, search above the table, select a row, choose a commit, and click **Install PB8**. Search ignores letter case and covers the entire branch list across all pages; an exact name match appears first. Repository, branch, commit, search, and page survive browser reload. The controlling master resolves the branch head or pins the selected commit, builds or reuses its wheel, and transfers the verified bundle to the target; the target does not build Rust. Live status updates preserve the selection. Running normal **Update PB8** without a version selection still restores reviewed v8.2.1 release.

PB8 version install requests are checked against those same repositories on the controlling master, including direct API requests. **PBGui Versions** saves the selected repository as the target checkout's `origin` after a successful install, so subsequent normal **Update PBGui** actions follow that repository and current branch. The official PBGui repository remains selectable even if the controlling master's `origin` points to a fork. For a fork installed before this behavior was added, select and install that version once more to save its source for later updates.

The sidebar keeps the detailed log workflows separate from the normal host overview:
- utility actions such as **Task Logs**, **Host Logs**, **Change VPS**, **Initialize**, or **Delete VPS** stay above a divider, while the executable ansible playbook buttons are grouped below it
- **Task Logs** opens a dedicated filtered viewer for all stored playbook logs of the selected VPS, including rotated history files
- actions such as **Initialize**, **Setup VPS**, **Update PBGui**, **Update PBGui and PB7**, **Update Linux**, or **Cleanup VPS** switch the main pane to the shared **Command Log Viewer** automatically
- **Host Logs** opens a dedicated **Host Log Viewer** screen for service logs, running bot logs, and file-style targets such as `PBCluster.log`
- **Back** returns from branch, setup, or log screens to the normal VPS detail view without losing the selected host context
- every callable VPS Manager task now keeps its own current log plus rotated history entries in the shared viewer; the retention defaults to 10 history files and can be changed via `[vps_manager] task_log_history` in `pbgui.ini`
- when ansible output already contains terminal ANSI colors, the shared viewer now preserves those colors in the browser instead of relying only on text-pattern guesses
- ansible task logs with glued result markers or escaped payload control sequences like `\n` / `\r` are now expanded into readable separate display lines inside the shared viewer
- structured ansible result payloads with JSON bodies are now pretty-printed into multiline blocks, which makes nested metadata like `stat` results readable directly in the shared viewer
- local **Update PB8** retries automatically recover an orphaned writer lock left by a crashed update when the lock is empty, at least five minutes old, and no Ansible/PB8 build process is still running; the recovery is recorded in the task log, while recent, populated, or actively owned locks remain blocked

The status cards above the setup grid are live operator hints:
- Linux package status is independent of the VPS session password. Normal display refreshes read the monitor-agent cache. **Update Linux** checks fresh package indexes before rebooting. If APT still selects changes, PBGui makes one additional installation pass and checks again. For pending Ubuntu security updates the extra pass checks security.ubuntu.com over HTTPS with fresh isolated indexes. If the security index has a size or checksum mismatch or the simulation finds no changes, it tries archive.ubuntu.com before verifying the result. Deferred packages remain visible and do not trigger a retry. If verification fails or selected changes remain, the update reports an error. Managed VPS hosts are checked again after a reboot. A successful fresh check supersedes older package collector errors.
- **Update Linux** always refreshes the system package lists before installing updates, including repeated attempts within the same hour. This avoids reusing an older system index while monitoring already reports newer packages.
- Automatic package probes run hourly on each VPS independently, and VPSMonitor normally consumes those caches on its own hourly schedule. Hosts can therefore briefly show counts generated at different times. Before simulating the upgrade, the collector refreshes an unprivileged apt index stored privately below PBGui's monitor-agent data directory; it does not modify the host's system apt cache or installed packages. **Check Linux Updates** bypasses both hourly waits and immediately consumes the newly generated cache.
- Click a non-zero **Updates** value in Overview or the host header to inspect the cached apt package list, including newly installed dependencies and planned removals. The pending total includes both packages selected by the simulated transaction and packages reported by apt as `not upgraded`, such as phased or held updates. Deferred packages are shown separately and remain unclassified because apt does not emit transaction details for them. Security updates are marked for prompt installation, removals require a dependency/service review, kernel updates recommend a maintenance window and possible reboot, and routine updates can be scheduled with normal maintenance. Older agent caches remain readable but can show only the count until PBGui refreshes the agent payload.
- **Credential Capability** and **Credential Protocol** report secret-free CMC pool readiness, active-key count, and catalog/materialized generations when available.
- **Monitor Agent Cache** always shows **Source: agent cache** and an explicit **OK**, **Stale**, **Missing**, or **Error** state. A non-OK cache does not mean SSH is offline; SSH connection and telemetry/cache health are displayed separately.
- The panel lists `live_metrics.ndjson`, `instance_snapshot.json`, `host_meta.json`, `service_status.json`, `package_status.json`, and `collector_status.json` with each file's effective age. Live data becomes stale after 15 seconds and collector status after 30 seconds. The **Cache files** section checks each saved file for presence, validity, and age. The separate **Collector loops** section shows each collector’s last successful run and error; a healthy loop does not by itself prove that its cache file is valid.
- Pending Linux updates and reboot-needed hints come only from the validated `package_status.json` agent payload. A positive reboot hint collected before the host's current boot is discarded because that reboot has already happened. Other stale payloads retain and clearly label their last-known values. Missing, invalid, or error payloads remain **N/A** and are never shown as zero updates or as a current system.
- PB8 **PNL Tdy** uses the exchange fill timestamp embedded in each individual PB8 fill log entry. Undated startup batch summaries represent historical synchronization and are never assigned to the current day.
- Click a bot's CPU, memory, or swap value to open its runtime-specific 24-hour history. PB7 and PB8 instances with the same name remain separate, and a valid zero-swap sample is retained.
- Click **ERR TDY** to inspect today's UTC error entries across all monitor-discovered native bot logs, including sessions before a restart. Larger file lists are fetched in batches; the dialog retains at most 10,000 matching lines. Deleted logs cannot be reconstructed from the cached counter.
- Today's and Yesterday's error and traceback counts open matching log entries for the selected UTC calendar day, including available rotated logs.
- PB8 **ERR 4W** and **TB 4W** come from the local monitor agent's bounded UTC-hour scan of native and stderr logs. **PNL Hist** uses the latest authoritative PB8 fill-batch total and stays separate from legacy PB7 history with the same bot name. PB8 does not expose reliable per-day net PNL, so PBGui shows the authoritative total without fabricating a daily curve.
- The detail page also includes a one-row summary table plus a remote server resource snapshot similar to the previous server view.

For a non-OK agent, use **Update PBGui** in the inline remediation. That action installs or refreshes the agent service, restarts it, and the UI then allows the next 30-second collector cycle to repopulate status. To inspect or recover it manually on the affected host, run exactly:

```bash
systemctl --user status pbgui-monitor-agent.service
systemctl --user restart pbgui-monitor-agent.service
journalctl --user -u pbgui-monitor-agent.service
```

`Cleanup VPS` also installs or refreshes two small daily cleanup cron jobs on the VPS: one user-level job for pip and rustup caches, plus one root-level job for `journalctl --vacuum-time=1d`. The periodic jobs run quietly and do not keep their own log history.

Sensitive login fields such as **VPS User Password** include an eye button so you can temporarily reveal the value entered for the current session. VPS Manager has no raw CoinMarketCap key field or reveal action.

The VPS user password prompt closes with **Escape**, **Cancel**, or **×**, without confirming or starting the requested action. Clicking the backdrop or inside the dialog does not close it. While an Overview deployment is validating a password, closing is blocked until validation finishes; after a validation error you can cancel again. If Guide or another dialog is above the prompt, Escape belongs to that window first.

The reveal state is preserved during live updates, so opening an eye button does not immediately flip back to hidden when fresh WebSocket data arrives.

---

## Adding a new VPS

1. Click **Add VPS** in the left sidebar, or use **Import by Hostname** from the **Import Host** section to prefill the Add form from a hostname already mapped in local `/etc/hosts`.
2. Follow the step cards at the top of the page:
   - prepare an Ubuntu VPS
   - add the hostname to your local `/etc/hosts`
   - save the VPS record first
   - run **Initialize & Setup VPS** from the Add view, or open the host later and finish the initial setup from the **Change VPS** page
3. Fill the **Step 4: Initialize & Setup your VPS** form and the **Save VPS Entry** defaults. For SSH key authentication, **Browse** copies the selected file path as it appears. Paths with spaces need no extra quotation marks.
4. Select **PB7** for the current runner stack, **PB8 Live only (no PB7)** for a clean minimal PB8 runner, or **PB7 + PB8** to install both runtimes. The combined profile installs PB7 with PBRun first and then the PB8 live profile. PB8-only setup skips the PB7 checkout and virtualenv but enables the shared PBRun controller, and every profile containing PB8 requires at least 3 GiB free for the initial PB8 installation.
5. Click **Save VPS** to create or update the stored record.
6. Click **Initialize & Setup VPS** to start the bootstrap run directly from the Add view. The UI remains on the current host's task log while initialization and setup run. For PB8-only and combined hosts, PB8 clone, virtualenv installation, and validation run as a second play in the same setup job and appear in the same setup log.
7. After setup succeeds, PBGui registers the host locally as a Cluster node candidate. Click **Add to Cluster** on the VPS detail page to complete onboarding. PBGui opens a progress window for registration, SSH repair, identity checks, pull/push synchronization, materialization and PBRun start. The window cannot be closed while onboarding is active; the API-owned job continues across a page reload or navigation and is restored when the VPS detail page is reopened.
   While a start request or onboarding is pending, repeated confirmations or **Retry** clicks cannot start another operation, including for another host on this page. Progress updates automatically. After a start or onboarding error, **Retry** becomes available for an explicit new attempt; start requests are not retried automatically.
   If you switch hosts before the active-job lookup finishes, its delayed response cannot replace the newer operation. Returning to that host checks again so an active job can be restored without another start request.
8. The same **Add to Cluster** action can be used for a VPS that was set up before automatic candidate registration existed. Manual **Edit**, **Repair SSH**, **Probe Active Nodes** and **Join & Sync** steps are not required for normal VPS onboarding.
9. After initialization succeeds, use **Change VPS** and **Apply VPS Changes** for normal saved setting changes.

**Reset** clears the Add form locally and remains available while a start response is pending; it does not start or cancel a VPS task. A delayed initialization response opens the task log for the hostname returned by the backend, even if you reset or edit the form meanwhile. Setup progress and the PB8 completion message use that host's details, independently of the current Add form. If the response has no hostname, PBGui reports that UI task tracking is unavailable without claiming the backend task failed or switching hosts; check **Task Logs** for the intended VPS.

**SSH access during initialization.** PBGui installs the controller key and tests a separate key-only connection and sudo before changing SSH settings. It keeps password login enabled and removes provider Include lines as before. It validates the staged configuration, reloads SSH and checks a fresh key login before changing the root password or removing the optional initial account. If a check fails, initialization stops. Keep provider console access available for recovery.

**SSH exposure.** Add VPS and Change VPS warn when UFW is off or the SSH source list allows any IPv4 address. This reflects the form settings. PBGui cannot verify an external firewall from this form. For VPN-only access, block public SSH and allow the VPN subnet. Installing OpenVPN alone leaves public access unchanged.

If a VPS was reinstalled, its SSH host key changes. The Add-page preflight blocks initialization and shows **Review changed key**. Verify the displayed SHA-256 fingerprint through a trusted channel, then explicitly confirm replacement. PBGui atomically replaces only the conflicting user `known_hosts` entries for that hostname and IP and repeats the connectivity check.

**Import Existing VPS** applies the same protection. A changed key is shown with **Replace stored key and probe again** instead of leaving the import permanently blocked. After you verify and accept the exact displayed fingerprint, PBGui fetches it again, atomically replaces only that hostname and IP, and repeats the import probe. A fingerprint that changed while the dialog was open is rejected. Saving the import reconnects VPS Monitor and requests an immediate PBCluster retry on the same master, so the confirmed key does not require a second review in VPS Manager or Cluster Sync.

---

## Typical workflows

### Update all servers
1. Click **Master (local)** → **Update PBGui and PB7** → wait for the log to show *successful*
2. For each VPS: click the hostname → **Update PBGui and PB7**

The PBGui update workflow restarts PBCluster for cluster-mode hosts and installs/restarts `pbgui-monitor-agent.service` on VPS hosts. Agent-backed package and collector status may remain stale for up to the next 30-second collector cycle. If you update any host manually with `git pull`, restart PBCluster and the monitor agent on that host afterward with `systemctl --user restart pbgui-pbcluster.service pbgui-monitor-agent.service`.

### Switch to a feature branch
1. Open Master or VPS detail and choose **PBGui Versions**.
2. Select a repository and branch, then choose **Latest** or an older entry under **Commit**. You can also paste a full 40-character commit SHA.
3. Click **Install PBGui**. Use **Load older commits** to extend the history in groups of 50.

**PBGui Versions** lists branches from credential-free Git remotes configured on the controlling master. The table sorts by branch-head commit time, newest first, with 25 entries per page and exact search matches first. The installed branch is selected initially when available. Repository, branch, commit, search, and page survive live updates and browser reloads. If dates cannot be read, branch names remain available with **Unknown** dates. The target fetches the selected branch and verifies that an older selected commit belongs to it before changing the checkout. The existing PBGui branch-switch playbook handles requirements and service restarts. Normal **Update PBGui** still follows the target's configured origin.

### Materialize API keys
- Use **System -> Cluster Sync** to preview and materialize `api-keys.json` on reachable nodes.
- CMC pool credentials are separate sealed generations. Manage them under **Services -> PBCoinData -> Pool** and let Cluster Sync materialize them; there are no per-VPS CMC keys.

The swap check before applying settings accepts SSH key authentication and does not require an extra VPS password. PBGui and PB8 updates likewise use the configured SSH authentication; the swap check must not introduce a password requirement.

Completed update runs are reconciled automatically from their current run log. Overview and History use the terminal recap; late callbacks from an older run cannot complete a newer run.


### Binary PB8 updates on masters and VPS hosts

**Update PB8** and combined PBGui/PB8 updates prepare compatible binary packages
on the controlling PBGui master before changing the target PB8 checkout. Docker
is not required. A new build needs Rust/Cargo 1.90.0, a C compiler, Python 3.12,
package-download access and several GiB of temporary space on the build master.
Completed builds are reused across hosts; four checked cache entries are retained.
For a normal PB8 update, the controlling master selects the final v8.2.1 commit
from `pb8_ref.txt`. For **PB8 Versions**, it resolves the selected repository's
branch head itself. The target must confirm that commit before
any bot is stopped. The master creates its own source archive. A selected fork
revision runs its build code as the controlling PBGui user. Repository choices
come from the controlling master, never from the VPS checkout. A custom fork
appears after its credential-free Git remote is configured on that master. PBGui
does not infer the target's actual `origin` URL. A missing source URL fails before
the bot stop instead of silently using the official upstream.

Fresh local and remote GUI master installations also install verified PB7 and PB8
wheels and record a receipt for each runtime. For a remote master, the controlling
master builds or reuses both wheels, transfers them with their manifests, and pins
the remote PB8 checkout to the wheel's exact source commit. The receiving master
imports the bundles into its cache for later VPS updates. The legacy PB7 Python
3.12 maintenance entry uses the normal wheel update. **Update Linux** does not
reinstall Rust tools removed from a wheel-only VPS.

Updating another master also transfers the wheel bundle into that master's cache.
For example, magicnucpro can update manibot02, and manibot02 can subsequently update
compatible VPS hosts using the received wheels without another build or local
compiler. Both masters must run PBGui with this wheel workflow. A different PB8
source revision or incompatible target needs a new build.

The initial binary path supports Linux x86_64, Python 3.12 and glibc 2.28 or newer
(including Ubuntu 22.04). Other platforms fail explicitly before runtime changes.
Full research masters use the same binary path with their full/optional GPU
dependencies. The finished wheels are checked for target glibc compatibility;
building on newer Ubuntu does not by itself guarantee compatibility with older VPS.

VPS hosts download binary dependencies in advance and check the unpacked disk
requirement. Downloads and source builds that fail on the master leave the active
VPS runtime unchanged. A successful install verifies the commit, Cargo.lock,
Rust fingerprint and installed binary hash before making PB8 available again.
There is no automatic source compilation fallback on a live VPS. Existing Rust
tools are removed only when every installed PB7/PB8 runtime has a verified wheel
receipt and no unrelated software uses the shared toolchain. Masters keep their
build tools for new source revisions.

### PB9 installation and updates

The preflight fetch uses `master` for PB9 and `v8` for PB8, while both guards
validate the explicit reviewed release commit for new and existing checkouts.
Update the controlling PBGui before retrying an older failed installer. An
existing cloned PB9 directory can remain; the retry validates it before changing source.

Use **Master (local) → Install PB9 / Update PB9** or select a host and its
**Install PB9 / Update PB9** action. The standalone Master Installer offers the
same explicit PB9 mode. For **Fresh/Reinstall Local Master** and **Remote Master
VPS**, select **Bot runtimes** before starting. PB9 alone and every combination
with PB7/PB8 are available; the default remains PB7 + PB8. The CLI asks for the
same runtime profile (for example `pb9` or `pb8_pb9`). Only selected generations
receive source checkouts, virtual environments, verified wheels and configuration
paths. The preview follows the selection, which survives browser reload.
Reinstall refuses to omit an already installed or configured generation; include
it or use master maintenance. An existing PB9 checkout or environment must use **Install/Update PB9**, which
performs the guarded configuration check.

For an existing local master, the web installer preselects **Update PBGui and
installed bots** and lists the detected local versions. This action includes
PB9 only after it is configured. Select **Update PB9** to update PB9 alone.
Reloading the tab preserves your selection.

PB9 reuses the PB8 binary build, update lock and validation workflow. Its source
is a sibling `pb9` directory and its environment is `venv_pb9`; neither may
share or overlap PBGui, PB7 or PB8. The local standalone installer preserves
configured absolute PB9 paths. Standard installation and updates select the
reviewed official commit in `pb9_ref.txt`, matching this release's Vast worker.
Explicit branch selection remains available for local testing. See **PB9 Versions**
above for the Vast compatibility check. A temporary local PR checkout is not
retained automatically.
The selected commit must declare a v9 config schema before checkout or stopping
PB9 live instances. PB7/PB8 instances are not selected by that stop operation.

PB9 provides one wheel containing Python code and Rust. The build preserves its
tracked Cargo.lock, verifies the installed extension against the source-bound
manifest and writes a PB9 wheel receipt. A failed runtime-changing update leaves
PB9 unavailable for Run, Backtest and Optimize until a successful update clears
its marker. Existing independent backtests/optimizations are not stopped.
Remote install availability uses fresh role and disk telemetry, with separate
PB9 readiness. Remote actions require an explicit host action; merely opening
this view performs no installation. Target hosts need the updated PBGui helper
files before they can use this workflow. Default-path local uninstall includes
`pb9` and `venv_pb9` under the selected parent, as stated in its confirmation.

The shared local-master and remote-host header includes a **PB9** card with version, branch and readiness. Presence of PB9 files does not establish compatibility: older pre-PR #2318 risk layouts show **Update PB9**; missing layout evidence shows compatibility as unknown. These states also highlight the Update PB9 action. Status updates preserve the current view.

Clicking a PB9 bot name opens its native PB9 log. The selected runtime remains distinct from PB7/PB8 even when names match.

VPS Host Logs retain the host and a log opened from a bot row across browser reloads, including its PB7/PB8/PB9 generation.
