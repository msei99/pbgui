# Cluster Sync

Cluster Sync keeps multiple PBGui masters and VPS runners on the same desired PB7, PB8, and API-key state without using an external storage service.

Use it when you run more than one master, run bots across multiple VPS, or want VPS nodes to keep enough local state to reboot safely when no master is online.

If you are upgrading an existing PBRemote/API Sync/V7 SSH Sync setup, read [Cluster Mode Migration](40_cluster_migration.md) before joining production VPS nodes.

The Cluster Sync page supports IPv6 listeners and reverse-proxy subpaths. Configure the application's ASGI `root_path` to match the public mount path (for example `/pbgui`); API requests, page assets and navigation then retain that prefix.

---

## What a cluster is

A cluster is a group of PBGui installations that share one replicated cluster state.

| Term | Meaning |
|---|---|
| **Cluster** | The whole PBGui sync group. It has one stable `cluster_id`. |
| **Node** | One PBGui installation. A node can be a master or a VPS runner. |
| **Master** | PBGui server used to manage configs, API keys, VPS nodes and sync state. |
| **VPS runner** | Server that can run PB7/PB8 bots and store a local copy of cluster state. |
| **Desired state** | The cluster decision about which bot should exist, where it should run, and whether it should run. |
| **Operation log** | Append-only history of cluster changes. PBGui rebuilds desired state from it. |

Each node has a stable `node_id`. This ID does not change when the hostname, IP address, SSH port, VPS Manager name or `pbname` changes.

If an older local membership record has neither host label, PBGui repairs its labels through a signed metadata update for that exact local `node_id`. Roles and credential permissions stay unchanged; unknown remote nodes cannot use this fallback. A verified stopped local PB9 instance can then be saved or deleted normally.

Local PB9 stop checks use that stable ID even after a hostname change. The PB8/PB9 publication paths supply the current PBGui name when filling missing local labels. Inactive membership is never reactivated by this repair.

Explicitly recreating a deleted PB8/PB9 name starts a new config generation. Conflicts from before deletion do not carry into it; genuinely competing changes within the new generation still require resolution.

After the update, local cached snapshots from the older reducer are rebuilt automatically once. A conflict already frozen inside a signed checkpoint is preserved: inspect its source versions and resolve it through an explicit new config save. Updating PBGui does not rewrite signed history. Update all active replicas so they use the same conflict rules.

---

## What Cluster Sync covers

Cluster Sync covers:

- V7 bot configs, including coin override JSON files.
- V7 desired state: start, stop, move, delete and tombstone.
- PB8 config bundles and a separate PB8 desired-state lifecycle.
- Explicit V7 forced-mode config changes such as Panic, Graceful Stop and Take Profit Only.
- API-key distribution for `api-keys.json`.
- CMC pool credentials for all active state replicas and TradFi vault profiles for masters.
- Local state replicas on masters and VPS nodes.
- Restricted cluster-sync SSH keys for node-to-node replication.

Cluster Sync does not cover:

- DB Tools row sync or database file copy.
- Dashboard and template sync.
- Automatic panic decisions, automatic forced selling or duplicate-bot liquidation behavior.
- Automatic failover moves by itself.

---

## How changes move through the cluster

PBGui does not treat missing files as a delete. Every important change is written as an explicit operation.

Examples:

- Saving or activating a V7 config writes an upsert operation.
- Setting Panic, Graceful Stop or Take Profit Only through Dashboard or Run Config writes and syncs a config operation.
- Moving a bot writes a move operation.
- Stopping a bot writes a stop operation.
- Deleting a bot writes a delete or tombstone operation.
- Updating `api-keys.json` writes an API-key operation.
- Adding, rotating, disabling, or deleting a CMC/TradFi vault entry writes signed credential protocol v2 operations and sealed blobs.

Each node compares its known operation counters with another node. Missing operations and required blobs are transferred, then the receiving node rebuilds its local desired state.

Each V7 save stores an immutable content-addressed snapshot before publishing its operation. You can therefore save repeatedly or move one instance from host A to host B and immediately to host C; every operation remains transferable, while receivers materialize the newest desired host and config.

This makes sync repeatable and safe to retry.

Local snapshot rebuilds and reads share a process-wide and cross-process history lock. A snapshot commit verifies the complete published state against its operation/checkpoint history, including sequence gaps. Older snapshots without a commit and interrupted or stale publications are rebuilt automatically on the next snapshot read. The operation log remains authoritative; this recovery does not restart bots or rotate credentials.

Credential protocol upgrades are zero-order. Every updated process first keeps
its own legacy CMC/TradFi credentials available through a local owner-only
shadow record, without changing the legacy source or publishing it. Mixed v1/v2
clusters stay in the passive **waiting for upgrade** state. No freeze, inventory,
or deletion starts until every active state replica advertises v2; disabled and
removed nodes are ignored. The final v2 sync automatically starts cutover, with
no designated last node or service restart.

---

## PB7/PB8 bots and desired state

For each PB7 or PB8 instance, its runtime-specific desired-state map stores:

- the current config version
- whether the bot should be running or stopped
- the assigned node that is allowed to run it
- a manifest hash of all syncable config JSON files
- conflict status
- tombstone status for deleted bots

PBRun checks desired state before starting a bot.

PBRun starts a bot only when:

- the bot exists in desired state
- it is not tombstoned
- it is not conflicted
- desired state says `running`
- the assigned node matches the local node
- the local config version and manifest hash match desired state

If a check fails, PBRun does not start the bot and PBGui shows the blocked reason.

Panic, Graceful Stop and Take Profit Only are explicit PB7 config changes. Cluster Sync distributes them like any other V7 config update. They are not direct exchange orders and they are not automatic panic decisions made by Cluster Sync.

---

## Bot moves and deletes

Moves are explicit. If a bot is moved from one VPS to another, the old VPS must not start it after learning the move operation.

Deletes are explicit. PBGui never deletes a local V7 instance just because it is missing from a remote file or remote status list.

Tombstones prevent old configs from being brought back by stale nodes.

---

## Offline nodes and reboots

A VPS can reboot even when no master is online.

Boot behavior:

1. The VPS starts PBGui/PBRun.
2. Cluster Sync tries to contact known peer nodes for a short time.
3. If peers are reachable, the VPS pulls missing operations and rebuilds desired state.
4. If no peers are reachable, the VPS uses its local desired state.
5. PBRun starts only bots assigned to this VPS.

Stale local state is warning-only. PBRun does not block startup only because the local cluster state is old.

This is intentional: a host may be offline for a few hours at night, and without automatic failover PBGui should not stop normal reboot recovery just because state is stale.

### Checkpoints and bounded history

PBCluster can replace old operation history with a verified checkpoint plus a
recent operation tail. Cleanup is disabled by default. Open **Cluster Sync ->
Retention** to view the cluster-wide policy and live automatic cleanup status.

The values in **Retention** and **History Days** are drafts until you click
**Save Retention Policy**. The allowed history window is 1 to 3650 days; the
default is seven days. The confirmation keeps the policy generation that was
shown with those draft values. If another operator changes the policy while
the dialog is open, the save is rejected and the current policy must be
reviewed again.

The available settings are:

- **Disabled**: builds and verifies checkpoints but never deletes history or blobs.
- **Enabled (automatic)**: continuously retains the configured operation-history window and removes unreachable blobs whenever all safety checks pass. Existing signed `oplog` and `oplog_and_blobs` policies are both treated as this automatic mode.

**Automatic cluster cleanup** is the primary operational display. It refreshes
from PBCluster's persisted status every five seconds without opening SSH
connections or advancing cleanup. It shows the current phase, committed
checkpoint and replica acknowledgements, retained and deleted operation/blob
counts, blockers, and the latest evaluation time. Maintenance is evaluated
after policy changes and at least hourly. **Run Node Diagnostics** under
**Advanced node diagnostics** is optional and only calculates the detailed
per-node projection.

The report columns mean:

- **Projection**: `dry_run` means the optional node diagnostic only calculated candidates and did not delete anything.
- **Checkpoint**: deterministic shadow-checkpoint ID calculated from that node's current validated state and effective policy.
- **Eligible Ops**: operation files old enough for the effective history window and at or below the checkpoint baseline.
- **Eligible Size**: combined on-disk size of those eligible operation files; it does not include configs, credentials, checkpoints, or blobs.
- **Retained Ops**: operation files that remain in the recent tail.
- **Required Blob Set**: count and digest of the exact config, secret, and sealed hashes required by the projected checkpoint and retained state. Equal digests prove required-blob convergence even when local garbage differs.
- **Local Garbage Blobs** and **Local Garbage Size**: projected locally stored unreachable blobs and their combined size before cleanup, or the values from the latest matching automatic GC evaluation after cleanup starts.
- **Blob GC Projection**: `projected` for the read-only simulation, or whether automatic blob GC is blocked by a state-based safety gate, ready, or complete. The projection also reports already deleted blob counts and bytes after completion.
- **Migration Seal / Error**: local seal result or a node error. `not reported` means the remote preview does not expose its seal result; the commit protocol still verifies every replica's seal independently.

Values are per node. Equal rows normally describe the same replicated operation
set on each node and must not be added together as different cluster
operations. Eligibility requires the signed operation timestamp to be older
than the cutoff and the operation sequence to be at or below the committed
checkpoint baseline. Local file age is deliberately not a second waiting gate:
late replicas contain the same signed operation age, and the verified
checkpoint plus replica acknowledgements provide the deletion safety.
Local garbage values describe each node's local content-addressed stores and may
legitimately differ when one node has additional orphaned copies. Checkpoint ID,
Eligible Ops, Retained Ops, and Required Blob Set digest must still converge
across replicas.

**Run Node Diagnostics** projects blob candidates from the
shadow checkpoint, the current/previous checkpoint protection, a simulated
operation prune using the effective history window, the retained operation
tail, and live mailbox references. `projected` values are therefore a preview;
blockers such as `checkpoint_missing` still prevent deletion. Once a matching
automatic GC evaluation exists, the table shows its actual candidates and
status instead. **Run Node Diagnostics** never changes or deletes data.

PBCluster also checks replica-relevant blob coverage after normal operation
sync. Active masters compare validated references from the applicable shadow or
active/previous checkpoints, the retained oplog and live mailboxes, then send
only blobs missing on a capable peer. A master with an incomplete local store
also pulls a verified missing blob from another master before redistributing it.
This repairs converged nodes whose operation counters already match, without
materializing configs or exposing secret contents in the coverage query.

After saving an enabled policy, PBCluster replicates it, commits a matching
checkpoint with acknowledgements from every active state replica, and applies
retention automatically. If a replica is unavailable or any state check fails,
the status changes to **Retention paused**, nothing is deleted, and maintenance
resumes automatically when the cluster is healthy. There is no time-based
activation or stability gate. Old unreachable blobs retain a one-hour technical
minimum age so an upload cannot be deleted before its referencing operation is
stored.

Changing the policy writes a signed cluster operation. Automatic retention does
not bypass safety checks: every active state replica must independently confirm
the same checkpoint, credential protocol v2 migration must be sealed, and the
checkpoint reducer must match full replay. A conflict automatically pauses
deletion.

If retention reports `compact v2 reducer basis does not match full replay`,
keep the existing checkpoint and operation files. Affected older versions can
omit credential-recipient dependencies from the compact history after recipient
updates. The corrected coordinator retains those dependencies and migration
acknowledgements, and still requires exact full-replay equivalence. Normal
maintenance retries checkpoint creation; no manual deletion or forced activation
is required. A different state mismatch continues to pause cleanup safely.

Operations after a checkpoint are signed and bound to its checkpoint ID. A
node behind deleted history installs the proven checkpoint and required blobs
before syncing the tail. PBGui rejects a divergent stale tail instead of
merging it. Checkpoint-aware Join and Join Existing Cluster do not require old
genesis operation files.

---

## Conflicts

A conflict can happen when two masters change the same bot from the same parent version before they sync with each other.

When PBGui detects a conflict:

- the instance is marked conflicted
- PBRun must not auto-start it
- the Cluster page shows the competing operations
- the user must choose or create the winning version
- the resolution writes a new operation

PBGui does not use blind last-write-wins for V7 instance conflicts.

---

## Credentials

Cluster Sync tracks both exchange `api-keys.json` updates and credential-vault generations.

The desired state stores only metadata such as serial and payload hash. The API-key content is stored as restricted secret data and must not appear in logs or normal desired-state JSON.

**Trust boundary for exchange accounts.** A VPS that synchronizes the exchange key data receives the credentials for all exchange accounts, even if it runs no bots. Instance assignments control where bots run. They do not limit which account keys a replica receives. The protocol-v2 migration separates TradFi and retains all exchange accounts together. Only enroll replicas you trust with every exchange account. Removing a replica cannot revoke copies it already received. Rotate affected keys at the exchange if a node loses your trust.

Cluster Sync writes `api-keys.json` to the configured bot directories. A PB8-only or PB9-only node needs no PB7 directory. After a successful sync, PBCluster removes the old copy in the PBGui root only if the local journal confirms its origin and it matches every active PB8/PB9 copy byte for byte. It also removes the unused empty merge lock. If verification fails, the files stay in place and PBCluster logs a warning. Treat retained copies as sensitive. If a PB7 save was interrupted, restore access to the original PB7 directory so publication can resume.

Installing API keys on a node uses the Cluster Sync materialization safety steps:

- back up the existing PB7 file on master nodes when its contents differ
- skip local backups on VPS runner nodes
- write the new file
- verify the payload
- release a per-account credential revision after successful verification; local PBRun gracefully restarts affected running PB7/PB8 bots only
- leave disabled bots stopped and do not deploy other files

CMC and TradFi vault entries do not use the exchange API-key blob. Credential protocol v2 signs each operation and seals each secret generation to its eligible recipients. CMC uses the `cluster` audience (active masters and VPS replicas); TradFi uses the `masters` audience. A VPS can validate, store, and forward an opaque TradFi envelope but is not a recipient and cannot decrypt it.

Protocol-v1 peers never receive v2 credential operations. Credential migration and new credential publication wait until every active state replica reports protocol v2 crypto capability.

CMC leases are best-effort coordination metadata, not a dependency for using a materialized key. If an authority or relay is unavailable, local soft-budget selection continues. Provider `429` responses cool down the affected key and fail over to another eligible pool key when possible. Imported, externally used, and shared-quota keys are valid pool members; provider rotation is optional.

When active membership changes, PBGui rewraps existing secret generations for the new recipient set. A new node must not report credential capability as active until rewrap, exact-generation materialization, and acknowledgement complete. TradFi remains master-only during this process.

---

## Cluster-sync SSH keys

Cluster Sync uses dedicated restricted SSH keys instead of normal admin SSH keys for regular replication.

Admin SSH credentials are used only for bootstrap, key installation and recovery.

Cluster-sync keys are restricted so they cannot open a normal shell or run arbitrary commands. They are installed with an OpenSSH forced command that only allows cluster-sync actions such as reading the state vector, sending operations, sending blobs and rebuilding desired state.

This limits the damage if a cluster-sync key is leaked: the key should not allow interactive login, port forwarding, agent forwarding or unrestricted SFTP.

---

## VPS-to-VPS firewall rules

Cluster Sync does not modify host firewall rules. Administrators must allow the
configured SSH port from each enabled peer that needs inbound access, using the
VPS Manager firewall controls or their own firewall tooling.

**Repair SSH** and **Repair All SSH** install restricted Cluster Sync keys but
do not open network ports. PBGui leaves every existing firewall rule untouched.

---

## Cluster page

The dedicated **Cluster Sync** page is the main place to monitor Cluster Sync.

The page is split into Overview, Setup, Nodes, Credentials, Bot State, Tombstones, Retention and Oplog sections. Bot State and Tombstones show PB7 and PB8 in separate tables, with independent sorting for each runtime. Node rows show whether `pb8_instances_v1` is advertised. It refreshes local status, nodes, desired state and recent oplog entries in the background, and updates changed cards and node-table fields in place instead of reloading the whole screen.

The Oplog lists the reverse of the cluster's replay order: newer timestamps first, with ties ordered by node (actor), then its numeric sequence. Sequence counters from different nodes are independent, not a shared global clock. Refresh reads the validated operation list under the history lock without an additional full state rebuild. Retained cluster data with a missing or damaged identity is reported as an error, not as empty history. Credential and policy entries show their non-secret identifier in the Target column. If only the Oplog request fails, Status, Nodes and Desired State continue to refresh while the history panel reports that it is unavailable.

The page shows:

- cluster identity and local node identity
- all materialized nodes and their roles
- V7 desired state
- conflict and tombstone status
- API-key metadata when present
- recent local operation-log entries
- an explicit Join Existing Cluster action for a second master that can reach an existing master outbound
- a bootstrap preview/apply action for known VPS nodes and existing local V7 configs
- read-only remote hello probe status for known cluster nodes
- an explicit Join & Sync action for reachable nodes without cluster identity
- a read-only Preview action for joined nodes that compares remote state for diagnostics or retry
- editable node sync mode, SSH endpoint, Remote PBGui Dir and outbound peer allowlist
- disabled-node removal for stale nodes that no longer own PB7 or PB8 configs
- signed history-retention policy and bounded read-only per-node cleanup reports

Bootstrap writes explicit local `ADD_NODE` operations for known VPS Manager hosts, `UPSERT_CONFIG` operations for local V7 configs, and `UPSERT_PB8_CONFIG` operations for complete local PB8 bundles. Apply is bound to the cluster generation shown in the preview and is rejected if concurrent cluster activity changes that generation before confirmation. When VPS Monitor metadata is available, Bootstrap preserves whether a known host is a master or VPS runner. It never infers deletes from missing files or missing VPS entries and it does not clear either runtime's tombstones. The probe column runs a read-only restricted `hello` command when available; it does not install keys, write remote files, start bots, stop bots, or deploy anything. The PB8 column reports capability from the local runtime or an explicit PBCluster/hello handshake; missing evidence is **Unknown**, not **Unsupported**.

If applying Bootstrap fails, the button becomes available again when the current plan has pending operations and recovery is unlocked. Reload the preview if the error reports a stale generation.

Node sync mode controls which nodes PBCluster may contact:

- **Disabled** keeps the node in cluster history but excludes it from sync.
- **Outbound Only** means the node does not need inbound SSH; it can still initiate sync to allowed peers.
- **Reachable via SSH** lets allowed peers contact the node through its SSH host, SSH user, SSH port and Remote PBGui Dir.

An explicit **Allowed outbound peers** list is binding for automatic PBCluster SSH, including VPS targets, capability checks, config activation and checkpoint coordination. An empty explicit list permits no outbound Cluster SSH. New replicas are not automatically appended to such a list; add them deliberately when configuring a restricted topology. Nodes without an explicit list retain their role-based defaults.

PB8/PB9 readiness can use public, self-signed capability statements forwarded through already allowed connections, for example through a shared VPS. The originating node's trusted current membership key, cluster/node identity and expiry are verified again before publication. Relays cannot alter the statement or renew its two-minute lifetime. Missing, expired, negative or unverifiable evidence still blocks publication; it never triggers an SSH fallback to an unchecked peer. Keep clocks synchronized and allow enough sync time for evidence to arrive. For rollout, update the common relay VPS and originating masters before relying on this path from a restricted publishing master. Old peers retain direct handshakes on permitted routes but cannot forward the new evidence. This does not grant any additional SSH route.

The local master detects its own Remote PBGui Dir from the running checkout and stores it as a home-relative path when possible. It also fills missing local SSH host/user metadata from the local network and login user. Review remote node metadata after join or import, especially when a private VPN address is preferred over a public address.

After bootstrap or import, VPS nodes often start as **Disabled** candidates. For VPS Manager hosts, use **Add to Cluster** on the VPS detail page: it performs the reachable-mode update, SSH repair, identity probe, join and final synchronization automatically. Use the separate **Edit**, **Repair SSH**, **Probe Active Nodes** and **Join & Sync** actions only for diagnostics, custom topology changes or recovery.

When a node shows **No Identity**, **Join & Sync** writes the remote Cluster identity and refuses to overwrite a different existing identity. It then pushes missing local operations, rebuilds remote Cluster state, materializes assigned V7 configs and API keys, and starts PBRun again when the remote is current. On VPS runners, Join stops PBRun first so running bots are not evaluated during the transition; passivbot processes are left alone. On master nodes, PBRun is not stopped or started.

After protocol-v2 operations arrive, PBCluster also materializes eligible sealed credentials into the owner-only vault. Exchange `api-keys.json` materialization and sealed credential materialization are separate steps.

To add a newly set up VPS runner to an existing cluster, add and set up the VPS in **System -> VPS Manager**, then click **Add to Cluster** on its detail page. PBGui uses the SSH host, user, port and Remote PBGui Dir already stored by VPS Manager, installs the restricted keys, rejects foreign or mismatched identities, joins the node and completes synchronization and materialization. No Cluster Sync page actions are required for this normal path.

Open **System -> Cluster Sync -> Nodes** afterward only to review status or configure a custom peer topology. A VPS runner does not need to be added manually to a master's peer allowlist for the master to push to that reachable VPS unless the master's outbound peer list is explicitly restricted.

The **Login Key** column describes the regular PBCluster sync login, not the join result. **Skipped** means the node is not currently in the local outbound sync topology, for example because the local master's sync peer list does not include that VPS yet. It does not mean that Join failed.

Use **Join Existing Cluster** on a second master that cannot be reached inbound by the primary master but can SSH out to it. Do this before Bootstrap when the master should join an existing cluster. The action uses the VPS Monitor SSH pool when key login already works, or prompts for a one-shot SSH password before keys are installed. It searches for the upstream PBGui directory in the same order as VPS Manager (`remote_pbgui_dir`, `~/software/pbgui`, `~/pbgui`), reads the upstream master, automatically adopts the upstream `cluster_id` when the local oplog is empty, pulls upstream operations and blobs, registers the local master as `outbound_only` with detected local path/IP/user metadata, installs the local Cluster SSH key on the upstream master and pushes the registration operations back. The SSH password is used only for that request and is not saved. If this local install already has cluster operations for a different cluster, self-join refuses to overwrite them unless the recovery option is enabled. Recovery archives the previous local cluster state under `data/cluster/archives/` before replacing it with the upstream cluster state. After join, switch that master to **Reachable via SSH** only when other allowed peers should initiate SSH back to it.

PBCluster SSH access is technical setup state. During normal PBGui setup/update on a VPS, PBGui now creates a dedicated local PBCluster SSH key and installs the master's public key on the VPS with a forced command that can only run `cluster_sync_command.py`. PBCluster uses this dedicated key with `IdentitiesOnly=yes`; users do not need to create or copy SSH keys manually.

VPS nodes do not initiate SSH fanout to other peers by default. A runner VPS only contacts explicit `sync_peers`; this avoids accidental VPS-to-VPS meshes. Masters can still push to reachable VPS nodes unless their outbound peer list is explicitly restricted.

Use **Edit** on a node to configure its sync mode, SSH host/user/port, Remote PBGui Dir and allowed outbound peers. Use **Repair SSH** for one node after changing its peer allowlist, SSH metadata or after updating that node: it reads the remote PBCluster public key, stores its fingerprint in cluster metadata, and installs the required restricted keys for the master and any configured peer sources. Use **Repair All SSH** after a larger update or topology change when several active reachable nodes may need key refresh. It runs the same repair flow for every active node, reports failed nodes, outbound install errors and missing source keys, and leaves disabled/outbound-only inbound targets untouched. If normal SSH key login is not available yet, PBGui prompts for the affected node's SSH password, retries with that password for this request only, and does not save it. Use **Remove** only for disabled non-local nodes that no longer own PB7 or PB8 configs; it writes a `REMOVE_NODE` operation and removes the node from materialized membership while keeping oplog history intact.

When a joined node shows **OK**, the **Preview** action reads the remote state vector and desired state. It compares actor sequence numbers, V7 instance metadata, tombstones and API-key metadata against local state. It also calculates which local operations the remote is missing, which remote operation ranges are missing locally, and which hash references a later write phase would need. Preview is read-only; it does not copy operations, blobs or configs.

From the Preview window, **Push Missing Ops + Rebuild** is an explicit retry/diagnostic remote write action. It is available only when the remote has no operations missing locally. It starts one backend push job that sends current V7 config blobs, API-key payload blobs, API-key secret blobs, bulk-sends the local oplog entries the remote state-vector lacks, reports local progress while the job runs, and then runs remote `rebuild`. Progress reporting does not split or slow the remote sync. If the remote wrapper is older and cannot accept the bulk commands yet, PBGui falls back to slower per-item uploads where available.

After operations and config blobs are synchronized, the Preview window shows separate **V7 Config Materialization Preview** and **PB8 Config Reconciliation Preview** cards. **Materialize V7 Configs** writes assigned, non-conflicted V7 JSON configs into remote `data/run_v7`. **Reconcile PB8 Configs** exactly reconciles the assigned `data/run_v8` JSON bundle, including backed-up obsolete-file removal and tombstoned-directory deletion. Preview actions are reset whenever the window closes or begins loading another node, so an action from an earlier node cannot remain available. Both manual retries refuse to run while remote state differs or required blobs are missing or invalid.

PB8 live configs use separate `UPSERT_PB8_CONFIG` and `DELETE_PB8_INSTANCE` operations, `pb8_instances` / `pb8_tombstones` desired-state maps, and exact bundle manifests for `data/run_v8`. A peer must advertise `pb8_instances_v1`; when active PB8 desired state exists, older peers are blocked instead of receiving an operation stream they cannot interpret. The PB8 table offers Start, Stop, stopped-only Move to capable nodes, and guarded Delete. Every action is bound to the displayed cluster generation; Delete additionally verifies stopped runtime observations and backs up the current bundle. Materialization requires the local PB8 checkout plus a current owner-only PB8 exchange-key projection. It atomically reconciles the complete JSON bundle, backs up removed files under `data/backup/v8`, and never starts or stops bots. PBRun starts after a manual materialization only when V7, PB8, and API-key previews are all current.

The Preview window also shows **API-key Materialization Preview**. **Materialize API Keys** is the manual retry action for installing `api-keys.json` from the replicated secret blob. Master nodes create a normal `data/api-keys/` backup first when an existing file differs; VPS runner nodes skip local backups. The write is atomic and verifies the final hash.

CMC/TradFi vault migration is resumable and automatic. It inventories legacy CMC/TradFi fields, establishes a signed writer freeze across active v2 replicas, imports and seals immutable generations, waits for exact materialization acknowledgements, then backs up and removes unchanged legacy fields. Do not re-add CMC secrets to `pbgui.ini`, per-VPS inventory, or automation, and do not manually edit PB7 TradFi entries. Rotation is not required to finish cleanup.

---

## What to do when something is wrong

If a node is offline:

- Check SSH reachability from the Cluster or VPS Manager page.
- Check whether the node is enabled for sync.
- Check host, port, user and host key metadata.

If a bot does not start:

- Open the Cluster page and check for blocked-start details.
- Verify that the bot is assigned to this node.
- Check for conflict or tombstone state.
- Verify that the local config version matches desired state.

If a conflict appears:

- Do not manually copy files between nodes.
- Review the competing operations on the Cluster page.
- Choose or create the correct winning config.
- Let PBGui write the resolution operation.

If a foreign cluster warning appears:

- Do not force sync.
- Verify that the node belongs to this PBGui cluster.
- Join or reset the remote cluster identity only when you are sure it is the correct node.

If **Repair All SSH** reports outbound errors:

- For `SSH authentication failed`, enter the prompted SSH password for the named node and retry from the modal. The password is temporary and is not saved.
- For `Remote host is unreachable`, verify the node's **Reachable via SSH** metadata and network/firewall access, then run **Probe Active Nodes**.
- For missing source keys, run **Repair SSH** on the source node first or rerun **Repair All SSH** after the source node has a stored Cluster SSH public key.
- After repair, run **Probe Active Nodes** again before using **Join & Sync** or remote Preview actions.

---

## Safety rules

- Do not delete local bot directories to signal a delete. Use PBGui so it writes a delete operation.
- Do not reuse copied `data/cluster/node_id` files on another installation.
- Do not edit `desired_state.json` manually; it is generated from the operation log.
- Keep admin SSH access available for recovery even though cluster replication uses restricted keys.

## Credential adoption after key changes

PBCluster delivers keys automatically. A verified file arrival and a running bot using the new revision are separate states. In **System → Cluster Sync**, open the node's **Preview** to see **Credential adoption** update automatically: keys arrived, restart pending/restarting, waiting for a bot start, adopted, error, or stale PBRun observation. Older nodes report status unavailable until their PBGui code and PBRun have been updated.

PBRun tracks each instance and exact process separately, including multiple instances sharing one account. Repeated syncs and metadata-only edits do not restart unchanged bots. A manual restart after verified key arrival is recognized. Pending changes survive PBRun restarts and interrupted key writes. Failed stops never launch a duplicate process; failed starts remain pending with a retry delay. Stops first send SIGINT, then escalate to TERM and KILL only after bounded waits. Adoption confirms that the replacement process is running; it is not an exchange-side credential validation. No secret values or credential fingerprints appear in this status.

Cluster status and desired-state API responses include PB9 instances, tombstones and conflicts. A disabled node with a remaining PB9 assignment cannot be removed. Native PB9 bundle updates preserve open log files; destructive removal waits for PBRun without blocking other ready reconciliations.
