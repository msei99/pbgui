# PB9 integration — current audit

**Updated 29 November 2026 for PBGui v2.12.16, building on the audit at `f8210e20` (v2.12.14).**
PB9 remains an optional experimental integration. This audit distinguishes
missing implementation from missing practical qualification; it does not
authorize installations, live trading, remote changes or paid cloud execution.

## Implemented in the current source

| Area | Evidence |
| --- | --- |
| Run and Cluster/VPS | Native editor, signed operations, complete bundles, account-conflict checks, host moves, process control and host-aware logs. See `api/v9_instances.py`, `PBRun.py`, `tests/test_pb9_run_cluster.py` and releases v2.12.5–v2.12.8. |
| Installation and updates | Separate PB9 source/environment, shared Master/VPS installer, bulk-update integration and release-pinned source. See `tests/test_pb9_installer.py`, `tests/test_pb9_worker_alignment.py` and releases v2.12.8, v2.12.9 and v2.12.13. |
| Backtest | Native queue, Autostart/shared slots, OHLCV tools, results/charts/Compare, archive export, retests and schedules. See `api/backtest_v9.py` and `pb9_archive_retests.py`. |
| Optimize | Shared engine/editor, native bounds/metrics/options, queue, Resume, Results/Paretos, Pareto Explorer, Sweep Cycles and reviewed PB8 migration. See `api/optimize_v9.py` and `tests/test_pb9_optimize_parity_fixes.py`. |
| AI suggestions and AI Loops | Implemented in v2.12.10; shared controller/UI with native policy, independent CPU validation and separate PB9 storage/authorization. See `loop_runtime.py`, `pb9_loop_backtest.py`, `pb9_loop_policy.py` and `tests/test_pb9_ai_loops.py`. |
| Vast worker | Published immutable worker for official source `4c278756e0c85450cee8e12f3a788ad3e3372168`, including PR #2363; clean upstream source and matching Rust wheel. See `pb9_ref.txt`, `vast_worker_profiles.py` and release v2.12.14. |

The current worker digest is
`sha256:edc3d288dd52a6bed79cc3bd0ef11a3da5b669643002a918f23943f396fb9e76`.
Older candidate/image/source statements below describe historical snapshots.
Publication and source/schema checks gate cloud admission in code; a physical
GPU acceptance run is a qualification requirement, not an additional implemented
boolean gate in `WorkerProfile.require_published()`.

## Implementation follow-up after the audit

The user requested all remaining implementation work except Strategy Explorer.
The v2.12.16 follow-up implements items 2–4 below. Item 1 remains deliberately
deferred. Practical qualification is separate and still requires the exact host,
account and paid-execution authorizations described below.

1. **Native Strategy Explorer**, intentionally deferred until last. Run disables
   `supportsStrategyExplorer`; Backtest hides its handoffs; Pareto Explorer hides
   its PB9 action. There is no corresponding PB9 route/engine alongside
   `api/strategy_explorer_v8.py`. Acceptance requires native PB9 order snapshots,
   replay/compare/movie behavior and generation-safe handoffs from all three
   entry points, with navigation and draft restoration.
2. **Implemented: Backtest Result → Optimize Preset builder.** The PB9 action
   now uses `/results/optimize-preset/build` under the bounded PB9 request owner.
   Native effective policy supplies inherited calculation values; authored bot
   policy stays sparse. The shared generator uses native metrics without PB7
   metadata discovery. Native final validation, create-only saving and PB9
   Queue/seed-draft routes preserve generation and source ownership. Builder
   navigation/controls survive reload; closed or obsolete construction responses
   cannot initiate saving, queueing or navigation. Already submitted saves are
   not rolled back by closing the UI. Result files remain unchanged.
3. **Implemented: Optimize Settings inside the Backtest Archive view.** The
   shared tab loads the archive API with `version=v9` and supports View, Import,
   Open and own-archive Delete through existing collision/confirmation handling.
   Opening stays on the native optimizer. Mode, filters and row selection survive
   reload and automatic updates; stale archive responses cannot replace a newer
   destination. Removed selections/archives are reported explicitly.
4. **Implemented: explicit generation guards on dormant Strategy Explorer
   handoffs.** Pareto and Backtest result handlers and their URL helpers reject
   PB9 before a request is created. The PB9 buttons remain hidden/disabled.
   This does not implement Strategy Explorer.

## Verification of the implementation follow-up

- Final focused offline run: **519 passed, one existing FastAPI `root_path`
  deprecation warning**, in 39.94 seconds. This includes native request-owner
  admission/shutdown, PB8/PB9 Backtest APIs, all preset goals, malformed/unowned
  input rejection, sparse inheritance, native template defaults, shared PB7/PB8
  preset regressions and bilingual help coverage.
- Isolated real-browser checks cover the actual **PBv9 → Backtest** menu path,
  preset editing/reload/save/handoff, native archive View/Import/Open, selection
  restoration, stale responses, removed destinations, helper-capacity recovery,
  duplicate/closed actions and programmatic Strategy Explorer rejection. Guide
  overlays and sidebar boundaries use the shared page shell. No screenshots
  were captured.
- Two additional bounded checks used the installed native PB9 runtime to build
  and validate Balanced/Safer presets from temporary result files. Both passed;
  source bytes were unchanged and no queue or trading/cloud job was created.
- Preset requests share the existing two-native-helper limit. Preview retries
  own one cancellable timer with capped backoff; closing or editing invalidates
  obsolete requests. Writes remain behind existing authenticated, locked atomic
  config/archive APIs, with create-only native preset saving.
- The original implementation checks ran at API serial **3913**; v2.12.16 uses
  serial **3918**. Guides, cache versions and changelog are updated. Fable also
  independently reviewed the release implementation read-only; its stale-test
  findings were corrected and re-tested. The release notes record the final
  focused offline validation. The earlier installed-runtime checks above are
  historical and were not repeated for this release. No API service restart,
  remote update, live trading operation or GPU rental is part of publication.

## Practical qualification still requiring evidence

The reviewed source and release notes do not provide a complete current
acceptance record for these workflows. This does not mean that every individual
operation has never been used successfully.

- **Real Master/VPS installation and update:** fresh install, unchanged update,
  interrupted/failed update and recovery, with existing PB7/PB8 left operational.
  Offline installer tests and isolated wheel probes cover contracts, not a full
  selected-host lifecycle.
- **Real Run/Cluster lifecycle:** deploy, start/status/logs, restart, cross-host
  move, confirmed stop and same-account exclusion during peer loss/recovery.
  The implementation and fixture tests exist; their presence does not prove a
  complete live acceptance pass.
- **Current worker on a physical GPU:** boot the exact v2.12.14 digest, verify
  source/Rust identity, complete a bounded native job, collect results/checkpoint
  and verify rental cleanup. Earlier hardware measurements exist, but release
  v2.12.14 explicitly records no new physical GPU test for this image.
- **Complete PB9 AI Loop with actual provider/execution:** preserve reviewed
  limits through suggestion, optimizer run, native CPU validation, winner
  selection, pause/recovery and cleanup. Offline controller tests exercise this
  with deterministic backend/AI fixtures; they do not qualify the paid chain.

Keep these acceptance activities separately authorized. This audit does not
update any installation, restart a service, start trading or rent hardware.
Execution awaits the approved source/target test hosts, existing test account,
PB9 test configuration, total GPU/AI budget, maximum rental duration and selected
AI provider/model. The host pass includes PB9 install/update/failure recovery and
start/stop/restart/move; the paid pass is one current-image GPU smoke and one
native AI Loop round within those explicit limits.

## Deliberate limitations, not missing PB8 parity

- Retired pre-PR #2318 PB9 risk layouts are rejected; no automatic PB9-development
  config migration is offered. Reviewed PB8-to-PB9 conversion is separate.
- GPU requests must pass native policy validation. Unsupported active Unstuck
  or realized-loss policies require CPU; silently disabling them is not valid.
- Backtest execution is local. Remote Backtest is not promised by the existing
  PB9 integration; remote Run and Vast Optimize are separate implemented paths.
- Cloud Requeue starts a new job; local checkpoint Resume is a separate workflow.

## Verification of the initial audit (before implementation)

- **221 focused offline tests passed** in 10.71 seconds: PB9 AI Loops,
  AI proposals, Run/Cluster, installer, source/worker alignment, Optimize parity,
  shared integration, native CLI options, GPU Auto and bilingual help coverage.
  No full suite or real-host/GPU acceptance run was performed for this audit.
- Initial sandbox runs stalled in asyncio/thread-executor shutdown. A minimal
  Python-only reproduction showed the same problem without PBGui; the complete
  selected test set above then passed outside that sandbox restriction. The
  interrupted runs are not counted as additional successful tests.
- **Independent Fable review completed** after the user's explicit consent to
  send the prepared excerpt. Claude `claude-fable-5-2`, effort `medium`, reviewed
  the bounded pre-audit source/document/test-inventory snapshot without tools
  or its own test run. Its main finding was that practical qualification remains
  the larger gap; Strategy Explorer is deliberately deferred. It also identified
  the hidden Backtest preset/archive controls and the dormant handoff above.
- Fable's possible PB8 fallback in local GPU Loop validation was checked and
  dismissed: `LoopRuntime('v9').api()` returns the native engine, and
  `NativeOptimizeAdapter.bind()` binds `prepare_pb8_config` to the native
  `prepare()` method, which calls `validate_pb9_document` for Optimize. The
  historical method name does not select PB8 execution. The metric contract's
  `execution: vast` label alone likewise does not establish wrong dispatch.
- Fable's source/schema/image concern is covered by `vast_pb9.validate()`'s
  exact source/schema check and the passing
  `test_published_worker_and_installers_share_the_same_reviewed_source` test,
  which binds the pin, schema, digest, manifest receipt and calibration contract.
  The generic publication-error wording mentioning PB9 is cosmetic.
- Fable did not receive v2.12.0 release notes. Its suggestion that no full suite
  was recorded was checked against that release: it records 20,376 passed,
  54 failed and 57 skipped, followed by focused corrections/rechecks, explicitly
  without an uninterrupted green full-suite claim. The initial documentation-only
  audit used the 221 focused checks above, without another full suite.
- The initial audit changed only status/guide/changelog documents. The subsequent
  implementation changes API runtime code and increments `api/serial.txt`.

## Historical snapshot — 22 November 2026

The following original record is retained as historical evidence. Its source
pins, worker identity and outstanding-feature list are superseded by the audit
above and subsequent releases, especially v2.12.10 and v2.12.14.

**Available on `main` and in v2.12.0 as an optional experimental feature.
Publishing the release does not update hosts.**

**Status: UNFINISHED / NOT FULLY TESTED — NOT A STABLE RELEASE**

Status recorded on 22 November 2026.

The PB9 integration is intended for controlled testing in the existing Cluster.
It is not a production-readiness claim. PB9 integration is incomplete, and the
full remote installation/update workflow has not been tested end to end on a
real master or VPS. No host is updated merely by publishing this branch.

The final v2.12.0 offline validation and corrected release checks are recorded in
[the release notes](../../releases/v2.12.0.md). The development snapshots below
retain their original test limits; they do not replace that final record.

## Included in this snapshot

- PB9 Run/VPS placement, signed operation family, complete-bundle materialization, runner gate, native monitoring and remote log/restart paths reuse PB8 components. Protocol, API and browser paths are tested with isolated fixtures. An actual remote live-trading migration has NOT been performed or accepted; this remains unfinished development. The local API was activated at serial 3794; this is not a remote deployment acceptance test.

- Existing PB9 Run, Backtest, Optimize and Pareto integration, using shared PB8
  components where supported. This is not a claim of complete PB8 feature parity.
- Explicit PB9 Install/Update actions in the standalone local Master Installer
  and VPS Manager, reusing the PB8 binary build and update workflow. PB9 uses
  separate sibling source and environment directories (`pb9`, `venv_pb9`).
- Config schema checks before checkout, slot-separation checks, failed-update
  launch guards, optional PB9 telemetry and default-path uninstall handling.
- PB9 Vast native CLI/cohort calibration and the worker pinned to public
  official Passivbot v9 source `bf7329b039595e65acdf5c14475078912aeede96` (including merged PR #2305).
  Immutable image:
  `ghcr.io/msei99/pbgui-pb9-worker@sha256:7ee6a7bf0f6bb0c235e87ab2988efd1d2f0529f4348f1d9c20a13d8384395bcb`.
- Shared Optimize config-list loading improvements.

## Checks completed, with their limits

- Focused offline backend and browser regression tests for the changed areas:
  **1,151 passed**, including PB7/PB8 compatibility. The full offline suite has not been run for
  this development snapshot.
- Ansible syntax checks for the PB9 local-master and VPS playbooks. Syntax checks
  do not execute the remote workflow.
- An actual PB9 source-bound wheel build, installation and native extension
  verification in an isolated temporary environment. This did not replace an
  existing user installation or perform a complete fresh-host install.
- Worker native build, CLI/cohort probes and offline BTC/ETH/SOL/HYPE market-age
  tests. The exact public manifest and image digest were verified anonymously.
- Local PBGui API activation at serial 3772 and real browser checks of local
  Update PB9, remote Install PB9 and the native worker revision. No installation
  or rental was triggered during those browser checks.

Historical GPU throughput measurements used earlier source/image revisions.
They do not validate physical GPU execution or performance of the latest pinned
worker. See the separate throughput investigation and worker receipts for those
revision-specific limitations.

## Latest Results integration check (22 November 2026)

- Local API serial **3794**. In the real PBGui browser, **All** completed with
  **5,435/5,435** results. A native PB9 row opened a new Run draft from both PB9
  and All views; its host assignment remained **disabled**, and it was not saved.
  Native balance/equity, PnL, drawdown and exposure charts and the PBGui HYPE
  price overlay were inspected. The original Run tab was restored afterwards.
- **125** focused reader/index/PB8 backend tests and **210** native PB9/archive
  tests passed. **85** frontend-logic/browser regressions passed. The result and
  archive workflow subset had 11 passes and one schedule-dialog timeout;
  the failed case passed in its isolated rerun. This timing failure is retained
  as a test limitation, not represented as an uninterrupted green batch.
- Fable reviewed the bounded reader/cache and UI changes in narrow, tool-free
  planning/review passes. This is not a review of every historical branch commit.
  Its symlink-key concern was checked with a real isolated reader and a symlink
  fixture. The path list is canonical before cache lookup. Sliding 60-second
  idle expiry is intentional for active long pagination; fixed owner/root/name
  binding, entry/path quotas and per-page file checks remain in force. Shared
  LRU eviction can still invalidate an older concurrent pagination token.
- The complete All list is a background load. Subsecond completion of thousands
  of results is **not** claimed; transient browser timeouts were observed and
  are covered by bounded same-page retries. Cross-tab transport performance is
  not exhaustively qualified. No full offline suite was run: the suite gate
  required focused checks for this task.

## Not tested end to end / still incomplete

- Follow-up: PR #2305 is merged in official v9 source `bf7329b03`. That revision
  has passed 380 focused native tests (2 skipped), isolated wheel/source
  verification, two bounded offline PBGui-source backtests and local PBGui
  config/metadata and editor checks. This does not qualify remote installation
  or physical GPU execution. The matching Vast worker above is now rebuilt,
  published and pinned to `bf7329b03`; its source/native/CLI/cohort and
  offline Hyperliquid probes passed. No physical GPU run was performed
  with this revision.
- A full additional PB9 install and update on a real remote master or VPS,
  including failure recovery and continued operation of existing PB7/PB8 bots.
- A physical GPU run with the latest pinned worker revision.
- Complete PB9 Run/VPS parity: deployment, process control, status/logs and
  same-account protection still need a systematic practical acceptance pass.
- PB9 AI suggestions and AI Loops integration.
- PB9 Strategy Explorer integration, intentionally deferred until last.

## Controlled test prerequisites

After publication to `main`, update PBGui on the controlling master and **all
active Cluster state replicas** to the PB9-aware revision and restart their
updated PBGui processes. Wait for automatic Cluster handshakes to confirm
`pb9_instances_v1` support everywhere before publishing any PB9 config, including
one assigned to the local master. Existing PB7/PB8 runtimes remain independently
configured; PB9 installation is a separate explicit action only on selected PB9
execution hosts. No additional Cluster or local-only execution mode is introduced.

The rollout guard remains enabled. Older PBGui versions reject unknown PB9
operations in the shared signed operation stream; silently filtering these
operations is not supported. Once PB9 operations are published, do not downgrade
a replica to a version that cannot read them. Keep a known compatible revision
for rollback. Every remote update or restart requires host-specific authorization;
merging or publishing code does not authorize those actions.

Fresh installer defaults remain PB7/PB8. No PB9 source checkout, virtual
environment, config assignment or trading process is created merely by updating
PBGui. Main integration does not certify the outstanding real-host/GPU checks
listed above and is not a new stable-release qualification.

The normal PB9 installer follows the official Passivbot `v9` branch. The Vast
worker is pinned separately to the PR #2305 commit above; cloud preparation
rejects a local source revision that differs from the worker. An installer update
can therefore replace a temporary PR checkout with the official branch head.
Check the resulting source identity before cloud testing. This snapshot does
not silently deploy the PR commit to other hosts.

Keep a known working PBGui revision and backups of the selected host's settings
and configurations before a controlled remote test. Do not treat passing unit
tests, a successful local API restart or an available Install button as proof
that remote deployment or live trading has been accepted.
