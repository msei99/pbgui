# PB9 integration — current audit

## Implemented release alignment — 6 December 2026

The user approved the assessment's local implementation and subsequently
approved publication of the reviewed worker. Normal PB8 updates now select
final v8.2.1 (`b3e2d0dc`); PB9 selects official v9.0.0 (`ce9c2e4`). Installer,
wheel and VPS status targets agree. Existing selected custom branches remain
explicit and normal updates return to the approved release.

The published worker is
`ghcr.io/msei99/pbgui-pb9-worker@sha256:ced3a905d4f6ce68e0fab57c47ac65f48b26a0c9a67ef647e714ee99742b2db7`.
Anonymous tag/digest retrieval verified its exact raw manifest and the tested
image config `sha256:62223b98ae29cb32c689edbea50b4fa1788c77da9f1b7c52250f8214c7090c11`.
See `setup/vast_gpu_benchmark/pb9_worker_release_v900.json`. Older rental
image/source contracts remain recognized for already persisted jobs.

- **Upgrade admission:** before invalidating or replacing PB9, stage its
  verified wheel, dependencies, source and matching Rust extension in a private
  Python 3.12 environment on the installation filesystem. Validate managed live
  configs with the target native loader. Infrastructure errors are distinct
  from incompatible configs; original files remain unchanged. Subprocesses,
  pipes and temporary directories have bounded ownership and cancellation.
- **Concurrency and controls:** a PB9-specific marker blocks ordinary policy
  writes while preserving exact-policy protective mode changes. Staging does
  not hold the live lock. Cluster updates defer explicitly and reconcile after
  release; the handler wakes passive replicas. Marker-only crash remnants do
  not block editing. Orphan-owner recovery retains a conservative four-hour
  lease plus process checks so an idle remote build is not mistaken for a crash.
- **Migration:** the official converter accepts released v8 and pre-additive
  PB9 input through preview/review. An active old loss gate needs a typed EMA
  span and explicit acknowledgement. Decisions remain in the report. Reload
  restores only non-secret source/navigation/numeric draft state and requests
  a fresh preview and acknowledgement. Acceptance opens an unsaved new draft,
  removes old optimizer-origin metadata and requires fresh backtests/searches.
- **Setup:** new VPS setup offers all PB7/PB8/PB9 combinations. Successful
  installs retain the other generations in inventory. Existing master setup
  keeps its explicit Install PB9 / Update PB9 maintenance mode. Fresh local and
  remote master setup now offers the same seven runtime combinations through
  browser and CLI, including PB9 alone. Default remains PB7/PB8; only selected
  generations receive checkouts, venvs, verified wheels and config paths.
  Existing PB9 targets require the guarded maintenance path. Reinstall cannot
  drop another installed/configured generation. PB9-only masters can Update All
  without introducing PB7/PB8. The focused installer/profile/browser/Guide
  regression passed **247 tests**; Claude reviewed the selection and preflight.
  Review fixes also reject custom runtime paths and recheck remote admission
  under the writer lock.
  Real host installation remains unqualified.
- **Native qualification:** regenerated Run/Optimize fixtures from the release.
  Source/Rust checks, two synthetic CPU strategies and protocols 5/6/7 pass.
  A complete staged manylinux-wheel/fresh-venv validation passed with networking
  disabled: release input accepted, old input rejected, originals unchanged.
  Actual release-converter tests covered the loss-gate decision wording,
  explicit memory acknowledgement, pre-additive PB9 and canonical-v9 no-op.
- **v2.13.0 release validation:** the explicitly authorized full offline run
  completed with 21,816 passed, 57 skipped, 31 failed and 111 errors. Its stale
  fixtures/contracts and Loop user-evaluation selection bug were corrected.
  The final targeted recheck passed **704 tests**, with every one of the 42
  previously failing/error families represented by successful JUnit cases.
  The old selection implementation still fails the corrected browser regression;
  the new implementation passes. PB8 oracle expectations are retained only after
  all 14 direction ASTs plus enforce_bounds and four HSL/metric source files were
  verified against the current official worker revision. The full run is recorded
  and was not repeated within 24 hours. Earlier focused counts below are historical
  and overlap; they do not claim a second full-suite run.
- **Earlier review and tests:** two independent read-only Claude reviews informed the
  corrections; Claude executed no tests. The suite gate required focused tests.
  The final safety/installer/cloud group passed **362 tests**; the final
  navigation, migration, cleanup and help rechecks passed **51 tests**. The
  isolated utility/VPS/browser/help group passed **368 tests**. Counts overlap;
  no full suite had been run at that earlier stage. Real menu/mount/Guide paths were exercised separately
  from the retained library utility's direct URL. Its older test still expected
  the removed menu entry and was corrected without restoring obsolete UI.
  Ansible list-hosts also verified the nested PB9 setup group selects only its
  intended synthetic host.

API serial is **3980**. EN/DE guides, cache versions and unreleased notes are
updated. No existing bot installation, API service or VPS was changed or
restarted, and no GPU rental or physical GPU qualification was performed.
No Git commit or repository push was made.

## Issue #530 audit — 6 December 2026

Status: **implemented for the authorized v2.13.0 release**. The initial audit
below is retained as historical evidence. After the user authorized fixing and
publishing, Linux PB8/PB9 runners, ownership readers/rewrites, autostart,
backtest APIs, watchdog and Dash recovery gained exact kernel proof propagation.
Uncertain records stay visible and reserve capacity while destructive actions
remain blocked. Legacy timestamp-only consumers retain strict compatibility;
this does not claim a complete migration of every unrelated daemon lifecycle.

Implementation validation: 1,678 final focused tests passed, including final
review adjustments, Guide parity and shell portability. A temporary process using real psutil retained shared/kernel and
optimizer verification under simulated boot-time shifts of +1/+2/+4/-2/+0.37 s.
The system clock and existing jobs were untouched. Claude's read-only review
identified proof filtering, uncertain queue visibility, invalid-sidecar and child
ancestry boundaries; the implementation and regressions address those findings.
The final release notes record the completed validation. No physical WSL,
suspend/resume, GPU or deployed-host qualification was performed.

- **Evidence:** read the full [issue #530](https://github.com/msei99/pbgui/issues/530)
  and inspected installed psutil 7.2.1. Its public `Process.create_time()` caches
  a wall-clock timestamp per object; the Linux implementation adds `/proc/stat`
  boot time to immutable process start ticks. PBGui creates fresh process objects
  for subsequent ownership checks. A separate temporary Python process simulated
  boot-time offsets of +1, +2, +4 and -2 seconds by replacing only psutil's in-memory
  boot-time reader, then restoring it. Its PID and field-22 start ticks remained
  unchanged while `identities_match` rejected each shifted observation. With an
  identical synthetic runner command, `inspect_optimizer_process` returned
  `create_time_mismatch` before inspecting any command markers. No system clock,
  existing bot, service, GPU or user runtime data was changed or signalled. This
  confirms the mechanism, not a physical WSL/hypervisor/NTP reproduction.
- **Direct path:** `pb8_optimize_runner.py` writes only PID/create_time; PB9 uses
  that same runner. `optimizer_process_identity.py` rejects timestamp differences
  before checking the runner markers. `OptimizeEngine._queue_status` can then
  delete the ownership file while the detached optimizer continues. Stop,
  reconcile, watchdog and ownership-based deletion protection also depend on this
  identity; the problem is not confined to a status label.
- **Scope beyond the four issue locations:** `optimize_autostart.py`,
  `backtest_autostart.py`, `api/backtest_v8.py`, and
  `pb8_convergence_watchdog.py` also compare wall-clock creation times. The shared
  `process_identity.py` helper is a separate lifecycle path used by Cluster,
  PID handoff and Coin Data services; its AST inventory has HIGH impact with
  41 possible callers, including tests. It is not the helper used by optimizer
  ownership. Existing two-field positional construction, ordered dataclass
  semantics, tuple adapters and serialization must not be changed blindly.
- **Recommended fix:** capture a Linux identity `(pid, boot_id, start_ticks)` at
  launch, retain create_time for display and strict legacy/non-Linux handling,
  and verify kernel identity together with existing command/cwd markers. Parse
  stat fields after the last closing parenthesis. Partial/malformed proofs,
  unreadable `/proc`, a different boot ID or a changed start tick must never
  silently downgrade to a successful wall-clock-only match. The installed
  public psutil 7.2.1 method has no monotonic keyword; relying on its private
  implementation would not be a portable public-API fix.
- **Propagation is mandatory:** runner writes, `_read_process_record`, owned-result
  rewrites, autostart publication, owner claims, watchdog arguments and Dash
  registries must retain the new proof. AI support currently filters ownership
  to PID/create_time before verification; internal checking must receive the full
  proof while public diagnostics continue to omit raw boot identifiers and argv.
- **Legacy safety:** accepting integer-second drift or matching fractional ticks
  is insufficient to distinguish a clock jump from PID reuse, even if argv/cwd
  match. Do not broaden the signal authorization checks that way. A legacy
  mismatch cannot acquire a trustworthy historical start tick retroactively.
  For an alive but uncertain owner, keep destructive actions blocked and avoid
  silently discarding ownership merely because a timestamp became uncertain.
- **Regression matrix for implementation:** positive/negative clock jumps,
  unchanged/different ticks, boot-ID changes, same-command PID reuse, proc read
  denial/exit races, malformed proofs, process names with spaces/parentheses,
  strict old-format and non-Linux behavior, serialization round-trips and
  owned-results rewrites. Exercise status, stop, autostart, watchdog, restart
  recovery and deletion guards for PB8/PB9. Existing unrelated process-identity
  consumers need their own focused regression coverage if migrated.
- **Independent review:** Claude read source and issue text without executing
  tests, editing files, posting GitHub comments or inspecting production data.
  It confirmed the failure path and additional propagation requirements. Its
  suggested legacy whole-second tolerance is not adopted: the PID-reuse ambiguity
  remains. This describes the initial audit; the implementation status and
  validation are recorded above. A verified physical WSL result is not claimed.

## Passivbot v9.0.0 release review — 6 December 2026

This is the initial pre-implementation assessment, retained as history; the
implemented state is described above. It did not authorize installed-host
changes or paid execution.
The earlier implementation and qualification history below remains historical.

### Verified release identity

The [official v9.0.0 release](https://github.com/enarjord/passivbot/releases/tag/v9.0.0)
was published on 5 December. A read-only public Git reference check on 6 December
found `master` and the peeled `v9.0.0` tag at
`ce9c2e4e1d1cd9089f55fbd10f9badf78a50f782`. The `v9` branch still exists at
`fd856f0c57cdbc79cb263111c56c0c9b5b29bda8`; it is not the release commit.
The final v8 tag, `v8.2.1`, resolves to
`b3e2d0dca4147ae37dc38ffa28d271adf0707097`. A `v8` branch also exists, but its
head differs from that tag. PBGui currently pins PB9 to
`4c278756e0c85450cee8e12f3a788ad3e3372168`.

### Required work, in priority order

1. **P0 — Correct installation/update targets for each generation.**
   `master-update-pb8.yml` and `vps-update-pb8.yml` still select PB8 from `master`
   and use `v9` as the PB9 branch hint. PB9 normal updates additionally retain
   the old `pb9_ref.txt` pin. `setup/installer/core.py` clones PB8 from `master`
   for both fresh local installs and remote wheel preparation. PB8 must use an
   explicit reviewed v8 release, with `v8.2.1` as the final upstream target;
   PB9 must use the reviewed v9 release commit. Keep separate directories,
   environments, configs and generation guards. Do not convert existing v8
   installations into v9 implicitly. Verify a target before stopping services
   or marking a working runtime invalid: fresh local setup currently stops
   existing PB7 and creates the PB8 invalid marker before checking the PB8
   target. The normal update playbooks check the generation before replacing
   the runtime; the current wrong target therefore fails rather than becoming
   a valid PB8 update. Combined PBGui/PB7/PB8 updates can consequently finish
   their earlier stages and then fail at PB8. Local Update All attempts PB8
   before PB9, so this failure also prevents its PB9 update stage.
2. **P0 — Align VPS Manager status with the installable target.**
   `master/upstream_releases.py` and `vps_manager_service.py` still compare PB8
   with `master` and PB9 with `v9`. Update status, detached-checkout labels,
   version selection and wheel resolution must agree on the same approved
   generation/release target. Otherwise PB8 advertises a v9 update it cannot
   install, and a pinned PB9 installation can remain out of date according to
   a different branch head even immediately after Update PB9.
3. **P0 — Validate managed PB9 live configs before a runtime upgrade.**
   Both shared update playbooks stop managed live bots after installing and
   validating the new runtime, allowing PBRun to restart them. The updater
   does not validate existing instance configs against the target runtime;
   `pb8_live_stop.py` checks config-file presence and exact process ownership.
   Older pre-additive PB9 files can therefore be left unable to restart after
   a successful runtime replacement. Add bounded, isolated target-runtime
   validation before invalidation, replacement or stopping, and report affected
   instances without changing their configs. A source-only validation using
   the old native extension is insufficient. This gate must precede the release
   pin change. Actual installed-config compatibility was not exercised here.
4. **P1 — Expose reviewed migration choices and support old PB9 input.**
   `pb9_config_helper.py::_migrate_v8` calls the official converter with
   `best_effort=True` but exposes no explicit loss-memory span or required
   realized-loss-gate acknowledgement. The release converter requires both
   for an active old loss gate. `check_migration_input` only accepts released
   v8 schemas, so PBGui cannot use the upstream converter for pre-additive
   PB9 configs. Add an explicit preview/review path for these files, including
   override files, scenario patches and optimizer bounds. Preserve originals;
   require new backtests and fresh optimizer runs across the formula change.
   Native validation must remain authoritative. Do not silently acknowledge
   a changed risk policy or reinterpret a checkpoint.
5. **P1 — Qualify additive fields and native contracts against the release.**
   The generic PB9 editor obtains fields from native metadata, so a complete
   editor rewrite is not justified. However, the checked-in Run/Optimize
   metadata fixtures still contain pre-additive `threshold_base_fraction`
   fields. Regenerate them from the reviewed release and test `threshold_base`,
   `retracement_base`, `offset_base` and their slopes throughout defaults,
   bounds, presets, parameter help, overrides, AI proposals and exports.
   Verify result/progress/convergence and prepared-data identity against the
   release; the existing schema label `v9.0.0` alone cannot distinguish the
   old and new formulas. New HSL/realized-loss memory fields already exist in
   PBGui. The upstream `bot_defaults.py` and `schema.py` files are byte-identical
   between the current PBGui pin and the release; this does not prove native
   strategy compatibility because these modules also use native definitions.
6. **P1 — Update PB9 source and immutable cloud worker together.**
   `vast_worker_profiles.py` binds the published worker digest to the old PB9
   source pin, and `vast_pb9.py` rejects a mismatched local source. Merely
   changing `pb9_ref.txt` would leave cloud admission blocked. Build and qualify
   a matching release worker, then change the pin and digest together. The
   existing runner delegates to the native optimizer; the release's
   authoritative GPU behavior does not by itself require a replacement
   optimizer implementation. Verify checkpoint/scoring behavior and retain
   independent CPU finalist validation. Native partial scenario screening still
   exists and must not be confused with the retired CPU-fallback model.
7. **P2 — Complete first-install choices.** `vps-setup.yml` and
   `VPS_RUNTIME_PROFILES` only offer `pb7`, `pb8`, and `pb7_pb8`. Fresh master
   setup also installs PB7/PB8; PB9 is a later maintenance action. Add an
   explicit PB9 setup choice through validation, UI/CLI, bootstrap, wheel
   preparation, persisted profile and service enablement. Existing separate
   PB9 install/update and detected-PB9 bulk-update paths already exist. This
   improves setup convenience; it is not a prerequisite for using the existing
   separate PB9 installation action.

Update the matching English/German setup, VPS and migration guides with the
implementation. Keep automatic updates, navigation/drafts, authenticated request
boundaries, locked atomic persistence, runtime ownership and generation separation.
No application code, browser assets, installed bot files or API serial were
changed for this assessment.

### Verification and limits

- Static impact inventory for `VPSManagerService`: MEDIUM; actual API caller
  and installer/update paths inspected. No application edit was made.
- Public release/tag/branch identities and selected release-pinned upstream
  config, migration and strategy documentation were compared read-only.
- An isolated Git fixture with `master=v9.0.0` reproduced PB8 guard rejection;
  `v8.2.1` was accepted as PB8 and `v9.0.0` as PB9, with fixture HEAD unchanged.
- Existing focused tests produced 134 passing results before the sandboxed
  collector thread-wakeup test stalled. The remaining 99 tests passed in
  5.55 seconds; the isolated collector test passed outside the sandbox in
  0.70 seconds. Thus all 234 selected checks passed across these runs, rather
  than as one uninterrupted run. No full test suite was run.
- Existing installer fixtures still model `master=PB8` and `v9=PB9`; their
  passing results do not qualify the new upstream topology. Add a regression
  with `master=PB9`, a distinct old `v9` head and the explicit v8 release tag.
- Claude independently reviewed the repository using the authenticated native
  client with only Read/Grep/Glob tools, no MCP servers, writes or execution.
  It confirmed the target/status drift and identified the missing managed-live
  config upgrade gate and the blocked Update All sequence. Its upstream
  signature/schema/screening uncertainties were checked separately against
  release-pinned public source: the converter accepts explicit memory/acknowledgement
  options, the schema remains `v9.0.0`, and partial GPU scenario screening remains.
  Claude executed no tests; the test and public-source evidence above comes
  from the primary audit.
- No release-native runtime was installed/executed, no real Master/VPS was
  changed, no browser screenshots were taken and no GPU rental was started.

## Previous implementation audit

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
