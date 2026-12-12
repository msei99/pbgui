# PBGui architecture

## Idle API supervision

The API-owned Vast performance collector samples only provisioning/upload/running/
collection phases and their final transition. On startup it recovers IDs of unfinished
observations once from retained history. Inactive jobs retain at most 4096 state-file
identities; periodic discovery checks file identities without parsing frozen inputs
or accessing performance history. Ready/preparing jobs and previously terminal history
do not trigger sampling. Final write failures retain retry ownership; shutdown clears
all retained identities and joins the collector's existing thread.

Archive retest history has one bounded API-owned packed snapshot with separate
pending/unfinished-cleanup records and immutable known IDs. Every reader checks
the current file identity and expiry. Idle monitoring copies only pending records;
recovery unpacks full history only to persist newly verified evidence. Completion
updates merge back into the full history under the existing reentrant cross-process
transaction. Historical records and native completion/cleanup verification remain
unchanged. Save, expiry and shutdown invalidate every derived view together.

PB8 scheduling and Loop capacity use compact queue status rows. Display rows retain
their complete metadata. Managed PB8/PB9 queues use optional Linux directory and
inode notifications, owned by the started queue index without a watcher thread.
Only already-covered, unchanged inactive evidence may reuse file identities; new
watch enrollment always takes a fresh baseline. File watches cover external hard-link
writes; directory replacement, missing coverage and overflow force full checks.
A full audit every 30 seconds detects mmap/network writes without notifications.
Unavailable watching falls back to per-read file checks, and shutdown releases the
sole descriptor and all bounded watches. Active/process-bearing rows retain fresh
PID checks and dynamic/launch-grace rows retain fresh evidence stamps. Final starts
and destructive actions validate native evidence independently of these display and
scheduling hints. Overlapping display and scheduler readers share one immutable
scan snapshot and decode only their requested view into independent records, without
retaining a timed result cache. PID-free, non-dynamic rows can reuse their static
classification only with the standard classifier and validated file/event evidence;
PID-bearing records and launch-grace state retain live classification. PB9 skips
nonqueued and Loop-owned rows before rereading scheduling policy; each actionable
candidate and final launch admission retain fresh policy checks.
PB9's bounded INI view is display-only:
identity changes invalidate it automatically, and launch admission always reads the
current policy independently. No background task or native job ownership is added.

## Local monitoring and checkpoint verification

Owner-scoped detailed Loop tools and support exports share a bounded decision
diagnostic projection. Only rejection/parser/validator facts, required-page
offsets, request bookkeeping and configured model identity cross this boundary;
unknown nested objects, prompts, output text, configs, secrets and host paths do
not. The support redactor preserves this approved subtree through a second pass.
Selected support collection resolves PB8/PB9 storage without guessing on ID
collisions and reads the same bounded fields from immutable archived snapshots.
Read access introduces no job action, provider call, background owner or mutation.

Native HIP-3 Loop backtests with neither an authored OHLCV source nor an authored
materialized HLCV directory bind the managed Market Data root in their private
native queue snapshot. This uses the same source as Loop shard verification and
avoids PB9's unsupported implicit `xyz:` cache path. Existing user/config/evidence
snapshots, authored sources, offline/archive policies and gap limits stay intact.

PB9 Loop candidate import uses ordered native result batches of at most 32 records,
also bounded by the existing helper request/response byte limits. A helper imports
the selected native reader/loader once and applies the same canonical validation to
every document. Source/schema checks, sparse authored values and separate GUI
metadata remain intact. Holdout/metric eligibility is resolved before batching;
the Loop publishes no candidate cohort until all batches have succeeded. Large
single documents retain the original request path. No helper or validation cache
outlives its operation; cancellation, deadlines, process-group reaping and output
limits remain owned by the existing transport. Final job launch validation is
independent and unchanged.

PB9 Local GPU re-baseline recovery has an owner-scoped, read-only preview and a
digest-bound confirmation. Retained optimizer outputs supply unvalidated proposals,
not new comparison evidence. A cross-process source lock publishes one linked child
per unfinished source round; its recovery phase, cohort and required baseline are
part of the initial atomic manifest. Interrupted link writes recover the existing
child by its immutable request identity. Current source/data are verified before
publication, and the PB9 source commit must match the completed optimizer. Starting
remains explicit. No previous baseline, winner or user-only report is imported as
current evidence; candidate selection waits for a fresh complete comparable baseline.


The VPS monitor's private Unix RPC supports stateless field deltas: the API sends
bounded hashes of its last validated fields, and the daemon sends changed fields
with a digest binding the response to that exact base. Polls are serialized and
generation guarded; boot/schema changes or invalid responses force a full-state
recovery. Older peers retain full snapshots. No per-client history is retained.
Unchanged hydrated fields stay shared within the API, including the daemon's
current log listing; unavailable monitoring falls back to a local scan. Task-log
enumeration uses directory-entry types without per-file stats for regular files.

Checkpoint proposal/ACK/commit validation reuses one detached, validated checkpoint
within each verification call. Every control signature, binding, required replica,
expiry and local trust-anchor check remains independent. This is not a retained
authorization cache; subsequent calls validate their own inputs again.

## Required technology stack

- Application server, AI integrations, installers, update scripts, build helpers and project-owned verification tooling use Python and Python packages. HTTP routes use FastAPI.
- Browser pages use locally served HTML, CSS and Vanilla JavaScript. Do not introduce React, Vue, Angular, TypeScript build pipelines or other frontend frameworks.
- Do not introduce Node.js, npm, npx, Yarn, pnpm, Bun, npm packages or a JavaScript server/worker runtime as a project dependency. This rule applies to the entire project, including development and test tooling, not only AI providers.
- Install compatible Python dependencies in the existing PBGui virtual environment through the versioned requirements files. Do not introduce an additional environment for one provider. Update shared Python packages together when compatibility requires it and verify the affected API, authentication and validation boundaries.
- Existing native dependencies used by Python packages or provider clients remain explicit dependencies: for example, the official Claude Python Agent SDK bundles a native Claude Code client. This does not require Node.js or npm. Native clients must retain the same ownership, credential isolation, tool authorization and deterministic shutdown boundaries.
- Optimizer Suite reuse restores result-owned Training/Holdout provenance and verifies it against the native training scenarios. Individual validation backtests do not define the original training plan. AI save proposals may copy an explicitly identified original run's windows through the native backend while retaining the selected strategy; arbitrary model-authored GUI metadata remains blocked and the copied plan requires the normal user review.

## Existing boundaries

- Automatic PBCluster SSH enforces explicit outbound peer lists at dispatch and again at transport against current membership, including VPS targets and checkpoint coordination. Explicit lists are never widened implicitly. Optional bounded public capability evidence is self-signed with the existing node key and relayed only over permitted connections; PB8/PB9 publication revalidates current membership, key and the original two-minute expiry. A relay cannot renew evidence or authorize an additional SSH route. Unknown/negative support stays fail-closed during mixed-version rollout.

- PB8/PB9 Run share native lifecycle, Cluster transport/reconciliation, instance telemetry, logs and exact stop transport. PB9 operations are signed before any checkpoint and use separate desired-state/tombstone maps. Native config and the private GUI sidecar form a verified complete bundle; publication can roll back before a durable operation exists. Remote destructive actions require a newly validated generation-aware stopped observation; rehydrated cache state cannot authorize them. Existing local PB9 bundles require explicit manifest-bound adoption.

- Cloud GPU/rental limits remain shared, while `pb9_convergence_preferences` owns PB9 stop defaults independently of PB8 settings in `gpu_preferences`. Readers resolve old implicit 512/512 presets without writes; explicit native settings, job inputs and accepted authorizations remain authoritative. New local PB9 launch defaults match the native cloud defaults.
- PB8 and PB9 Optimize share the instance-owned `api/optimize_engine.py` and one Vanilla JS page. Generation profiles isolate paths, caches, locks, controllers and process identities; the PB8 module remains a compatibility facade. The native adapter validates authored PB9 configs without flattening inheritance. Temporary editor projections never become execution inputs. Resume identity uses native effective policy, including coin overrides, independently of resource allocation.
- Native optimizers reverify clean source/schema, Rust identity and immutable launch hashes, then run with isolated Python and a cleared environment. PBGui candle files stay referenced in place. Local native Backtest and Optimize run in the configured bot checkout, sharing its persistent candle store, coverage catalog, listing metadata and prepared caches. Disposable Readiness helpers inspect that same store read-only while keeping any lookup metadata writes temporary. API shutdown drains owned preparation and leaves detached optimizers alive.
- Vast account, job, pool, transfer, calibration and performance-history code is shared. Explicit runtime ownership and an immutable native worker digest gate PB9 publication/rental; a locally built candidate is not a published image. Unknown schemas cannot select PB8. No GPU rental or remote deployment occurs implicitly. Retained native performance comparisons remain readable after job cleanup and cannot operate on PB8 jobs.
- Vast inception preparation uses the selected PB8/PB9 source and interpreter with its existing native resolver in an isolated temporary cache. Missing or incomplete first builds resolve before publication; unversioned contents are never promoted as evidence. Cooperating PBGui readers/writers lock cache transactions, re-read and merge verified additions after network resolution, and publish version last. Native bot writers do not participate in that advisory lock. Malformed/incompatible metadata remains an error; no rental starts on unresolved market identities.
- Optional PB8 workload labels inspect bounded, contained, already-prepared snapshot metadata without normalizing through a bot helper. This reader never supplies an execution or editable configuration; unknown schemas and unresolved selections remain unknown. PB9 retains its source-owned native estimator. History deletion can release an unstarted job's stale lease reference only when its exact worker is terminal, its rental deletion is verified and it owns no active job; display and locked batch persistence share that predicate.
- Vast performance history reads frozen PB9 metadata through the shared config gateway with no-follow directory/file checks, a bounded strict JSON parser and verification against the input manifest's exact config checksum. It never imports or validates against the current native PB9 runtime, migrates historical values or supplies these metadata documents to execution. Historical sampling therefore remains available after schema/runtime changes and does not start config helpers. PB9 execution and the separate optional native workload estimator retain their native validation paths.
- The PB9 source/worker pin follows official Passivbot `v9.0.0` schema at merge `bb93d8d`, including PR #2440 (optional BTC references for USD-only runs). PB9 Versions may explicitly select another official local version; host-owned choices survive normal updates. Current workers use clean official Passivbot sources and a matching rebuilt Rust wheel; the earlier Python preparation overlay remains historical only. Existing rentals keep their original immutable image/revision pair, and calibration evidence remains image-bound.
- Native Loop fingerprints consume each already-applied PB9 data plan independently, clearing retained scenario definitions only in the disposable shard-planning projection. PB8 does not replay native overrides. Only this native fingerprint caller permits absent BTC references when the native collateral ratio is zero; traded BTC, required collateral references and trading history remain mandatory, and available optional references stay content-bound. Other shard-export callers retain the strict reference default. Admission failures expose fixed planning stages and classified issues, never arbitrary exception/config text; launch comparison, explicit recovery and existing deadlines remain unchanged.

- FastAPI serves the existing Vanilla JS frontend; JavaScript executes in the browser.
- PB8 result discovery and warm summary verification use bounded API-owned,
  isolated stdlib reader processes. Fingerprints and cache-row decoding are
  shared with the normal result index; incomplete cache pages fall back to its
  existing builder. Readers receive only approved paths and version metadata,
  use a cleared environment and are reaped on timeout/shutdown. Native jobs are
  independent. Pagination snapshots remain owner/root/filter-bound, expire after
  60 idle seconds and retain fixed entry/path limits. Large tables update in
  batches and preserve unchanged result panels instead of redrawing them for
  every network page; only transient read failures receive bounded retries.
- PB9 Backtest lists reuse the same contained, symlink-skipping directory scan
  and build at most 20 cold summaries / 32 MiB of compressed equity artifacts per
  page (one larger artifact may occupy a page alone). Warm pages retain their
  normal size. Existing cursor readers
  automatically load the remaining pages. Native summary cache validity uses
  source fingerprints and explicit summary/envelope revisions, independent of
  the PBGui release number. Bump the projection revision whenever its meaning
  changes; curve validation and summary formulas remain shared with archives.
- Concurrent PB8 backtest queue readers share only the same in-flight validated scan per root. Each caller receives its own result objects; subsequent scans immediately revalidate files, PID identity and status. The producer removes its bounded registry entry on success or failure, and waiters create no separate background jobs or persistent snapshot cache.
- Local Passivbot source checkouts and their Python environments live outside the PBGui repository, alongside the existing PB7/PB8 installations. The local PB9 installation uses `/home/mani/software/pb9` and `/home/mani/software/venv_pb9`; PBGui selects them through `main.pb9dir` and `main.pb9venv`. PBGui-managed configurations and job workspaces remain in its own data roots.
- PB7/PB8/PB9 bot code and external provider implementations remain separate from PBGui. Do not modify their implementation or deploy changes to remote hosts without the required authorization.
- No package installation or update runs implicitly during an AI request, login or API startup. Dependency changes belong to the existing installation/update workflow.
- AI Loop strategy experiments cannot change worker execution settings. The reviewed `optimize.gpu` block, CPU allocation and legacy population alias are immutable provider-independent inputs, including Auto/null values. Only PBGui/worker hardware selection and explicitly reviewed user changes own runtime tuning; continuations inherit these settings from the source run, not its AI-generated optimizer variants.
- Normal AI-requested Vast optimizers use the native shared-worker preparation, GPU sizing, rental and cleanup path with a durable single-job authorization. Review binds the source config, credential generation, saved rental limits and per-job convergence settings. Prepared jobs and workers cannot claim work outside that authorization; replay recovers the same input/worker identities. An explicit single-job approval is independent of an already paused shared queue and does not resume unrelated jobs. A persisted pause generation binds review, rental preflight and dispatch; later Pause/End commands retain precedence, including when the queue was already paused. Legacy authorizations retain their original pause behavior. This does not create an AI Loop or change global Auto rent/convergence settings. Local optimizer queue tools require an explicit local target. Manual row/detail Start uses the same native single-job authorization without an AI conversation: private bounded user-bound reviews freeze the existing input and cost/control snapshot, and deterministic worker identities make confirmation retries idempotent. An unpaid reservation must still own its exact input before it can resume.
- Loop display snapshots and configuration comparisons use at most two API-owned spawned Python workers, admitting at most eight concurrent requests. Owner checks, archive integrity and the existing display projection remain mandatory; these readers do not start controllers, call AI providers or modify runs. The API coalesces overlapping reads, bounds admission/cache state and joins its report workers at shutdown without stopping independent native jobs.
- PB9 training comparison Gain uses those same owned reader processes in batches
  of at most four completed jobs. The browser loads these display-only equity
  factors automatically, rejects stale navigation responses and keeps sorting
  intact. The endpoint never augments stored training observations or AI inputs.

- Versioned Vast research Loops consume owned native exact CPU training artifacts after condition, window, completion/liquidation and hard-limit checks. Five distinct qualified configs become durable completed evidence checkpoints without a local native process or training-budget charge. The next optimizer takes priority over user-only Holdout/Full Time Range reports. Missing or unverifiable proof gets three import attempts, with waits of 10 and 20 seconds, then a round-local fallback to at most five independent CPU checks within the original allowance. Without candidate configs, the existing local diagnostic recovery applies. The next round attempts native reuse again; local GPU/CPU and legacy paths retain independent validation. This creates no new background task ownership and does not modify PB8 workers.

## AI optimizer research invariants — mandatory

New PB8 and PB9 Local GPU/Vast Loops use the versioned optimizer-research
contract. Research recommendations and the best bot are separate persisted
outputs. Native PB9 experiment identity and boundary diagnosis use effective
Global/Portfolio/active-side bounds, sparse inheritance, fixed pins, strategy
and controller activation; inactive or shadowed changes cannot authorize repeats.
PB9 retains independent local CPU training qualification for both GPU and Vast:
the PB8 worker's exact-artifact reuse protocol cannot establish native PB9 proof.
Existing runs retain their saved contract, including explicit re-baseline children;
new research children do not manufacture measured trials from historical proposals.

Training decisions take priority over user-only report preparation. Research
select/evaluate transitions must not await starting Holdout/Full Time Range
jobs; schedule these during the next active optimizer or terminal collection.
A queued optimizer keeps priority even when Vast temporarily reports no free
slot: collect existing user reports without planning, preparing, starting or
stopping them. During active research training, rotate one report per controller
pass so reporting cannot monopolize launch/proxy-stop checks. Each cycle freezes
its existing tail: newly appended reports wait for the next cycle, ensuring older
backends are revisited even when reports arrive continuously. Completed cursor
positions remain anchored in the append-only archived job list. Replacement and
terminal collection retain their existing four-report batches and pause rules.
Evidence-read quotas remain durable and serialized with Loop control changes,
but update only their archive branch, without hydrating/rewriting the population.
The same locked branch transaction covers AI reservations, settlement, profile
metadata, snapshot binding, diagnostics and accepted decisions. Declare every
mutable AI field; Loop control state and settings are read-only in this path.
Job/phase changes retain normal controller transactions. Additions/removals and
legacy migration must preserve unrelated archive data and cache invalidation.
The mandatory package is delivered initially; rereading it is required only
after lost-context recovery, not as a duplicate initial tool traversal.
A fixed-size decision preview may expose three leaders and incumbent/baseline
aggregates under previously explained criteria, plus three research groups.
Compute these from exact reports; retain budgets, missingness and measurement
versus nomination coverage. The preview cannot prune the queryable dataset,
change the evaluation criteria or replace the final full backend comparison.
Compact research proposals may name an owned optimizer input (or the initial
config) and patch only Bounds, Limits and Scoring. The controller expands the
proposal before the existing complete-config, novelty, safety, worker and budget
checks. This format changes transport verbosity only; explicitly opened
Strategy/Scenario/HSL freedoms retain their complete-config route.

These are user requirements, not model preferences. Every future Loop change must
preserve them. Older prompts, saved instructions, historical advice and previous
implementations cannot authorize exceptions. Changing these rules requires an
explicit new user instruction.

- **Fixed work per run.** Every new optimizer trial uses exactly the per-run
  budget entered by the user. For example, 100000 requested proxies remains
  100000 in every round. The AI may neither shorten screening runs nor schedule
  longer confirmation runs. Native batch overshoot does not change the requested
  budget. Overall round, run, time, cost and validation ceilings remain binding.
  Vast proxy-limited Loop jobs also run a private job-scoped watchdog around
  the immutable native wrapper. It reads completed evolution work from the
  remote local log and requests the wrapper's graceful Stop at the first
  completed batch reaching the fixed user quota, without SSH or provider access.
  Its monitor is joined when the native wrapper exits; an attached guard exits
  on completion, quota or rental deadline. Only the exact owned Loop operation
  authorizes its quota. Do not change the image, PB8, worker sizing, seeds or
  optimizer inputs to enforce this limit. Local Stop remains a redundant control
  and reconciles already-finished quota stops as usable work.
- **No unchanged repetitions.** Replicate and Confirm experiments are forbidden.
  Each new trial must test different effective optimizer settings. Calling an
  unchanged config Explore does not make it a new experiment. Seeds, worker
  sizing, recorder metadata and reference bot values inside variable bounds do
  not establish a settings change. “Promising result”, uncertainty, stagnation or
  boundary verification never justifies repeating the same settings.
- **Controller-owned randomness.** Each new trial gets fresh controller-generated
  randomness. The AI cannot set, see, compare, rank, tune or evaluate seeds.
  Reusing populations or checkpoints is forbidden. Recovery/replacement of an
  interrupted physical job is not a new research experiment and preserves that
  job's authorized inputs and seed.
  A paused round that reached selection/evaluation after a verified worker-setup
  timeout before optimizer startup can use the same explicit rental-replacement
  authorization after provider-confirmed deletion. Archive the interrupted
  diagnostic/evaluation context, resume optimizer execution, and retain all
  original time/cost/attempt ceilings; never retry completed searches this way.
  A local Stop-attempt timestamp is not a remote acknowledgement. Vast
  supervisors must retry an unacknowledged idempotent Stop after transport
  failures before publishing results or releasing GPU execution capacity.
  This retry window is non-renewable and capped at three minutes from the
  original Stop intent, including provider/SSH bootstrap failures and restarts.
  Thereafter expose Stop not confirmed, retain nonterminal occupied capacity
  and probe status at most every 30 seconds. Delivery acknowledgement alone
  does not prove process exit: no partial-publication fallback may free capacity
  without native completion evidence. Existing explicit End rental remains
  available; retry expiry itself never authorizes destruction or replacement.
  After acknowledged delivery and a 60-second exit wait, publish a bounded
  verified partial snapshot independently of execution completion. Keep the job
  nonterminal/occupied and display Stop acknowledged; waiting for exit. Partial
  publication uses its own persisted one-shot allowance and cannot set the final
  Stop-completion marker. A later native exit gets bounded full collection and
  replaces partial results before normal GPU release.
  Polling writes must replace only their declared Jobs/Observer branches under
  the same owner-checked cross-process lock. Never hydrate or rewrite unrelated
  populations, history or AI ledgers for a status update. Control metadata is
  read-only to these callbacks; terminal report completion refreshes the pending
  target inventory before publishing its manifest.
  Bounds patches accept nested objects or dotted parameter paths, but always
  update the native nested bounds tree. Reject duplicate/overlapping paths before
  creating a job; a dotted shadow key must never satisfy a boundary gate and then
  disappear during PB8 preparation. Full variants obey the same canonical form.
  Active optimizer polling and user-report reconciliation exclude the previous
  candidate population from hydration. Selection/evaluation always retain full
  evidence; a concurrent phase change forces a full reread. Partial views must
  never populate the full-snapshot cache or be written as complete snapshots.
  Research evaluation may summarize parameter regions from distinct qualified
  native CPU nominations under the unchanged CPU criterion: bounded source/row
  previews, fixed histogram bins, explicit cohort/actual-work coverage, cutoff
  ties and the incumbent value. Exclude overrides, proxy/observer measurements
  and RNG/worker controls. Associations are descriptive, never causal proof or
  permission to bypass boundary gates, user limits, or fresh-population policy.
  During training, allow at most one additional started-report reconciliation
  per controller pass, on its own bounded fair cycle. It must never prepare,
  launch or stop a backend. Keep foreground launch/quota/decision priority.
  Use the native runner completion timestamp for report duration, rather than
  the later time the Loop collected its result.
  The inventory scheduler owns one independently registered report task per
  Loop, with its own cross-process claim. Slow report work must not retain the
  foreground controller claim or prevent proxy polling. Read fresh controls
  before each pass, coalesce repeated schedules, join owned operations at API
  shutdown, and exclude both claims before deleting a run. Native simulations
  survive controller/API shutdown.
  Once terminal native cleanup is complete, inventory schedules only report
  tasks for pending reports. Never repeat native cleanup or full decision-state
  hydration because a user-only report remains pending.
  Terminal pending-report metadata recomputes the complete report-target
  inventory while excluding the unrelated prior optimizer population.
  Frozen per-job native observations and candidate documents may use the
  existing verified JSON-object encoding within its size limit. Larger
  documents retain chunked tree encoding, and old tree-encoded archives remain
  readable. Candidate collections keep their bounded list/paging structure,
  with the same encoding for each candidate document. Status writes must not traverse thousands of immutable metric
  nodes merely to preserve a completed CPU proof.
  Native launch authorization reads only current control fields and, for
  reports, exact observer bindings. Backend launch/preparation reads only its
  declared control/settings/fingerprint/replacement fields, excluding job
  history and populations, and never builds a full-snapshot cache while holding the Loop
  transaction lock. Preserve owner, pause/stop, deadline and replacement checks.
- **Immutable GPU/performance settings.** The AI cannot change any value in the
  entire `optimize.gpu` block (including population size), `optimize.n_cpus` or
  the legacy `optimize.population_size` alias. Auto/null values are protected
  too. Only explicitly reviewed user changes and PBGui/worker hardware sizing
  own these settings. Enforce this in the model schema and backend validation;
  continuations inherit the user's reviewed settings, never AI-tuned workers.
- **Backend enforcement.** Validate these rules when accepting model decisions
  and creating optimizer jobs, for every provider and for new decisions in
  existing research Loops. Prompt wording alone is insufficient. Preserve
  historical results for reading; do not rewrite or cancel running jobs merely
  to migrate policy. Regression tests must reject Replicate, Confirm, fractional
  budgets and unchanged configs relabelled Explore.
- **Actual exploration and explicit exceptions.** Bounds, Limits and Scoring are
  the regular AI search controls. Other changes count only when the user has
  explicitly opened that freedom in the reviewed Loop settings: for example,
  `strategy_enabled` permits a supported strategy change; a closed strategy must
  remain fixed. Respect equivalent explicit scenario/HSL permissions. Never
  invent an exception from a model rationale. These permissions cannot override
  the fixed budget, seed ownership or immutable GPU/performance settings.
  Cosmetic edits and inactive-parameter changes are not new experiments.
  Address boundary pressure
  without violating user risk limits or requiring an unchanged verification run.
  The Loop recommends settings from fixed-budget trials; the user performs the
  later deep search separately.
- **Successful reference and coherent follow-ups.** Research planning defaults to the
  best measured qualified trial at the fixed user budget under the existing ordered
  research criteria, never automatically to the latest attempt. Expose four recent
  comparisons and uncertainty; unavailable/unsafe/unverified/under-budget results
  cannot define the reference. Bounds diagnosis uses that same executed reference.
  Reject further bounds-only widening that carries all changes of a worse descendant;
  allow rebasing with novel settings and explicitly opened Strategy/Scenario/HSL
  alternatives. Answer every pressure endpoint with an honest adjustment or
  explained retention. `batch_recommended` is a possible coherent experiment,
  never mandatory; compatibility field `batch_required` is always false. Neither
  stagnation nor another adjusted endpoint may force expansion of any parameter
  over user intent, including requirements expressed only in goal text. Keep
  independent hard config/metric validation and effective experiment novelty.
  Initial ranges do not become hard limits merely because they are initial.
  Retain protected user ceilings, deliberate zero lower edges and reached positive step
  floors. If a positive quantized lower edge cannot move 10% of the width without
  crossing zero, diagnose the move toward its positive step floor instead.
  Resolve hard exposure ceilings through the same reviewed-Template/typed-goal
  policy as config admission. Cap outward movement at the remaining safe range;
  endpoints at that ceiling (including admission's float tolerance) are protected
  and may be retained. Do not suggest an expansion above the cap.
  Previously measured comparable outward tests may justify retention, without
  asserting causal harm or robust superiority. After three measured trials with
  unchanged scoring and two without improvement, require a genuinely different
  supported scoring; Pareto objective reordering does not qualify. All gates are
  provider-independent and preserve fixed work, random-seed ownership and workers.
  Rebuild obsolete decision snapshots before dispatch; never rewrite historical
  results or start another experiment to migrate policy.
- **Honest evidence.** Keep native population qualification, retained nomination
  coverage and missing metric coverage distinct. Retaining five of 248 fully
  measured candidates is not 98% missing measurement evidence and cannot justify
  an unchanged repeat. Holdout and Full Time Range remain user-only and excluded
  from AI decisions and learned evidence.

## Verification and change analysis

Project tests are Python. Browser behavior and Vanilla JS assertions execute in
an isolated native Chromium browser controlled directly by Python over CDP.
`tests/browser_driver.py` uses the Python `websockets` package; no automation
server, Node driver or package manager is required. Test browser profiles are
temporary and all unhandled page requests are blocked. Browser installation is
explicit; tests never download a driver or reuse the user's profile.

`tools/code_impact.py` inventories Python definitions, possible callers and
imports without importing application modules. It reports dynamic-call limits
explicitly. Browser JavaScript and callback relationships still require source
review and focused behavioral checks. There is no project-owned JavaScript code
indexer or generated index bootstrap.

See the [Node/npm removal audit](node_dependency_audit.md) and
[browser test setup](../tests/README.md).

- OHLCV AI Python analysis uses a trusted read-only broker for explicitly selected locally mapped markets and UTC minute ranges. It freezes numeric candles, explicit coverage gaps and optional sanitized PB8 config into the approved input; untrusted Python receives stdin only under the existing Landlock/Seccomp runtime, without Bubblewrap or AppArmor setup. No directory-wide mounts, implicit downloads, gap interpolation or silent sampling. Bounded requests split by coin/time while preserving calculation warmup.

Standalone native Vast jobs may receive an authenticated, compare-and-set user edit of their controller-owned convergence policy while uploading/running, before any stop/cleanup request. This is a durable runtime override; frozen optimizer inputs, single-job rental intent, research budgets and shared preferences are unchanged. A changed policy resets observation history and establishes its baseline on the next verified exact snapshot. Policy edits and both archive/live-point observers share the per-job cross-process convergence lock, so stale observations cannot restore history or request a stop from a superseded policy. No new task, process or remote command is introduced.


## Central PB7 and PB8 wheels

Linux x86_64 PB7 and PB8 master and VPS updates use `pb8_wheels.py` through the native
Ansible workflow. The controlling PBGui master resolves the normal PB8 update from
the official upstream `master` ref. A branch switch uses the commit explicitly
selected in the authenticated UI or resolves the selected branch on the controller.
The target must confirm the same commit before any runtime change. The controller
fetches that commit and creates the source archive locally; it never builds an
archive or commit chosen by a target host. A user-selected fork revision executes
its build code as the controlling PBGui user. The wheels are built
natively on that master, which can itself be a remote master. Docker is not
used. New builds require Python 3.12, Rust/Cargo 1.90.0, a C compiler and several
GiB of temporary space on that master. An isolated temporary Python environment
uses pinned build tools, private Cargo/home/temp directories and baseline x86-64
code generation. This is directory/environment isolation, not a security sandbox;
building executes the verified PB7 or PB8 revision as the PBGui user. Child process groups
are terminated on failure, timeout or interruption.

Auditwheel checks and repairs both wheels against the target's glibc baseline;
newer system-library symbols cause preparation to fail rather than relabeling an
incompatible binary. Supported targets initially require Linux x86_64, Python 3.12
and glibc >= 2.28. Other targets fail before runtime changes.
Per-source/archive/toolchain cache entries have cross-process build locks and atomic
publication. Only four completed entries are retained. Each deployment gets its
own verified artifact copy so eviction cannot invalidate an active transfer.
Ansible owns private per-run master/runner staging and force-handler cleanup.
No build starts at API startup or outside an explicitly requested update.

Target masters receive the checked bundle in their own PBGui cache. Subsequent
updates from that master can reuse it without a compiler or a second build when
the immutable Git archive and target Python/architecture/glibc are compatible.
The manifest binds the source archive hash as well as the commit and binaries.
A different source revision or an older incompatible target needs a new build;
an existing newer wheel is never passed off as compatible. Full master targets
select their full/optional GPU extras from the verified source before downloading
binary dependencies; live VPS targets retain the minimal live dependency set.

The complete Python wheel, canonical Rust wheel, Cargo.lock, commit, Rust source
fingerprint and binary checksums travel together. Preparation, transfer checks,
binary-only dependency download and unpacked disk-capacity checks happen before
the failed-update guard or checkout. Target hosts install offline from that stage;
there is no Cargo/toolchain install or source-build fallback. The loaded canonical
extension must match the manifest's binary hash and the actual checkout's source
fingerprint before its stamp and wheel receipt are written. A source install without
a matching receipt appears as a wheel update in VPS Manager. Only VPS runners remove
their PB7/PB8 Rust build targets and unused account Rust/Cargo tools after every
installed runtime has a verified wheel receipt. An unrelated toolchain or Cargo
binary prevents shared-tool removal; masters retain build tools. VPS updates require explicit user
permission; implementing or releasing this workflow does not authorize rollout.

## Coherent PB9 cloud convergence

PB9 cloud stagnation derives its candidate counter and feasible objective front together from a bounded, append-only completed MessagePack record prefix. The self-contained reader executes through the existing authenticated worker connection; only objectives and their bound counter return, with no new worker image or persistent remote service. Partial result archives and live telemetry remain display/publication inputs, not independent stop evidence. Scans have bounded decoding, front size and wall time, close descriptors deterministically, and fail closed while retaining the last trusted baseline. Baselines from the old loose-counter protocol reset once on valid new evidence; accepted stops remain durable. PB8 keeps its existing protocol.
