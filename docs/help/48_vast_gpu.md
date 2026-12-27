# Vast.ai GPU queue

PB8 and PB9 save rental hours separately. Budget and GPU requirements remain shared. Check the duration on each page before starting a rental.

**GPU Performance Comparison** opens above the GPU cards when multiple PB9 rentals are active. Sort by a heading, choose **Columns** or mark a reference with the star to compare speed, hourly price and candidates per dollar. Rankings require matching verified inputs and worker versions. **Performance History** compares filtered runs on the current page. Older records may lack block data.

Under **Columns**, **Power Limit** compares the configured wattage with the NVIDIA desktop reference for RTX 3060, 3090, 4060 Ti, 5060 Ti and 5080. An asterisk marks a board default used instead. **Power Limit %** shows a power budget, not relative speed. Green means at least 100%, amber 85–99.9%, red below 85%. **Average Power**, **Peak Power**, **GPU Clock** and **Memory Clock** use available optimization samples. **Temperature** is the latest reading. **Throttling** retains power and thermal limits observed by the driver during the run. Short events between samples can be missed. A dash means unavailable. Supervisors started before this update only supply power data from the time recording starts. These columns do not affect rentals.

**Avg/min** uses finished candidates and their combined block time. **Last/min** covers the latest completed block. **Batch** is the latest replay size. Hover over a history bar or focus it to inspect a block.

New PB9 rentals use official Passivbot `ec674b995` with upstream CUDA tuning and pymoo 0.6.2. Select **Recommended** in PB9 Versions to match this worker.

You can also prepare jobs locally with `282b0a2d8` (PR #2561). The worker still uses its official coin-age data. Bybit results for DYDX, SHIB1000 and VET may differ from local runs when a minimum coin age applies.

The current PB9 cloud worker can adjust automatic CUDA batches in **max** mode after one full warm replay of at least three seconds when the optimizer can expand its cohorts. Growth doubles below 4,096 and adds up to 2,048 thereafter. If 8,192 fails to improve on 6,144 by at least 3%, PB9 can try 7,168 after cooldown. Manual batches and existing rentals keep their respective settings.

The workload groups share column widths and scroll together. Rankings and reference differences stay within each group.

**Valid / checked** counts completed evaluations that passed all configured PB9 limits without liquidation, including repeated results and those outside the Pareto front. The second number is the total in the same verified snapshot. It can lag behind **Completed**. A zero means no matches in those records. A dash means no verified count is available yet.

**Last PB9 event** shows the latest auto-tuning entry across scenarios. **Trial** tests a size, **Accepted** adopts it and **Retained** keeps the previous size. PB9 may continue tuning after any decision. Before the first entry you see the last reported replay and its progress or the latest finished generation. The percentage covers one replay. A dash means no event was recorded.

**Variation %** is PBGui’s largest absolute percentage deviation from the mean throughput of the last three completed blocks. All three must match the current batch size, otherwise the value is unavailable. Low variation does not imply tuning has finished. **Stalled** beside a GPU flags an offline rental or five minutes without progress.

**USD/1k** estimates compute cost per 1,000 candidates at the measured speed. **Effective USD/1k** includes estimated setup, upload, idle time and transfers. **Billed USD** shows the last available charge for the whole instance and may include other jobs.

An older failed start can leave prepared input in Queue without valid automatic-start consent. **Start approval required** distinguishes this from an authorized capacity wait. The AI uses `list_vast_optimizer_jobs` to find complete job IDs and reports `approval.state`, `approval.automatic_start` and whether the prepared job can be reused. A failed start journal is shown only to its owner. Ask for a new review with `existing_job_id` to reuse that exact ready, unpaid input; approval rechecks its frozen input, saved source, account and limits before dispatch. Reading this status never repairs or starts a job.

AI-approved optimizer starts wait durably for a free GPU slot when **Max rentals** is reached, including while another rental is being created or cleaned up. With two occupied slots and a limit of two, approving DD40 queues it without renting a third GPU. PBGui first tries to reuse a compatible GPU after its previous job finishes and final results are collected. The successor receives its own full approved time and budget allowance, starting at handover, after the independent guard confirms the new deadline. Previous costs remain attributed to the previous job. An uncertain confirmation shows **Preparing same-GPU handover** and retains one reservation across restarts; it cannot create another rental. Without a reusable GPU, the job starts after a slot is verifiably released, even with Auto rent disabled or the shared queue already paused when reviewed. Waiting uses no rental budget or runtime; the reviewed limits begin at rental acceptance or same-GPU handover. API restarts and repeated approval do not create another job or rental. A later Pause/End, stopped job, changed rental settings or changed account blocks the waiting approval; review a new start rather than assuming it will continue.

Queue badges and AI job tools distinguish **Waiting for GPU slot**, **Waiting for GPU offer**, **Preparing same-GPU handover**, **Setting up GPU rental**, **Uploading optimizer input**, **Optimizer running**, and **Start blocked**. A rental receipt is not proof that optimization is running. The AI preview shows the current occupied-slot count, effective maximum and automatic waiting policy; capacity is checked again when a rental is admitted. A blocked start includes its reason and does not retry a permanent input/authorization failure.

PB9 stagnation checks read the native result stream incrementally. A private checkpoint preserves the exact completed-record count and its matching Pareto front across polls and local supervisor restarts. If the checker must catch up with a large file, it reports the checked bytes and suspends automatic stopping until caught up. Incomplete records do not count; replacing or truncating the source starts a fresh monitoring baseline. Budget and rental deadlines still apply.

Before preparing cloud input, PBGui automatically refreshes missing or expired public exchange-market snapshots using credential-free, bounded HTTP clients. Concurrent preparations share the per-exchange CoinData lock and reuse a successful fetch. Fresh snapshots remain local reads; failures preserve the old file, briefly throttle retries and block rental. The 24-hour freshness limit remains enforced. Status/display reads do not fetch markets, and an expired snapshot already frozen into a prepared job still requires fresh input rather than silently changing its reviewed bundle.

Performance sampling runs only while a job is provisioning, uploading, running or
collecting results, followed by one final observation. Waiting/prepared jobs and
completed history do not trigger repeated manifest/config parsing or history writes.
Without active jobs, only a lightweight local state-file identity check remains so
new activity is detected automatically. Unfinished observations are recovered after
an API restart; existing historical results remain available.

**Delete Selected** can remove waiting jobs whose old GPU rental has been confirmed deleted. Active jobs, unfinished rental cleanup and unknown lease ownership remain protected; an unsafe item blocks the whole batch. Deleting queue history does not stop a rental.

PB8 workload labels read frozen snapshot metadata without starting or validating through the PB8 helper. Historical inputs therefore do not need migration merely to display this optional estimate. Unsupported schemas or unresolved fields show **—**.

## When a Vast host goes offline

In **Rental & Automation**, set **If host goes offline** and the timeout (5–1,440 minutes, initially 15). Saving affects future ordinary queue rentals. Existing rentals keep their policy. Calibration and AI Loops use separate controls.

- **Wait until deadline** is the default. PBGui monitors the same instance and reconnects if it returns.
- **Stop & collect** ends the rental after the timeout. Only the last local snapshot is available while the machine is offline. Work since that backup may be lost.
- **Replace & restart** requires **Auto rent & start**. After the timeout PBGui excludes that machine for 24 hours. After Vast confirms deletion twice, PBGui can start one replacement for the same job with the remaining budget and original deadline. Manual reservations stop instead. A paused queue, changed authorization, missing billing data or insufficient time or budget prevents a new rental.

**Slow first upload:** On new managed rentals, **Replace & restart** also checks the first rsync transfer after payload data begins. Both consecutive one-minute intervals must stay below 128 KiB/s, with at least 16 MiB left and at least 15 minutes of estimated upload time left at that speed. This check is independent of the offline timeout. It excludes the machine for 24 hours and shares the single replacement allowance, budget and deadline with offline recovery. If the replacement is also too slow, PBGui ends that rental without renting a third GPU. Wait, Stop & collect, manual reservations, reused GPUs, calibration and AI Loops are unaffected.

For PB9 Suite runs, use the same approved and ignored coins on Long and Short, even when one side is disabled. To trade Long only, keep Short disabled and match its lists to Long. PBGui checks these lists before renting and uploading, including when selecting individual scenarios.

**Upload recovery.** API restarts leave the active upload supervisor running. After a temporary SSH failure PBGui can retry through the Vast relay with the same pinned host key. During file transfer, three minutes without rsync progress trigger recovery. The progress bar includes complete files already on the GPU and counts each distinct file once. The bar shows metadata submission until input progress is available. Resending metadata keeps the existing input progress visible. The last position remains visible until the cache is checked again.

When switching GPUs, PBGui reuses the verified local files and archive. Only new PB9 Pareto starting configurations require repacking. The replacement GPU still needs any files missing from its cache.

A fresh provider status of **offline** starts the timer. A failed SSH connection alone cannot trigger cleanup. The log warns after five minutes and shows the latest backup. The original deadline still applies. The provider's reported charges can lag, so the budget remains an estimate.

PB9 uses the saved Pareto front as starting candidates when available. PB8 and jobs without a saved front restart from the original input. This starts a new optimization and keeps the previous results separate.

## Collect Pareto

A completed publication is also loaded automatically when returning from a hidden browser tab. The selected Results/Paretos context is retained, even without active local optimizer runs; no browser reload or repeated Collect is needed.

Open **PBv8 → Optimize → Queue → Open log**. **Collect Pareto**, next to **Stop & collect**, publishes the current immutable Pareto snapshot without stopping the optimizer, requesting rental cleanup or running convergence/finalization. Repeated collection updates the same result. Results and Pareto Explorer update automatically; the selected job and page context stay in place. Stop remains available during collection.

Remote collection requires the current run supervisor's snapshot-transaction support and an already verified worker connection. An outdated supervisor must be restarted explicitly through the existing supervisor controls; Collect never restarts it. Stop/final collection takes priority. The 1 GiB partial archive limit includes the new archive. For an existing PB9 front, manual collection uses the same verified file comparison as automatic collection. Rental deadlines, the final collection reserve, budgets and idle cleanup still apply. Collect is not a rental keep-alive. Missing Pareto data or unavailable instances retain the previous published result. A browser timeout leaves the outcome unconfirmed; job status continues updating automatically, without repeating the POST.

When Collect is unavailable, its reason appears beside the log actions, including the instruction to restart an outdated run supervisor. Successful collection explicitly updates the current Results/Paretos view after publication, even if a job update arrived during import. Snapshot locks retain their shared identity through symlinked ancestors such as `data`. Existing job-store and credential path checks still apply: the store root itself must be a regular directory or be configured using its canonical path. Lock-file symlinks and directory changes during collection are rejected.

Verified final data can be published locally after the rental has ended, without contacting Vast. Collect does not decide the execution outcome. If finalization remains pending, **Retry result import** stays available even after the complete result has been published. It performs the normal local finalization; completed terminal outcomes are not offered an unnecessary retry.

Waiting for local job metadata uses the same collection time limit and shutdown cancellation. Before publication, interruption preserves the previous result. Once publication commits, its matching job metadata is completed before the request finishes.

## Verified host exclusions in AI Chat

Unreadable local host metadata or damaged execution evidence is reported as a failure or unconfirmed outcome. It never proves a successful block and never authorizes another write. The read-only outcome lookup validates the receipt against the reviewed job, lease, machine, Boolean and revision before reporting historical success.

Open the relevant cloud log with **Open log** under **PBv8 → Optimize → Queue**, expand **Rental & Hardware**, and explicitly ask the AI drawer to block that job's machine. Review the proposal's job, lease, Machine ID and intended Boolean before **Approve**. A host exclusion prevents future rentals on the physical machine, including new offer IDs; the current rental and optimizer keep running. Repeating an explicit block never unblocks it. Unblocking requires an explicit unblock request and its own proposal.

The assistant reads persisted exclusions locally before and after approval. Its historical execution result and revision are separate from the latest policy, which can change after another human decision. Conflicting or missing local job/lease/machine metadata prevents the action; legacy rentals without a saved Machine ID require the human controls. Generic assistant clicks on **Block host** / **Unblock host** are disabled; human clicks, **Prefer host** and **Mark working** remain available. Host controls update automatically. After a transport error, read status and exclusions instead of repeating a mutation. Verify the persistent list in **Hosts** before considering a replacement; verification itself never rents a GPU.

When exclusions change through the assistant or background polling, offers from the blocked machine disappear automatically, including every offer ID for that machine. Delayed preview responses cannot restore them. An eligible selected offer and unsaved filters stay intact; an excluded selection is cleared with an explanation. After a lost approval response, the drawer reads the same owned proposal without replaying approval. The assistant can verify it using the read-only `get_vast_host_action_status` capability; its historical outcome and current exclusion are separate.

## Replace GPU for an AI Loop

An unavailable optional optimizer diagnostic log cannot override a verified execution failure. Exit code 1 remains `failed` with its exit-code error, including during Stop and local publication recovery. If the log cannot be read, the error explains this; separate publication problems still use the recoverable collection error.

Replacement freezes the manual rental GPU override and the interrupted job's selected GPU profile. Both rental start paths preserve these settings, remapping only that job's selection to its successor. The [safe replacement checks](43_pbv8_optimize.md#safe-manual-verification-of-gpu-replacement) include profile preservation and an isolated Stop publication timeout; neither case requires real provider resources.

Use **PBv8 → Optimize → Queue → Replace GPU and continue loop** on the owned Loop's GPU card, or the same control in **AI Loops Queue → Loop rental**. This reviewed action collects available artifacts, confirms deletion of only the selected rental and reserves different capacity within the remaining original limits. The existing Loop, logical round, frozen input, baseline and incumbent are preserved. In-flight work restarts without assuming checkpoint compatibility; disposed attempts remain charged. Machine exclusions apply only to this Loop replacement chain. No global rental automation is enabled. Provider errors and insufficient capacity or limits retain a recoverable waiting reason; repeated requests and API/browser restarts reuse archived intent.

This differs from pool **Replace GPU**, which relies on authorized automatic rentals, and from **End rental**, which cancels attached optimizer work and can fail its Loop. Ordinary single-rental and all-rental termination require acknowledgement of the currently attached Loops. **Block host** only changes future host eligibility. See the [PB8 Optimize guide](43_pbv8_optimize.md#replacing-a-gpu-within-the-same-ai-loop) for Pause/Resume/Stop, preservation and report behavior.

The final Create guard also enforces current **Max concurrent GPUs** and host blocks. A newly blocked host or occupied capacity leaves the same unsent replacement reservation waiting with a visible reason. Already sent or ambiguous requests continue through reconciliation and cleanup. Other dispatched optimizers retain their hours/proxy limits during replacement waits and pauses; monitoring never starts the reserved successor through the ordinary queue path.

The remaining replacement budget includes confirmed, already allocated and pending transfer reserves from every rental in the chain, even before provider billing arrives. PBGui uses the highest applicable reserve per rental, adds elapsed compute costs and retains any higher reported bill. Cost increases after reservation prevent an over-budget unsent Create without losing its identity or preventing cleanup of an already sent request.

Pool planning matches waiting jobs to idle rentals using each rental's recorded worker image, PB8 revision and CPU allocation. A free older rental cannot prevent renting a worker required by a newer job. Offer selection and rental job-profile choices use the same compatibility check as dispatch; unsupported jobs remain waiting with a useful message while compatible jobs continue.

New rentals use official PB8 revision `15d6404f` with the upstream backtest EMA and fresh-population fixes, retaining the published rolling CPU HSL history, GPU history-cache and adaptive CUDA memory overlays. Job validation and calibration use the same immutable image. Existing rentals retain their original image and revision. Old calibration measurements are not reused for the new revision. Rust, optimizer/Suite and offline checkpoint-sampling tests passed; physical GPU performance, fresh calibration and a real optimizer checkpoint/resume run remain unverified for this image.

The jobs view reuses saved throughput measurements for completed, failed and cancelled jobs. It reads a finished job's optimizer log only when its throughput snapshot is still missing.

If a rental control is unavailable, clicking it explains why; the cards do not show permanent startup notices.

The jobs view pauses its 10-second updates while the browser tab is hidden and loads current jobs immediately when you return.

Unsaved budget, transfer-reserve and deadline-minute edits survive automatic log-dashboard refreshes. Switching to another rental discards those edits. Changes take effect only after saving and worker acknowledgement.

During image download, the progress bar uses compressed layer sizes from the pinned worker manifest. “At least … GB available” counts completed downloads and cached layers; partial downloads are not estimated. The ready-layer counter tracks extraction separately. Unknown image versions fall back to layer counts. Update `vast_image_layers.py` when publishing a new worker image.

Cloud optimization is integrated into **PB8 Optimize**. There is no separate
Vast system page. Each installation uses its own Vast account and rental credit.

The log dashboard shows **Proxy / min**, **Exact / min**, **Proxy / exact** and **Exact / USD (estimate)**. Proxy uses timestamped counter differences when available or PB8's last reported native proxy rate; Exact uses cumulative native Exact progress over at least 10 seconds. The interval and sample age are displayed; the last valid measured rates remain visible until newer counters arrive. Finished jobs show the last recorded interval, not a whole-run average. Proxy/exact is cumulative screening workload, not result quality or acceptance rate. Exact/USD uses the rental hourly price and excludes transfers, startup and idle time. Missing counters remain unavailable; population size is never used as a substitute. Current PB8 progress uses the logged completed evolution counters, including generation, Exact-wait and completion phases; separate seed and pending counts are excluded. Older GPU log formats remain supported. PBGui reads the latest 512 KiB of the remote optimizer log and saves a bounded observation history while polling jobs, so counter samples survive log-tail replacement and page/API reloads. No remote worker update is required.

For PB9, **Completed / min** divides the total completed candidates in finished blocks by their combined runtime. Rates stay blank until the first block finishes and hold steady while the next block runs. **Completed / USD** uses that rate and the hourly rental price. Older logs without a rate use the measured counter interval. The GPU replay bar and ETA cover only the current scenario batch. Pending candidates count once PB9 reports completion.

## Performance History

**Export HTML** and **Export CSV** export one to four selected runs. **HTML · all matching runs** builds an English report for the verified workload of one selected run, across pages (up to 200 runs). The report works offline and can be committed to a Git archive. No upload happens automatically. It includes observed rates, costs and hardware specifications. It omits config names, job IDs, machine IDs, accounts and logs. Review prices and performance before publishing. CSV contains summary rows.

The existing collector keeps structured measurements from regular optimizer jobs. PB9 workers can report numeric hardware observations, replay widths, batch timings, completed blocks and tuner decisions. Overlapping observations are deduplicated. Missing hardware readings stay unknown. The last replay width can differ from the tuning target. A plateau describes a tuner event for one scenario. It does not guarantee that all scenarios have finished tuning. Worker overlays and history settings separate hardware comparisons. Use **System → Storage → Jobs & Results → GPU performance measurements** to erase specific histories independently.

PB9 performance history reads frozen inputs verified against their manifest checksum. Historical v9 values remain readable without an installed current PB9 runtime, and collection starts no config helpers. Unresolved coin selectors remain unknown. Starting an optimizer still requires normal native validation.

History actions (refresh, open, compare and filter) are in the toolbar above the history table. The sidebar contains the five fixed Vast.ai navigation entries.

Open **Vast.ai → Performance History** in the existing sidebar. The API records local job snapshots approximately every 60 seconds, even when no browser is open. The private SQLite database is `data/vast/performance.sqlite3`; removing a job from the queue does not remove its history. Recording pauses while the API is stopped. On restart, available log-tail counters can be recovered, but unavailable earlier history cannot be reconstructed.

Select rows by click, keyboard (Space/Enter), or click-drag; select up to four. **View selected run** opens one run, including incomplete older records. **Same workload only** filters the entire retained history to the first selected workload. **Compare hardware** is enabled only for matching verified fingerprints; the API also enforces this rule. **Filter this page** searches the loaded page by config, GPU, machine, coin or exchange. Previous/Next page through older records. **Refresh history** retrieves new measurements.

The fingerprint covers the prepared config, data-file hashes and PB8 revision/worker image. It excludes job-specific paths, the local user name and allocated CPU worker counts. Seed, population, objectives, bounds, scenarios and data dates remain part of task identity. CPU allocation, GPU, memory and rental price are separate comparison axes. Missing or inconsistent frozen inputs are marked unverified, never silently grouped. A matching fingerprint does not certify identical cache state, scheduling or random outcomes.

Complexity fields distinguish configured coins from exported symbol datasets (including BTC references). Exported candles are counted from NumPy headers without loading the arrays; actual runtime-consumed candles remain unknown. Unreadable headers remain unknown rather than being estimated. Scenario count, date range, timeframes, population, parameter count and seed are retained with each run. No complete config, credentials or SSH details are stored in the history database.

Charts compare proxy/min and exact/min against minutes since the first recorded counter. Averages divide total measured counter increments by covered seconds, not the mean of instantaneous rates. Counter decreases break intervals. Repeated/stale observations do not create additional work; the latest native counter in each minute is retained. Utilization keeps its original measurement time and is unavailable when stale. Phases and genuine utilization observations are saved independently of counter arrival.

First-counter delay means the **first observed** counter relative to container setup (or job creation if setup is unknown), so late recording can overstate startup time. Exact/USD uses measured optimizer throughput and hourly rental price. Run cost estimates separately show container time and observed transfer volume; they are not provider invoices and do not allocate shared idle time between jobs. The comparable-host count includes retained runs with the same fingerprint, machine ID and measurable counter interval. No universal complexity score or automatic benchmark rentals are introduced.


### Config workload comparison

The PB8 queue and Performance History show **Est. coin candles / candidate**. This sums inclusive calendar days × 1,440 ÷ candle interval × distinct selected coins over active training scenarios. Scenario coin selections and exclusions are respected; the same coin on long and short counts once. Without Suite Mode, the base date range is used. Each selected exchange counts separately, including scenario-specific exchange lists. Optimizer iterations and population size are not extra multipliers. Holdout validation, warm-up, missing data and actual runtime candle consumption are excluded. Unknown or dynamic inputs show **—**. This is a data-volume estimate for one full candidate, not a runtime prediction or the run's total calculation count. Queue values use the frozen snapshot. Older history can recover estimates only while its snapshot still exists.

Select two to four runs and choose **Compare configs** to describe different workloads. **Compare hardware** continues to require identical verified workload fingerprints. Both show proxy/min and exact/min separately. **Minutes / 1k exact** = 1,000 ÷ measured exact/min; **USD / 1k exact** = 1,000 ÷ measured exact/USD. These are measured-rate projections excluding startup, idle time and transfers, not total rental cost forecasts. Zero or unavailable throughput shows **—**. GPU, CPU allocation, worker version, strategy and search settings can also change throughput; config comparisons do not isolate hardware performance.

Automatic batch size remains blank in the execution config so PB8 can tune real dispatches, allocate HSL scratch from available GPU memory and report internal progress. For CUDA HSL, Auto sizes history storage from actual dispatch demand and free VRAM, retaining the larger of 1 GiB or 20% total VRAM as headroom when available. It recalculates between completed replays; memory pressure keeps conservative sizing, and MPS retains its existing cap. Explicit batch sizes and manually selected rental profiles remain fixed.

## Optimizer Settings

**Queue Settings** contains only local autostart, CPU count, CPU override and PBGui market-data selection.

Open **PB8 Optimize → Vast.ai** using its own sidebar entry, available independently of Queue. Its five settings areas appear below the main navigation:

- **Account**: API key, connection test and balance. Save credentials with **Save key**.
- **GPU & Offers**: hardware requirements, maximum hourly price, offer preview and manual Rent. Save with **Save GPU requirements**.
- **Hosts**: known/preferred/working hosts and blocked machines, with an All/Preferred/Working/Blocked status filter. Host actions save immediately.
- **Rental & Automation**: maximum rental hours, budget target, idle cleanup and Stop on stagnation. Save with **Save rental & automation**. These are defaults for future rentals/jobs.
- **Performance History**: recorded runs and workload comparisons.

The first GPU & Offers visit opens Account when no key is configured. Each settings form saves only its own fields. Unsaved edits in another area and edits made while saving remain in the form. Manual Rent uses the saved rental policy. Control active rentals from Queue and the job log. **Guide** follows the current section; **Queue** in the left sidebar returns to jobs.

### Vast API key

1. Sign in to the [Vast console Keys page](https://console.vast.ai/manage-keys/). Under **API Keys**, click **+New**.
2. Name the key `PBGui`. Select scoped/custom permissions and enable the categories below.
3. Click **Create** and copy the key shown once.
4. In PBGui, open **PB8 Optimize → Vast.ai → Account**. Paste it into **Vast API key**, click **Save key**, then **Test connection & refresh balance**.

| Permission | Used by PBGui |
| --- | --- |
| `user_read` | Account and available credit |
| `misc` | GPU offer search |
| `instance_read` | Instance status and logs |
| `instance_write` | Rent, start, stop, delete and attach the worker SSH key |
| `billing_read` | Provider-reported instance charges |

`billing_write`, `user_write`, machine and team permissions are not required for this workflow. A read-only key cannot rent or clean up instances. Enabling billing **read** does not authorize credit transfers.

The key stays in PBGui's local credential store with owner-only permissions; it is not copied to the rented worker or bot servers. No manually uploaded SSH key or GitHub registry credential is needed. PBGui manages its worker SSH identity. Fund the Vast account separately; PBGui does not add credit.

A successful balance test confirms account access, not every rental permission. If offer search, logs or startup return a permission error, check the corresponding category. Missing `billing_read` prevents the cost lookup; even with permission, charges can remain **Pending** until Vast posts them. To replace a key, save the replacement and test it before revoking the old key in Vast.

Sources: [Vast API key setup](https://docs.vast.ai/guides/reference/api-keys) and [permission reference](https://docs.vast.ai/api-reference/permissions).

**Create Vast.ai account**, directly below the account heading, opens the PBGui referral link. It supports PBGui through
the Vast referral program and is loaded only when clicked.

The versioned `ghcr.io/msei99/pbgui-pb8-worker` image is public. No GitHub account
or registry token is required. PBGui verifies anonymous access to the pinned
manifest before starting a paid rental. The image contains runtime software,
not user configurations, course data or credentials.

New rentals and calibration use the PB8 schema v8.6.0 worker, pinned to an
immutable manifest digest. Existing rentals retain their recorded image and PB8
revision; changing the pin does not upgrade a running container. Earlier
calibration evidence remains readable, but profiles are not reused across PB8
revisions. After a worker update, use the displayed PBGui API restart control to
activate the new pin before queuing.

## GPU & Offers

For Cloud **Auto** CPU mode, **Min CPU cores** is the rental requirement. Set it to 16 or 32 here when that capacity is required. The CPU count in a local optimizer config does not override this minimum; the cloud execution copy uses the measured allocation, capped by the rented CPU quota. Legacy jobs with an explicit fixed CPU requirement still enforce that count.

PBGui resolves the complete coordinated CUDA profile after the rented worker reports its actual hardware. With `auto_lean_parallelism` enabled and sizing fields empty, PBGui selects 2,048 candidates up to 8 GB VRAM, 4,096 below 11.5 GB, and 8,192 for general cards from 11.5 GB. A card from 15 GB with at least 500 GB/s memory bandwidth and 25 TFLOPS uses 16,384; a card from 20 GB with at least 600 GB/s and 25 TFLOPS uses 24,576. Missing throughput data never promotes a card on VRAM alone. Exact validations, drift probes and the drift window scale proportionally from 16/8/256 at 2,048 candidates through 192/96/3,072 at 24,576. PBGui sizes the automatic candidate-bar limit from the largest active scenario including PB8's native optimizer warmup, then adds a 5% work reserve for one complete dispatch. Explicit and measured profile limits remain authoritative. PB8 launches one CUDA thread per candidate. Live RTX 3060 measurements established the 8,192 profile for 12 GB cards; a real 41-coin RTX 3090 comparison measured total-generation throughput increasing from 40.71 candidates/s at 12,288 to 58.09 candidates/s at 24,576 while using 2.62 GB VRAM. Native PB8 dispatch and temporal-replay messages provide intermediate progress where supported. PBGui writes every resolved value into the verified execution copy before upload. This preserves the default ratio of 128 screened proxy candidates per Exact validation. The worker only retains safe standalone fallbacks; it does not choose the profile for a PBGui Vast job. Disable automatic parallelism or enter sizing values to retain manual tuning. The source config and prepared snapshot remain unchanged. The GPU card in Queue shows the applied automatic values. A replacement GPU creates a new hardware profile before upload, so settings from the previous card are not reused.

Automatic population sizing remains active when `validate_per_generation`, `drift_probes` or `drift_window` are explicitly set, including values retained by an AI Loop from an earlier execution. PBGui selects the population from the current hardware or selected profile while preserving those evidence settings. This prevents an automatic population from silently falling back to 1,024 candidates between rounds. Explicit population, batch and dispatch sizing, disabled automatic parallelism and short-run safeguards retain their existing behavior.

For a new Vast GPU optimizer job, leave `optimize.gpu.population_size`, `batch_size` and `max_dispatch_candidate_bars` blank with `auto_lean_parallelism` enabled to let PBGui select a coordinated profile after the rented worker reports its actual GPU. These fields are optional for Save and Save & Queue. To override automatic sizing, enter explicit values. **Apply measured suggestion** fills all three fields only for a matching selected offer and never changes a job silently; the offer match remains preliminary until runtime verification. The editor previews dispatches and the candidate-bar budget only when explicit values are present. A real optimizer run does not conduct a tuning pretest.

Open the PB8 configuration and choose **Run on → Vast.ai GPU**. Under **GPU optimization → Population & dispatch**, leave the three sizing fields blank for automatic post-rental selection, or set them manually before **Save & Queue**. On these three fields, **−** from 1 returns to Auto and **+** from Auto starts at 1. Explicit configuration values remain fixed for that queued job.

Selecting an offer under **GPU & Offers** shows every prepared waiting job with the Auto population, batch size and work limit calculated for that job and selected card. The work limit is displayed and edited in billions of candidate-bars; PBGui saves the exact integer. For each Auto-sized job, choose Auto, a shipped measurement for the exact workload and GPU/VRAM variant, or custom values. A measurement at a different power limit is clearly marked as preliminary. The selected offer is not yet a runtime-verified GPU; its advertised power and the actual rented card can differ. Explicit sizing already saved in a job config stays authoritative. Manual Rent saves the choices per job; before the first job starts, they can still be edited under **Rental & Automation** or via **GPU profile** on the Queue card. New jobs added later use Auto sizing. No optimizer pretest is run.

Manual **Rent** uses the selected offer's GPU type, hardware, disk size, verification status and displayed price. Editing search filters after selecting a row does not replace that offer's specifications. Rental hours and budget still come from the rental controls; availability and limits are checked again before renting.
The GPU column also shows Vast's advertised power limit before rental, or **not reported** when Vast omits it. This offer value is not a live measurement; the configured limit is verified from the rented GPU during operation. Completed performance-test profiles include the measured configured power limit. On a real rental PBGui prefers an exact profile, then the nearest power-limit profile for the same runtime GPU and exact VRAM variant; modified-VRAM cards are not mixed.

Selecting an offer also shows its GPU performance-profile coverage beside **Rent**. PBGui distinguishes a **Local test**, a versioned **PBGui reference** shipped with the application and the existing conservative default. The marketplace match is preliminary. After rental, the worker verifies the runtime GPU name, exact VRAM in MiB, compute capability and device identity; same-name cards with non-standard VRAM remain separate variants.
Completed test measurements and **Use completed test profile** are shown here only when the selected offer has the same advertised GPU name and VRAM as the tested card. Select the matching GPU offer to review its result; the Queue job retains all historical results independently of the offer selection.

**Run performance test** uses PBGui's versioned EMA-anchor comparison workload: BTC, ETH and SOL on Binance in 2024, with fixed seed and objective. Normal optimizer jobs are never tested automatically. The separate, explicitly confirmed queue-item tuning action uses its frozen prepared input without changing or starting the original job. PBGui prepares and freezes local market data only after confirmation, then rechecks the selected offer before renting. The new protocol starts at 4,096 and 8,192 candidates, then tests 12,288, 16,384 and further 4,096 steps while scaling remains worthwhile. A gain of at least 10% continues; a smaller positive gain keeps the new population, while a regression keeps the preceding one. The 15% projected VRAM reserve, rental deadline and 131,072 safety ceiling still apply. The isolated rental is removed after the test.
Each result shows candidate rate, the completed-generation measurement window, GPU proxy time and effective dispatch size/count when PB8 reports them. Protocol-3 accepts a population measurement only when PB8 confirms its full requested batch fits one dispatch. A capped case cannot become a reusable recommendation. Case wall time is not necessarily the rate-measurement window. Older trailing-martingale protocol-2 results remain visible and usable but are labelled as legacy evidence; their sparse optimizer-log rate can reflect only one logged generation. EMA and trailing-martingale results are not directly comparable. Accepting a completed result with **Use completed test profile** creates a local override for the exact runtime-verified GPU variant and measured power limit without changing bundled references. Repeats preserve earlier evidence. The published calibration worker is pinned by immutable digest for new tests.

**Reference workload** offers Small (3 coins/Binance/one 2024 scenario), Medium (10 coins/two exchanges/two scenarios) and Large (41 coins/two exchanges/four 2024 scenarios). **Adjust test search** changes the starting population, step, ceiling, minimum gain and per-case timeout before confirmation. The unchanged Small preset keeps the published protocol-3 test. The published and pinned protocol-4 worker also enables configurable tests; PBGui never rents on a version mismatch. Waiting tests currently use only the fixed Small reference. Protocol 4 measures at least one complete GPU generation per population and rejects any scenario whose requested population was split into multiple dispatches. Its displayed recommendation is the best validated search step under the selected stopping rule, not a universal optimum. Population and batch are equal; the stored work cap is the largest measured candidate-bars of the selected step and will split larger real workloads. The exact workload fingerprint prevents applying the measured rate to unrelated configurations.

The reference workload and search controls stay hidden during ordinary rental. Select **Performance test…** to open them, then confirm **Run performance test** or arm a waiting test.

For an already prepared, inactive PB8 GPU Queue item, **Tune GPU with this frozen input** creates a separate test copy only after a selected offer and explicit rental confirmation. It reuses the immutable prepared files, does not prepare data again, and never starts or changes the original optimizer job. Its measured result is shown on the test Queue item. Accepting it saves a workload-specific local profile; it does not silently rewrite the original queued snapshot. Ordinary queued jobs never run a tuning pretest.

Input preparation begins only after that confirmation and appears as a preparing calibration entry in Queue with copy and compression progress. No paid rental starts until preparation has completed and PBGui has rechecked the selected offer. A disabled action states its reason prominently beside the buttons. An enabled automatic GPU scheduler is paused as part of the confirmed test instead of blocking an otherwise idle rental; an active rental, another calibration or unavailable rental supervision still blocks the action.

The GPU offer search also accepts minimum advertised power limit (W) and host reliability (%). **Test when matching GPU is available** uses the saved filters, selected rental hours and budget after a separate explicit approval. It may wait indefinitely until **Cancel waiting test**; waiting itself does not rent or charge. When an offer appears, PBGui rechecks the exact offer's identity, price and all frozen limits immediately before a rental attempt. If Vast rejects a stale offer and independently confirms that no instance was created, the search resumes; an uncertain attempt blocks further rental requests until supervision resolves it. The first confirmed rental ends the watch. GPU & Offers shows a compact status card with the frozen search limits and the current phase, including when a matching GPU was found and its test is starting. Saved rental settings and GPU requirements are collapsed below the actions but remain available on demand. The actual GPU power limit is measured only after rental; if it is below the approved minimum, the test stops and the rental is cleaned up instead of silently testing another card. An automatic GPU scheduler and an active rental cannot run alongside this watch.

Each calibration population uses its own working directory, with a copy of PBGui's staged market and first-candle caches; missing or expired metadata stops the test instead of triggering a live exchange lookup. Immediate and waiting tests require the pinned protocol-3 calibration worker, now published. PBGui checks its immutable digest before provider access rather than treating an ordinary optimizer run as calibration evidence.

In the editor, choose only **Execution → Vast.ai GPU** or **Local**.
Under **Queue → GPU & Offers**, choose a GPU type and maximum
hourly price, minimum VRAM/RAM/CPU, disk size and verified-host preference.
**Preview available GPUs** is informational: clicking a row copies its type,
not its offer ID. Click **Save GPU requirements** to persist the requirements.
An empty type allows any GPU meeting the remaining requirements. Model search is
case-insensitive and accepts fragments: `3090` finds `RTX 3090`; spaces,
underscores and hyphens are interchangeable. Exact model names take precedence
when present in the provider model list. Stored fragments also work at queue start.

The preview shows CPU model/allocation, GPU memory bandwidth, maximum rental
duration and compatibility alongside price, transfer cost, network, location
and reliability. **Details** expands PCIe generation/lanes/bandwidth, disk model
and read speed without selecting a GPU type. Missing metadata is **Unknown**.
Missing or invalid numeric metrics also display **Unknown** instead of interrupting the display.
The worker requires both a CUDA 13 or newer driver and GPU compute capability
7.5 or higher. Unknown values, Tesla P40 and V100 cards, and offers with
insufficient rental duration are excluded by default. **Show incompatible hosts** includes
them with a reason; click **Preview available GPUs** to apply changed filters.
Compatibility is a marketplace check, not a benchmark or a guarantee of runtime
performance. Availability is reported at search time and rechecked at start.
Field units follow the [Vast offer API](https://docs.vast.ai/api-reference/search/search-offers).

On the job row’s **Start** action, PBGui searches fresh offers and selects the lowest
hourly price among matching single-GPU hosts with CUDA 13 support. It raises the
minimum CPU allocation to cover waiting jobs. The selected type and limits are
never silently relaxed. If no offer matches, no rental starts; retry later or
change the requirements. A race where an offer disappears before provisioning
can still fail. Automatic replacement rentals require an enabled, explicitly started GPU pool.
Hourly estimates include disk; transfers cost extra. The worker checks its actual
CPU quota. Saved requirements apply to the next rental, not an existing worker.
Set **Min TFLOPS** to require the provider-advertised minimum GPU compute throughput;
`0` leaves compute throughput unrestricted. This requirement applies both to the
preview and to the final offer selection before a rental is created.

**Save & Queue** saves and immediately creates a cloud queue row with status
**Preparing input**. Its frozen input snapshot is then copied and compressed in
the background; no GPU can be rented until that preparation reaches **queued**.
The row shows copied input MB, completed file count and a progress bar; archive
compression is shown as a final indeterminate phase.
**Queue Selected** also respects the saved execution target. Local
configs continue through the existing local queue. Cloud jobs are shown in the
same **Queue** table as local jobs, identified by the **Execution** column.

The current profile supports fresh multi-coin `ema_anchor` and
`trailing_martingale` jobs, Binance, Bybit, Bitget, OKX, Hyperliquid and KuCoin with scenario-specific coins, exchanges, dates and supported GPU parameter overrides. HSL, per-coin override bundles,
BTC collateral and successive halving are rejected before rental. Pareto seeds
are not applied. The pinned GPU backend does not support `gain_strategy_eq`;
choose a supported objective such as `adg_strategy_eq` explicitly in the editor
if appropriate. PBGui does not silently change the optimization objective.
Local daily history for the selected coin and BTC reference is included to
preserve warmup; load missing data through Market Data first.

### Known, working and preferred hosts

In **GPU & Offers**, matching search results show prominent **Rented before** and **Real opt run** badges beside the GPU name. PBGui matches the saved GPU model and Vast Machine ID, so another model on the same machine is not marked. The location line shows the rental and run counts. A manual **Mark working** appears separately and never creates either badge. Performance tests and rentals stuck downloading an image do not count as real optimizer runs. These badges describe local past use, not a guarantee about the next rental.

Use **Prefer host** in an offer's Details, in the rental's Host card or under **Hosts**. Preferred machines are shown and considered first, ordered by price within that group. PBGui searches those machines explicitly even when they are absent from the cheapest first page. Hardware requirements, maximum price, rental duration and budget checks still apply. If no preferred machine qualifies, ordinary matching offers remain available. Manual **Rent** still rents exactly the selected offer, and a block always overrides a preference.

Preferences and manual Working marks survive reloads and API restarts. Use **Remove preference** or **Clear working mark** to undo your marks; verified historical results remain visible. Old rentals without a saved Machine ID cannot be matched by GPU name. For a still-existing rental, a host action resolves the Machine ID from Vast; otherwise enter the known Machine ID manually. Future rental supervision records the machine identity automatically. These marks do not stop or change a current rental.

### Block unreliable hosts

Use **Block host** beside an offer, under Hosts, or in the optimizer log's **Host** card. PBGui saves the physical Vast **Machine ID**, so new offers from the same machine are excluded from previews and future manual or automatic rentals. Blocking does not end a current rental; use **End rental** separately when needed.

Open **Hosts** and select **Blocked** to review the IDs, add a known Vast Machine ID, or use **Unblock host**. Exclusions survive reloads and API restarts. Older rentals resolve their machine ID from the matching Vast instance when you click Block host. If that instance is no longer available, enter its Machine ID manually. Offers without a valid Machine ID are always hidden from the marketplace preview and cannot be rented, because PBGui cannot identify their host.

## GPU configuration validation

Choosing **Execution → Vast.ai GPU** starts an automatic configuration check
against the pinned worker image, independent of the local GPU/backend.
Changes trigger another check. Scoring/limit rows and mapped fields are marked
red; the validation panel lists field paths and reasons. New metric choices are
restricted to the cloud profile. Existing values are never automatically replaced.

**Save & Queue** is disabled while checks are pending or failing; ordinary saving
of otherwise valid configuration drafts remains available. Before queueing, PBGui
checks the current collected configuration again. The server uses the same checks
before any input export, including requests from Queue Selected or external clients.
Checks cover profile restrictions, metrics, goals, penalty values/ranges,
scenario references and reducers, GPU sizing and bounds. The rules are explicitly
bound to the image digest and PB8 revision; an unknown image cannot use old rules.
Market data availability/export and native runtime/device checks are additional
stages; passing the configuration check does not guarantee a successful GPU run.

### Direction checks before renting

For the current worker (`00ce7d0`, matched by its complete image digest and revision),
PBGui checks Long/Short activation in the editor and before export. Frozen queue inputs,
including requeued jobs and calibration jobs, are checked again before market
metadata preparation, a new rental, or assignment to that worker. An incompatible
waiting optimizer is marked failed with the job/scenario, field path and correction
options; prepare it again after correcting the config. Unreadable inputs remain
waiting with an explanation. A failing performance-test watch stops visibly instead
of repeatedly searching offers. Supported older rentals keep their previous
assignment behavior; jobs already running are unaffected.

The check applies fixed-parameter selectors, side-bound collapse, start-value
quantization/rounding, runtime pins and scenario pins in the worker's order. Positive
scenario exposure alone does not necessarily enable Short: positions and approved
coins must also permit it. In particular, an exposure bound fixed at zero can collapse
that side's positions to zero. PBGui does not automatically change your configuration.
For Long-only, keep Short disabled throughout the effective search and scenarios.
For Long + Short, approve the side's coins and keep its effective exposure strictly
positive and positions valid for the dataset.

The early check requires at least one active side in the materialized base and every
scenario, using the base approved coins plus explicit config overrides. Scenario coin
selection is used only in the later dataset context. Each scenario still receives its
own directional check. Single-coin scenarios may activate different nonempty sets of
sides; multicoin suites require a common topology. Checks that depend on an unknown
prepared coin count are deferred without displaying a provisional warning or blocking queueing.
The worker performs the final data-dependent checks.

Direction errors explain the effective WE/position ranges and how to keep the side on or off. The affected base-config rows under **Bounds long/short** receive a red outline; valid neighboring bounds remain unmarked. The outline clears automatically after correction.

This preflight covers direction rules, not every GPU requirement (for example HSL,
metrics or the exposure enforcer). Nonempty fine-tune anchor plans are unsupported
in this cloud profile. A historical traceback path such as `/opt/passivbot`, or its
line number, does not identify the image or execution host. Without the original
config and rental intent, the historical FET failure cannot be reconstructed.

## Start one prepared optimizer

Open **PBv8 → Optimize → Queue** and click **▶ Start** on the prepared cloud job, or **Open log → Start**. The review names that exact frozen job, exchanges/dates, iterations, GPU requirements, maximum hourly price, budget, hours and stagnation rule. **Start job** authorizes one GPU rental for that job, with automatic cleanup afterward. **Cancel** does not rent or start anything.

This also works for input already prepared by an AI request; no AI chat or model call is required. The shared queue can remain paused, and other jobs and global **Auto rent & start** stay unchanged. A later Pause/End or a change to the input, account or saved limits invalidates a pending review. Click Start again to review current values. Reviews expire after 15 minutes. Repeated confirmation of the same review cannot rent a second GPU. Existing rental capacity and cleanup checks still apply; an existing rental is never stopped implicitly.

## GPU pool and shared rentals

Set **Max concurrent GPUs** in **Rental & Automation** (default **1**, maximum **16**). To avoid starting every queued job manually, set **Auto rent & start** to **On** and save. The confirmation explicitly authorizes the per-rental and simultaneous budget targets. From then on, **Save & Queue** is enough: as soon as input preparation finishes, PBGui rents up to the saved limit and starts one optimizer on each GPU. Compatible idle GPUs are reused first. Provisioning and cleanup rentals count toward the limit until deletion is confirmed. **Auto rent & start** also works with a limit of 1. The job row’s **Start** always reviews only that selected job, independently of Auto rent. Adding another job does not authorize a manual rental. For an additional explicit rental while other jobs run, select a different offer under **GPU & Offers** and click **Rent**. Start that reserved GPU from its own Queue card; only one manual reservation can await Start queue at a time.

Hours, budget and idle cleanup apply **per GPU rental**. The settings show the combined simultaneous budget targets. This is not a lifetime pool spending cap: while the pool is enabled and prepared jobs are waiting, it may rent replacement GPUs after earlier rentals end. Fresh offers must still satisfy your saved requirements and host exclusions. If none matches, the queue shows the reason and retries automatically.

**Pause queue** stops new dispatches and rentals; running jobs continue and idle cleanup still applies. A paused pool is shown prominently above the Queue, where **Resume auto start** resumes the authorized pool for waiting jobs. Saving automatic settings while paused updates the limits without resuming the queue. Each active GPU is shown as a compact Queue card with its instance, job, phase and live upload or optimizer progress. Upload progress includes measured throughput and its saturation relative to the provider-advertised host download bandwidth when that value is available. Rental controls are per card. **Replace GPU** ends only that rental while keeping automatic scheduling enabled; PBGui waits for verified provider deletion before restoring pool capacity. Input that never produced optimizer results returns to the queue automatically. Existing optimizer results are preserved and require an explicit Requeue rather than being overwritten. Switching automation off by saving the setting pauses dispatch and prevents new rentals but does not terminate a running rental. Saving a lower GPU limit never terminates existing rentals. The scheduler is restored after an API restart. Each job's log, deadline and budget controls refer to its own GPU.

When a later job needs more transfer allowance, a worker with the current budget-control guard can automatically move unused rental time into transfer reserve within the same authorized budget. PBGui waits for the worker to confirm the shorter deadline before dispatching the job. A pending adjustment prevents idle cleanup. Older guards or insufficient remaining budget show a reason to adjust **Transfer reserve/Budget** manually; PBGui does not spend an unconfirmed allowance or increase the budget automatically.

In AI Chat, you can set the rental duration, total budget and maximum hourly price for one regular PB8 or PB9 optimizer. For example, ask for “at most 5 hours for this run only”. Check the limits in the start approval. Time starts at rental acceptance or confirmed GPU handover and includes setup. Shared defaults and **Max concurrent GPUs** stay unchanged.

In **Rental & Automation**, save maximum hours, budget target and idle cleanup independently of GPU requirements. Shared rentals started through **Auto rent & start**, or an explicitly rented GPU’s **Start queue**, establish verified SSH access and process compatible queued jobs sequentially on that GPU. One optimizer runs at a time on each GPU; its CPU worker count comes from its configuration. A job row’s **Start** instead uses the single-job review above and cleans up its dedicated rental after that job.

Later compatible jobs also use this worker. Input data is cached by checksum,
so subsequent jobs transfer only missing or changed market files. Each job has
its own immutable input and output directories. Jobs needing more CPU allocation
or transfer reserve remain waiting with an explanation.

The deadline and budget apply to the entire rental. A new job never resets them.
In single-rental mode, an existing rental is never silently replaced. Spare budget beyond the maximum
rental duration is available for additional job transfers.

## Progress and controls

The log is a nonmodal companion window; the page behind it remains interactive. Browser-history return revalidates the cloud queue and resumes polling. Opening or closing a log takes precedence over any pending restoration.

In **Open log**, queue/run controls stay above all cards. Rental/Hardware and Run Details form the upper row; Utilization/Throughput and Convergence/Stagnation form the lower row (one column below 640 px window width). Groups start collapsed and retain their state during polling. Expanded content automatically moves the log down; collapsing groups returns the space to the log. The separator is not draggable. When space is limited, the detail area scrolls together instead of each group separately. Hardware, budget/deadline inputs, throughput counters and convergence samples remain available. GPU utilization retains its freshness rules; throughput shows the age of its measured interval. Errors and supervision notices remain visible outside closed groups. Browser reload restores the available selected queue log and layout in this tab. **Reset to default** restores the centered default window size and collapses all detail groups while preserving the selected log and unsaved rental inputs.

The worker panel shows rental state, hourly price, deadline and idle-deletion
time. Job details distinguish exact evaluations from GPU-screened candidates.
Paretos and logs are backed up roughly once per minute. **Open last downloaded
log** uses the shared log viewer. After completion, native results and preserved
sweep metadata are imported into PB8 Results/Paretos; the exact path is shown.

- **Stop & collect** stops the selected job and saves its results. With the queue
  running, the next job can then start on the same GPU.
- **Pause queue** prevents subsequent starts; the current job continues.
- **Start queue** on a reserved GPU card releases only that manual reservation for scheduling.
- **End rental** on a manual GPU card stops/collects its active job and deletes that worker. The global **End all rentals** action is shown when several manual GPUs are active and requires confirmation.
- **Replace GPU** on an automatically managed card stops only that rental. Pool scheduling stays enabled and restores capacity after verified cleanup.
- **Resume supervision** recovers the existing worker after a controller/host
  interruption without creating a replacement rental.

When no eligible work remains, the worker is kept until its rental deadline by
default so uploaded data and the worker cache remain available for follow-up runs.
Immediate cleanup and 5-minute, 30-minute or 1-hour idle periods remain selectable. Choose **Custom** under **When idle** to enter your own idle timeout in minutes (rounded to whole seconds). The rental deadline still ends the rental if it comes first.
The GPU card shows the active retention policy and remaining time. New eligible
work cancels a running countdown.
A paused queue also follows the idle cleanup policy. GPU cards retain **Ending rental** or **Deletion pending** after reload and show provider cleanup errors. **Retry cleanup** resubmits the existing termination request without creating a new rental authorization; an already authorized automatic replacement remains authorized. The card remains until provider deletion is verified.

PBGui shares request pacing across its local processes: a conservative five-second minimum per endpoint, adaptive spacing up to 60 seconds after HTTP 429, and a shared exponential retry pause of 30–300 seconds (longer if instructed by the provider). Successful calls to a different endpoint do not reset a failing endpoint's backoff; successful calls gradually reduce its spacing. Accepted delete requests are repeated at most once a minute while fresh absence checks continue. Vast publishes endpoint/identity and burst limits without fixed numeric quotas; these are PBGui pacing settings, not provider quotas. See [Vast API rate limits](https://docs.vast.ai/api-reference/rate-limits-and-errors).

Confirm **deletion_verified**;
merely stopping a Vast instance can leave disk storage billable.

### Large Pareto collections

Manual collection shares one deadline across connection, transfer, verification
and local publication. Its default is 120 seconds plus one second per Pareto
JSON file (at least 120 seconds, at most 3600 seconds). PBGui uses the job's
`pareto_count`, or a bounded remote filename listing when that count is absent.
The rental's three-minute final-collection reserve still takes priority.

Operators can set `[vast] collect_timeout_seconds` in `pbgui.ini`, or use the
`PBGUI_COLLECT_TIMEOUT_SECONDS` environment variable. The INI setting wins;
explicit positive budgets are not capped by the default's 3600-second limit.
`[vast] collect_batch_files` controls the publication batch size (default 100
Pareto JSON files; positive integer).

Each batch is staged before publication. A timeout discards any uncommitted
batch, reports **N/M files**, and retains previously committed files. Job metadata
records `collection_incomplete` and `collection_progress` with `published_files`
and `total_files`; each committed batch also updates `.pbgui_vast.json`.
Retrying an unchanged verified snapshot resumes from its committed batch offset.
Obsolete files from the preceding front are removed only after the last batch;
until then a final snapshot is explicitly marked partial. Download verification
is still all-or-nothing: interrupted downloads are not published.

## Limits and recovery

Transient upload/SSH failures receive a 15-minute recovery window instead of a fixed two-attempt limit. PBGui retries after 15, 30, then at most 60 seconds and reuses partial files or verified chunks. New observed transfer progress renews that window; repeated retries without progress do not. The log shows the next retry and the original connection error. The separate 15-minute worker-setup timer stops applying once worker health is verified, so slow setup does not consume the upload's recovery time. Active transfers remain bounded by the rental deadline minus the three-minute collection reserve. Stop remains responsive during retry waits. Identity, integrity and disk-full errors still fail immediately; no deadline or budget is extended automatically.

A functioning local systemd user manager and OpenSSH are required. Separate
controller and rental-guard services survive browser and API restarts. A remote
guard attempts deletion at the fixed deadline independently. After a PBGui-host
reboot, use **Resume supervision** to restore transient local services.

Separate **Budget**, **Deadline** and **Transfer reserve** cards show the rental controls. Reserve inputs show four decimal places. The deadline adjustment field always defaults to 60 minutes. Enter a positive whole number of minutes to extend or shorten the deadline. Changes must stay within the budget and leave at least ten minutes for collection and cleanup. On an explicit deadline change, PBGui upgrades an older rental guard while the optimizer continues running. The new guard must first confirm the unchanged deadline; only then is the requested change sent. Failed handovers restore the old guard. Unconfirmed adjustments remain pending and do not extend the local deadline. API restart is blocked during the handover.

Updated multi-day workers support budget, deadline and transfer-reserve changes in Queue and the bound Loop. Automatic transfer-reserve increases still wait for worker acknowledgement and stay within the selected budget. A budget change does not extend the Loop allowance automatically.

**Maximum rental hours** accepts multi-day durations for new PB9 rentals with the verified CUDA Growth worker. A 16-hour rental can reach 40 hours with a 1,440-minute extension if its approved budget covers the full period plus transfers. If you raise the **Budget target** first, wait for the new deadline before adding any more time. A budget change already recalculates the deadline. PB8, unverified workers and rentals started with the previous 24-hour guard retain that limit. PBGui checks the selected worker before starting a paid rental.

The active rental card lets you edit the **Budget target**. PBGui recalculates the
deletion deadline and sends the change to the worker guard for acknowledgement;
the change is pending until it is acknowledged. The same card shows the transfer
reserve retained for input and result transfers. Increase it there if a queued
job reports an insufficient transfer reserve; PBGui shortens the deadline within
the chosen budget. The budget is an estimate, not a provider-enforced spending cap. At the deadline,
deletion takes priority over unfinished collection; provider outages can delay
it. Current limits per job: 10 GiB input, two upload attempts and 2 GiB for result
archives. Raw verified backups remain under `data/vast/jobs/<job-id>/`.
Checkpoints stay in raw backups and are not installed for automatic local resume.
Partial archives contain Paretos and logs. PB9 live updates transfer only Pareto data. The complete optimizer binary is collected at the end.

This shared-queue workflow has offline and browser regression coverage. A paid
end-to-end acceptance run of the new workflow remains outstanding.

Validation accepts PB8 fixed bounds and `[minimum, maximum, step]`, including `0` or `null` for continuous step selection. Real errors offer alternatives with their tradeoffs, such as daily-growth ADG versus keeping the original objective with Local execution. Suggestions never modify the config. More than six issues are placed in an expandable list.

The validation panel uses the editor theme. **Use ADG** replaces only the affected scoring metric in the current draft, preserving its goal and scenario. **Use Local** changes the execution target. Both trigger validation updates; neither saves nor queues automatically. Finish an open inline scoring edit before applying ADG.

Execution help, worker revision and alternative explanations are shown on hover. Only actual errors and their action buttons appear inline; successful and pending checks add no information panel. During revalidation the existing error content stays in place, and unchanged results preserve the DOM, focus and expanded details.

With Vast execution selected, **Apply Training Scenarios** preserves existing scoring entries, including an explicit ADG replacement. Only an empty scoring list receives the cloud-compatible default objectives. The local preset remains unchanged.

Saving a PB8 optimizer config also saves the Scenario Generator template and inputs, even before Preview or Apply. Reopening restores these inputs. Older configs restore them from the applied template metadata when available. Changing generator inputs alone does not replace the applied scenarios.

Local and cloud jobs share the **Queue** table. **Execution** shows **Local** or **Vast.ai**. The cloud status **ready** is displayed as **queued**. Use the row’s **Open log** action to open job details and available logs, and **Close** to hide them. Use Rental & Automation, Account and GPU & Offers for their respective settings. **Start** leaves the queue visible. The row’s **Open log** action opens the same floating Optimize log window used by local jobs, with cloud progress/status and pause, stop, end-rental and recovery controls. During provisioning it shows status before the downloaded log is available. Explanations are available as hover help.

GPU validation offers **Replace metric** with supported scoring metrics, **Edit limit** or **Remove limit** for unsupported constraints, and **Choose coins** for invalid coin lists. These affect the draft only. Replacing a metric changes its meaning; removing a limit relaxes constraints. Explanations use dotted-underlined hover labels beside the actions, rather than tooltips on the buttons. **Use Local** is offered once as an alternative.

The pinned worker accepts 1–64 distinct approved coins across both sides. The previous one-coin restriction belonged to PBGui’s initial benchmark profile and has been removed. Multi-coin cloud execution has not yet been benchmarked here.

**Open log** appears when a downloaded log exists or the cloud job is provisioning/running. Waiting cloud jobs have a trash action instead of Stop. Deleting an inactive queue entry removes its retry history, local job snapshots, and job logs. Measurements remain in Performance History and imported results stay in Results. Old inactive entries can also be deleted while another job is **preparing**. Entries disappear automatically before large snapshot folders finish deleting, and that file cleanup does not hold the queue lock or interrupt queue updates. If PBGui restarts during cleanup, it finishes marked deletion leftovers in the background after startup. Active jobs must finish stopping/collection before removal. Older entries already hidden by the previous deletion bug are also purged automatically at API startup. A hidden job linked to a visible or active retry is retained until the entire retry lineage can be removed safely.

The queue's **Exchange** column reflects the frozen cloud job snapshot. Older entries use their exported market-data manifest; later edits to the source config do not change this display.

Instance polling shares a short cache across controllers. HTTP 429 pauses provider requests automatically, respecting Retry-After. Cleanup verifies absence with fresh requests. Until Vast confirms an instance, the log shows provisioning (instance not confirmed). Rental failures retain their HTTP status and original creation error; an ambiguous creation is not automatically repeated.

Failed cloud jobs retain **Open log** even without a downloaded log file, so their saved failure remains accessible.

Without a downloaded optimizer log, the viewer opens **VastRunner.log**, the shared local supervision log containing provisioning and rate-limit failures. It may contain messages for other cloud jobs. Once available, the viewer switches to the job’s optimizer log.

**Requeue** on an inactive failed/cancelled cloud job prepares a replacement using the saved configuration and the previous evaluation/worker settings. The old entry is removed only after successful preparation; its artifacts remain stored. Input preparation shows separate copy and archive-compression progress; compression includes processed MB, percentage, measured rate and estimated remaining time. If an authorized **Auto rent & start** pool was paused by the failed attempt, this explicit Requeue resumes it and the replacement starts automatically. Without automatic authorization, Start controls execution.

Start reports a conflict while the previous rental is stopping or awaiting cleanup. Waiting jobs retain Open log while a shared rental remains unresolved, allowing access to supervision and cleanup controls.

The local rental supervisor also detects instances destroyed directly on Vast.ai. Two fresh successful absence checks at least ten seconds apart release the rental lock, end unfinished jobs on that rental and pause its queue; waiting jobs and local result snapshots are preserved. Provider errors reset confirmation. Stopped/offline instances still listed by Vast are not considered deleted. A changed ownership label requires inspection instead of assuming deletion. Newly created or ambiguous instances have a two-minute visibility grace period. No replacement rental is created by this check. The supervisor must be running; Resume supervision can restart it if it stopped.

For ambiguous creation, cleanup waits up to two minutes from the attempt, then requires two fresh successful checks with no matching instance. This can release Start before the rental deadline. Provider errors and rate limits do not count as absence.

Clicking Start immediately shows **Starting…** in the queue row while the request is pending. Cloud Start buttons are temporarily disabled to prevent duplicate requests.

The job log window offers **Requeue** for inactive failed/cancelled jobs and **Start** for ready jobs. Requeue keeps the window open on the replacement job and resumes an already authorized **Auto rent & start** pool.

**Stop & collect** is disabled before a job starts and after it finishes. It is available during provisioning, upload, execution, and collection.

During Requeue the queue displays only the preparing replacement. If preparation fails, the original remains available for retry.

During provisioning, PBGui retrieves the Vast image-pull log at most once per minute and shows it in the existing viewer. If Vast initially has no log, PBGui retries the waiting placeholder once as soon as the worker connection is verified. The optimizer log takes precedence when available. The file sidebar has a bounded width; activity/error text wraps.

Image loading is bounded by the rental deadline. The separate 15-minute worker setup timer starts only once Vast reports the container running. SSH identity is verified through a public host-key record in that rental's container log. The original spending/deletion deadline is never extended by setup or retries.

After a job failure, the queue pauses; the configured idle cleanup still applies. Once Vast confirms deletion, that instance cannot be resumed. Requeue prepares another attempt and resumes an authorized automatic pool. Without **Auto rent & start**, Start is required for a new rental.

If the extra provisioning log is not yet available, PBGui tries the container log. Empty or missing-file responses retain the last useful snapshot; without one, the viewer shows that it is waiting for provider logs.

The Optimize log dashboard shows the rented offer’s GPU, VRAM, CPU/RAM, memory/PCIe/disk/network bandwidth, hourly and transfer rates, host reliability, and budget/deadline. These are saved offer values, not live speed measurements or billed totals. Dotted labels explain each value on hover.

During image provisioning, the progress bar counts observed image layers: downloaded and ready (extracted or cached). Layers have different sizes, so this is not a byte percentage or time estimate. Worker setup follows image preparation; once optimization starts, the bar shows evaluations again.

Uploads report bytes consumed by SSH, percentage and average speed, followed by input verification. The cost card uses provider-reported instance charges, not a calculated job estimate.

Optimizer log snapshots refresh every 15 seconds during startup, including before
the first evaluation. Vast always runs with `backtest.offline=true`, including
when the local source config allows downloads. PBGui supplies candle shards,
public market snapshots and first-candle metadata before optimizer startup.
Missing inputs fail explicitly instead of triggering exchange downloads on Vast.
On a fresh installation, missing first-candle metadata is resolved locally with
the selected PB8 or PB9 runtime before rental; no pre-created cache is required.
Valid cached entries are reused. Incomplete first builds are resolved again, while
corrupt or incompatible metadata stops preparation. This lookup needs exchange
access when verified metadata is absent; offline candle files alone do not prove
a market listing date. PB9 never falls back to the PB8 runtime.
Prepared offline bundles can include public market caches;
their original freshness is retained, and expired snapshots block startup.

**Vast instance charges** shows the provider's billing API amount for the entire
rented instance, including any other jobs sharing it. Hover for GPU, disk,
transfer amounts and retrieval time. Billing-read permission is required. The
query is cached for five minutes and does not block job-status polling. Pending
means no charge entry has been returned yet; it does not mean the rental is free.

After the first verified PB9 snapshot, PBGui checks for newly completed candidates about once a minute. For each new batch it compares the full Pareto list, transfers only new or changed files and removes retired entries after verification. An interrupted transfer leaves the previous results available. This works beyond the 1 GiB partial archive limit. Live transfers use the remainder of the existing 3 GB per-job download reserve after setting aside 2 GiB for archives. PB8 continues to use periodic archives and can keep checking stagnation after the partial archive limit. Final collection updates the same result entry.

### Stop on stagnation

New PB8 configurations use **20,000 exact evaluations** when first switched to Vast, provided the iteration field has not been edited. Saved configurations and explicit iteration values are preserved. This is an upper limit; enabled stagnation detection may stop earlier, but does not guarantee it.

Rental & Automation offers an optional early stop (off by default). **PB8** defaults remain 512 selected exact validations plus 512 validations of patience, with 0.25% improvement tolerance. **PB9** defaults are 32,768 fully evaluated candidates before the baseline, then 32,768 candidates of patience, with 0.2% tolerance. PB9 evaluates every counted candidate; PB8 proxy evaluations are not equivalent to selected validations. These are starting values, not a measured universal optimum. Stop settings are saved separately for PB8/PB9; GPU selection, rental budget and time limits remain shared. When no PB9 settings have been saved, the previous shared 512/512 preset (0.2% or 0.25%) resolves to the new PB9 defaults; custom settings and explicit per-job settings remain authoritative. Settings are frozen when each queued job starts; saving changes does not alter a running job.

After the minimum, PBGui measures the feasible exact Pareto front using normalized hypervolume with a fixed scale/reference established by the initial front. This supports one to three signed minimization objectives, including PB8 suite reductions. Relative improvements above the tolerance reset patience; smaller improvements accumulate against the last accepted baseline. Proxy counts and elapsed minutes do not consume patience. Missing, invalid, unsupported or entirely infeasible snapshots suspend detection and restart the observation window.

The job log shows the detection phase, evaluations since the last significant improvement, and patience used. Checks follow verified periodic result snapshots, so stopping can exceed the configured patience by one snapshot interval. On stagnation PBGui requests a graceful stop, collects the final native results, and records a successful stop as completed with a convergence reason. The shared queue then continues or applies its configured idle cleanup. The detector is a heuristic, not proof of optimality; rental deadlines and iteration limits still apply.

Final collection also checks the final Pareto snapshot, using the verified imported evaluation count. The dashboard identifies this as a final snapshot check, not a replay of every evaluation. It preserves the original stop reason (stagnation, requested stop or rental time limit); a retrospective threshold crossing does not rewrite that reason. Retry result import performs the same final check. If the final front cannot be assessed, the saved results remain available and the dashboard reports the check as unavailable.

The open Results/Paretos list refreshes when the next ten-second job poll discovers a newly published snapshot (normally about 60 seconds plus up to 10 seconds and transfer time). Elapsed measures optimizer runtime, excluding provisioning and upload; it freezes at the reported runtime when finished.

PBGui takes an initial nvidia-smi sample as soon as the worker is ready, before freezing automatic execution settings, then samples utilization approximately every 15 seconds over the existing SSH connection. CPU use is relative to effective container CPU capacity and needs two samples. RAM includes container cache; VRAM, GPU activity, current board power and its configured power limit come from nvidia-smi. Current and maximum watts appear below GPU utilization. Values older than 45 seconds or unavailable readings are shown as a dash, not as zero.

New cloud jobs automatically use the measured CPU quota, rounded down to whole workers (minimum one), for both n_cpus and gpu.exact_workers. For example, a measured quota of 9.6 uses nine workers, even if the offer advertises ten cores. The source config remains intact; a separately verified execution copy is uploaded. Existing running pools are not resized. Local backtests from cloud results clear the container-only HLCV path and use local data, including for holdout dates.

Stop & collect first asks you to confirm the selected optimizer. After confirmation it immediately shows **Stopping…**, then **Stop requested** until the supervisor starts **Collecting results…**. The next eligible queued job starts after collection.

Stop actions in the queue and job details share a per-job pending lock, including while confirmation is open. **Retry result import** uses the same lock; other jobs remain usable. Cancelling confirmation releases the lock without sending Stop. Returning to the page and action completion load current status automatically without selecting the initiating job again.

Stop and result-import browser requests time out after 30 seconds. The message explains that server-side work may continue; PBGui keeps polling status and does not automatically repeat the action. A possibly accepted Stop stays pending until its state is reconciled. Leaving the page aborts the browser request, not the server operation.

The supervisor retries an unacknowledged remote Stop for at most three minutes from the original request, including provider/SSH connection failures and supervisor restarts. After that the job shows **Stop not confirmed** and remains occupied; only status probes continue, at most every 30 seconds. If the Stop was acknowledged but process exit is still unconfirmed after 60 seconds, the status is **Stop acknowledged; waiting for exit**. A verified partial snapshot is collected and published within a single bounded transfer/publication window, while the job stays occupied. This partial result does not release GPU capacity. Later proven process completion triggers full collection and replaces the partial result. The GPU may still incur rental charges. Use the existing **End rental** action to explicitly terminate it; verified snapshots are retained, but results not yet transferred can be lost. No rental is destroyed automatically by this retry limit. If a later status probe proves completion, final collection resumes automatically.

After an interrupted Stop, a new status request reporting an active job with no saved stop request enables **Retry stop & collect**. The dashboard says **Stop status unconfirmed**: the old server request may still run. Retrying is an explicit action with the existing stop confirmation; cancelling it sends nothing. A status response from a request started before the interruption cannot enable retry. A later confirmed stop or collection disables retry automatically. The same reconciliation applies after returning from the browser's back/forward cache.

**Retry result import** is available for collected raw results without a complete published result, and for **failed** jobs with the exact error **Raw results saved locally; result import needs retry**, including when results were already published before a later finalization error. A Stop publication timeout after a verified final snapshot instead retains the actual `completed`, `cancelled` or `failed` execution status and shows a separate collection error; this incomplete publication also enables retry. Retry serializes import, final quality assessment and status persistence with the supervisor, uses local final data without downloading it again and avoids duplicate publication. Successful recovery clears the collection error. A fully finalized optimizer failure retains its execution error and is not offered this retry merely because it failed. Stop & collect stops the optimizer; shared rental cleanup still follows queue, idle and deadline settings and need not end the rental immediately.

Each GPU card provides **Log** for the assigned job's detailed live view and **Results** for its linked optimizer result. Results stays disabled, with a hover explanation, until a verified result snapshot exists. **Replace GPU** requires confirmation because it stops the assigned optimizer, collects its current results, ends that rental and lets Auto rent & start restore pool capacity after verified cleanup.

If an optimizer was started directly inside a retained PBGui worker, the card labels it **Observed run**. Its **Log** action opens a read-only detail view for that detected process, including current activity, GPU utilization, power and the mirrored optimizer log. Detection also covers the normal PB8 command form that passes `optimize.json` relative to the optimizer process's working directory. Queue lifecycle actions remain disabled because PBGui observes that process without claiming control over it. An observation older than 45 seconds is no longer shown as running, even when remote observation is temporarily unavailable.

Uploads retain checksum-verified 8 MiB chunks across SSH interruptions. Only missing chunks are sent again; the complete archive is verified before installation. Reconnecting is shown in upload progress.

The live log follows the newest line after long GPU messages finish wrapping. Scrolling upward intentionally pauses following; scrolling back to the bottom resumes it.

CPU checks outstanding counts submitted exact validations that PB8 has not yet incorporated: queued, running, and completed results waiting behind earlier submissions. PB8 does not expose these groups separately. The observation is taken from generation profiles; its age is shown and old values are labelled as the last sample. The top exact counter counts incorporated results.

Hover the dotted information labels in the job log for help. Stagnation 0 / 512 means the latest checked snapshot established or significantly improved the baseline; 512 more exact validations without sufficient improvement trigger stop and collection. Since last improvement uses the current exact count; the stagnation bar uses the last verified snapshot and may lag. The Stagnation tooltip shows the job’s minimum, patience and percentage threshold.

The log also shows the last checked exact result, the last significant improvement, and how many newer results await the next snapshot check. A repeatedly zero stagnation counter can indicate continued improvements, rather than a stalled checker.

Vast scoring and limits use the complete PB8 GPU metric contract, including supported aliases. The current worker and local PB8 have identical metric schema, registry and reduction-source hashes: 157 supported metric names and 460 accepted spellings including aliases. These are not 460 distinct metrics. CPU-only metrics remain unavailable. Broader metric support does not remove other GPU strategy or execution restrictions.

A new run shows a waiting message until its own provider or optimizer log is available. Earlier runs from the global runner log are not shown as its startup output.

### Recovering from UI request failures

- Worker actions show a pending label and remain locked until the request finishes. Requeue shows **Preparing…** in the queue; deleting a queue item asks for confirmation.
- If GPU validation cannot be completed, use **Retry validation**. Ordinary **Save** remains available, but **Save and Queue** requires successful validation.
- A rejected Vast key or missing provider permission is shown as a provider error. Correct the key/permissions and retry. **PBGui session expired** instead requires signing in again and reloading the page.
- **Vast instance charges** shows **Unavailable** after a failed billing request. A previously retrieved amount remains visible as **last retrieved**; hover the label for the failure and retrieval details.
- If local rental supervision is unavailable, Settings and the job log explain the systemd/OpenSSH prerequisite. Choose a job using **Open log** in the unified queue; that shared window contains its progress, errors, rental details and latest downloaded log.
- **Show incompatible hosts** refreshes the offer preview. Selecting an offer copies its GPU type into the requirements; save the requirements before starting. It does not reserve that offer.

Cloud export plans all active scenarios together: `coins`, `ignored_coins`, `exchanges`, dates and `coin_sources` are supported. It includes the shared market pool and BTC reference history and deduplicates files. Daily shards are limited to the combined base/scenario date range plus PB8's computed optimizer warmup, rounded outward to full days. Optimizer bounds, scenario parameter overrides and native warmup caps are respected; a zero cap means uncapped computed warmup, not all available history. If warmup cannot be determined, preparation stops rather than guessing. Requeue creates a fresh package from the saved configuration using these limits; existing packages are not rewritten. Additional scenario exchanges are included in public-market and first-candle metadata staging. The original config is unchanged; nested parameter overrides are flattened only in the frozen worker copy.

Missing mappings or local OHLCV files identify the scenario, coin and exchange; download the required history in Market Data before queueing. A coin need not be listed on every exchange. `coin_sources` must assign a coin consistently across the suite. Hyperliquid uses USDC; the other supported venues use USDT.

Before copying or archiving, Cloud preparation checks the exported OHLCV data offline against the pinned worker's effective minute windows, warmup, listing metadata and `backtest.gap_tolerance_ohlcvs_minutes` (native schema default: 120). An internal gap reports exchange, coin, UTC day and missing minutes; metadata errors are reported separately. The queue updates automatically and **Open log → Last Error** shows the reason. Correct the affected history on the PBGui host, then use **Requeue**. The periodic updater does not by itself prove that old days are complete. Preparation never rents a GPU. Relative `now` end dates are frozen in the job copy. New rentals, dispatches, calibration and archive reuse require a byte-bound integrity proof; older unverified archives must be prepared again. Already running jobs are preserved.

Empty or omitted scenario `exchanges` inherit the base exchanges. Omitted/null `coins` inherit the base selection, while `coins: []` explicitly selects no coins and is rejected with that explanation, matching PB8. Empty `overrides` and `coin_sources` are accepted. Each active scenario must contain 1–64 selected coins; the total suite may contain more. Parameter overrides must reference existing canonical PB8 paths supported by the pinned GPU worker. Per-coin override bundles, data-path overrides and HSL remain outside this cloud profile; errors identify the scenario and exact field.

The navigation Restart button also detects outdated local Vast run and guard supervisors, including older supervisors without a startup version. Restart replaces these local controllers and resumes their persisted jobs on the existing rental; it does not end the rental or request a new GPU.

During upload, **Transferring job metadata** reports compressed configuration/manifest bytes submitted to SSH. This is not confirmation that the worker has received them. Candle-file synchronization begins after the worker acknowledges metadata preparation.

**Stop & collect** also cancels an upload that is waiting for metadata acknowledgement. Transfer controllers continue checking stop requests while SSH or rsync is silent, including after its output closes but before its process exits. Before optimization starts there are no optimizer results to collect; the job becomes **Cancelled**. A paused rental remains subject to its existing idle cleanup and deadline.

Valid Pareto fronts with more than 1,000 results remain eligible for stagnation checks; all feasible points contribute to the exact hypervolume calculation.

Performance comparison actions are disabled while a comparison request is running, preventing duplicate submissions.

The historical October worker used PB8 `b9d6692ea`, including merged PR #1871 without the temporary patch. Both that revision and the current worker support HSL budget scaling. Older incompatible workers are checked during preparation and dispatch: blocked jobs remain waiting, while compatible following jobs can run. Pool scheduling matches each job to the rental's actual image/revision. Old calibration profiles remain tied to their measured revision.

Older workers reject the new HSL field even when it is `false`. Preparation removes only that disabled field from the Cloud copy and preserves the original config. Previously frozen jobs containing it must be prepared again; their immutable snapshots are not rewritten during dispatch.

## Unreadable local job records

In **PBv8 → Optimize → Queue**, an incomplete-inventory warning identifies unreadable local records while healthy jobs and rentals remain visible. The warning updates automatically and clears after the records are repaired. New rentals, job reassignment and reference-based history removal remain blocked until the inventory is complete. Stop, deadline and cleanup handling for healthy, identified rentals remains available. PBGui preserves unreadable records; it does not recreate lost rental state.
## PB9 automatic execution sizing

PB9 keeps retained population, search cohort and GPU batch separate. Protocol 6 compares the entire batch ladder (128–8192), then multiple retained populations. Selection uses complete warm optimizer cohorts and monotonic elapsed time, including host work; physical dispatch range and sampled power are reported separately. A failed or interrupted matrix cannot become an automatic profile. The new protocol requires a matching published worker; a local candidate alone is insufficient.

Profiles bind the exact workload, native Max policy, CPU model/allocation, measured GPU/power limit and immutable worker/source. Explicit settings remain authoritative. Old protocol-5 fixed-cohort evidence stays readable but is not applied as an optimum. Without matching evidence, PBGui leaves population, batch and search cohort at native Auto; it does not impose an unmeasured 128-survivor fallback. Native Max can supply hardware-sized search cohorts independently of the retained population. Conservative and explicit settings remain authoritative. Automatic Max offer searches require at least twelve advertised CPU cores to allow eight preparation workers plus host headroom. Fully measured matching hosts can be compared by completed candidates per cost; unknown hosts retain the existing price/preference ordering. Budget and duration limits are unchanged. See the PB9 Optimize guide for the full measurement contract.

PB9 stagnation uses the completed-record count and objective front from the same fixed prefix of `all_results.bin`, rather than combining a live progress counter with newer Pareto files. A display counter catching up cannot consume patience again. If coherent result history is unavailable (for example, `optimize.write_all_results` is disabled), automatic stopping waits and retains the last trusted baseline. Existing active PB9 baselines from the older counter/front protocol are rebuilt once; accepted stops are not undone. Configured minimum evaluations, patience and improvement threshold stay unchanged.
