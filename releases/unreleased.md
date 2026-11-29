# Unreleased

## Added

## Fixed

- Fix PB9 Cluster updates of running bundles while preserving open log inodes; defer destructive cleanup per instance, align Monitor adoption gates with PBRun, block removal of nodes with PB9 assignments and include PB9 counts/conflicts in status and desired-state responses (#512, #513, #514).
- Isolate unreadable PB9 result rows so one corrupt record cannot abort a listing; return HTTP 422 for invalid native result envelopes at shared archive/result API boundaries (#516, #520).
- Keep unadopted local PB9 deletion out of Cluster tombstones, activate forced-mode changes immediately with background sync fallback, and include Cluster instance/tombstone history in version previews (#517, #518, #521).
- Accept surrounding coin-list spaces/tabs/newlines while retaining embedded-control and external-reference rejection (#519).
- Restore the PBv9 Config Editor menu entry, add revision-guarded deletion of incompatible/corrupt config-library files with explicit confirmation, and preserve editor drafts and automatic list updates (#522, #524).
- Check the effective source before queuing PB9 CPU/GPU optimizers and reject native-download inception/warmup conflicts only when a required dataset has no potentially usable trading pair. Recommend a safe date without changing authored dates or downloading candles. Preserve partial selections, native explicit-source admission and unknown/unavailable metadata (#525).
- Open and normalize PB9 bot logs with their correct runtime in VPS Manager (#526). Add native result-envelope and MessagePack checkpoint regressions confirming the existing PB9 recovery path (#527). Correct a pre-existing stale AI-Drawer cache assertion in the affected navigation test.
