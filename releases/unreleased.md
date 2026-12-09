# Unreleased

## Added

- VPS Manager: PB9 Versions for local masters and VPS hosts, with Recommended, official release tags, latest master and exact official commits. Automatically preview immutable SHAs, retain per-host choices after successful verified installation and preserve drafts/navigation on reload. Normal and bulk updates honor the saved host choice; rollback keeps native config and matching Rust-wheel guards. Cloud jobs continue to require the published worker source/schema.

## Fixed

- Advance the recommended PB9 source and its verified immutable Cloud worker together to PR #2440 merge `bb93d8d`. USD-only runs can use optional BTC references; BTC-funded requirements remain strict. The published worker passed source/Rust identity checks, synthetic strategy and pipeline checks, and 62 targeted upstream regressions offline; no physical GPU test was run. Existing rentals retain their original image/revision pair.

## Diagnostics
