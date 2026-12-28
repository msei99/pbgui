# Releasing pbgui

## Checklist

### Mandatory validation gate

- Do not release when any required test fails, hangs, is interrupted, or cannot run because of an environment or sandbox restriction.
- Resolve the cause and successfully complete the required checks before committing the release, creating its tag, pushing, or publishing it. If a sandbox blocks a check, rerun it in an authorized environment where it can complete.
- Do not exclude or skip a failing or blocked required test merely to obtain a green result. Existing, justified test skip conditions remain valid.
- Documenting a failed or incomplete check in release notes does not permit a release. If validation remains unresolved, stop the release and report the blocker.
- Select the test scope locally. Run `python -m pytest tests/` in the PBGui environment for major and minor releases and for broad changes to shared runtime, security or persistence. For other patch releases, run the focused offline tests covering the changed areas.
- Record the commit, working tree state, time and result of each full run locally. Reuse a successful result from the last 24 hours only when it covers the same source and tests. Do not repeat the full suite on the same commit within 24 hours. No external test selection, approval or reporting service is required.

### 1) Bump version strings

- `backend/core/pbgui_purefunc.py`: update `PBGUI_VERSION = "vX.YY"`
- `api/serial.txt`: increment so running clients show the restart requirement

### 2) Add changelog entry

- During development, add entries to `releases/unreleased.md`.
- When releasing, move those notes into `releases/vX.YY.md`.
- Update `releases/CHANGELOG.md` so the newest released version is linked near the top.
- Keep a rolling three-month window in the checkout. Subtract three calendar months from the release date, keeping the cutoff day. Use the tag date from `git tag --format='%(creatordate:short) %(refname:short)'` or the note's first commit date for untagged versions. Remove older versioned notes and their index entries together. Keep `unreleased.md`, Git tags and published GitHub releases. Check relative links before publishing.

### Upgrade compatibility

- Keep the path and command arguments of `setup/update.py` compatible with installed controllers. The target's `apply` runs from a temporary directory with no site packages before checkout. Update its path inventory and command mapping whenever service scripts or requirements move.
- For a new migration, add an idempotent `upgrade(root)` in `setup/migrations/NNN_description.py` and append its stem to `MIGRATIONS`. Keep all previous entries in order. Back up affected data before destructive changes. A crash can repeat an unfinished step.
- Run `python3 -m unittest discover -s tests -p test_update_protocol.py -v` in a full clone with release tags. Confirm that the two previous releases ran without skips. Also run `python -m pytest tests/test_pbgui_update_protection.py tests/test_release_bridge.py` in the PBGui environment for checkout and bridge changes.
- Verify the expected commit, API and previously running services on the approved test installation. Offline fixtures simulate services. Completion of a deferred restart request alone does not confirm API health.

### One-time branch transition for v2.19.0

Rehearse on `refactor/v2.19.0` and `refactor/v2.19.0-clean` first. Confirm a real master update and a second update on the clean branch before releasing. Obtain separate approval for publishing the release and changing GitHub's default branch.

1. Prepare and validate the clean release commit on `stable`. It must descend from the current `main` tip. Tag only this clean commit.
2. In a disposable clone of that commit on `stable`, create a local `main` at exactly the same commit. Run `python setup/upgrade/prepare_bridge.py /path/to/clone` from the clean repository. Inspect the generated files and commit them on the clone's `main`. Never merge this compatibility commit into `stable`.
3. Rehearse the old v2.18.3 master playbook against these exact commits in an isolated clone, with package installation and services mocked. Check preserved data, the seven service paths, and the next update. Verify the bridge's first parent equals the release commit.
4. Publish both branches and the release tag atomically without force, then set the GitHub default branch to `stable`. Verify the installer, Pages and release links. Keep `main` at the bridge so users who skipped the release can still update. Their first click lands on v2.19.0, subsequent updates follow `stable`.
5. After the master upgrade, verify one VPS and manibot01 with separate operator permission. Record service health and the actual checkout for each host.

### 3) Commit + tag + push for subsequent stable releases

```bash
git add releases/ backend/core/pbgui_purefunc.py api/serial.txt README.md
git commit -m "Release vX.YY"
git tag vX.YY
git push --atomic origin stable refs/tags/vX.YY
```

### 4) (Optional) GitHub Release

- Create a GitHub Release from tag `vX.YY`.
