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

### 3) Commit, tag and publish stable with the legacy update branch

While supporting v2.18.3, publish a matching `main` with every release. The first click from an old controller must install the current release even if the user skips several releases. Keep compatibility files out of `stable`. Tag only the tested release on `stable`.

```bash
git add releases/ backend/core/pbgui_purefunc.py api/serial.txt README.md
git commit -m "Release vX.YY"
git tag vX.YY
```

In a **disposable full clone** with the tested local `stable`, the release tag and the current published `origin/main`, start the new bridge at the release. Keep the previous bridge as second parent so older checkouts can fast-forward. Never merge the bridge into `stable`.

```bash
git switch -c main stable
git merge --no-ff --no-commit -s ours origin/main
python /path/to/clean-stable/setup/upgrade/prepare_bridge.py "$PWD"
git add --all
git diff --cached --stat
git commit -m "Support legacy PBGui updates to vX.YY"
test "$(git rev-parse main^1)" = "$(git rev-parse stable)"
test "$(git rev-parse main^2)" = "$(git rev-parse origin/main)"
```

Inspect the compatibility files and rehearse the v2.18.3 standalone, combined PB7 and PB8 updates, version selection on `main`, and subsequent packaged updates in isolated clones. Mock package builds, installs and services. Verify preserved data, the seven service paths, and that only the packaged updater leaves `main`. With publication approval, push from the verified clone to the official remote in a single transaction.

```bash
git push --atomic origin stable main refs/tags/vX.YY
```

Check both tips, the release tag, installer, Pages and release links. Keep `stable` as the default branch. Host updates require separate operator permission.

### 4) (Optional) GitHub Release

- Create a GitHub Release from tag `vX.YY`.
