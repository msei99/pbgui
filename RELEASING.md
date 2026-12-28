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

- `pbgui_purefunc.py`: update `PBGUI_VERSION = "vX.YY"`
- `api/serial.txt`: increment so running clients show the restart requirement

### 2) Add changelog entry

- During development, add entries to `releases/unreleased.md`.
- When releasing, move those notes into `releases/vX.YY.md`.
- Update `CHANGELOG.md` so the newest released version is linked near the top.
- Keep a rolling three-month window in the checkout. Subtract three calendar months from the release date, keeping the cutoff day. Use the tag date from `git tag --format='%(creatordate:short) %(refname:short)'` or the note's first commit date for untagged versions. Remove older versioned notes and their index entries together. Keep `unreleased.md`, Git tags and published GitHub releases. Check relative links before publishing.

### 3) Commit + tag + push

```bash
git add CHANGELOG.md releases/ pbgui_purefunc.py api/serial.txt README.md
git commit -m "Release vX.YY"
git tag vX.YY
git push
git push --tags
```

### 4) (Optional) GitHub Release

- Create a GitHub Release from tag `vX.YY`.
