"""Offline upgrade checks runnable with Python and Git alone in CI."""

import json
import re
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from setup import update
from setup.upgrade.prepare_bridge import LEGACY_TARGETS, prepare

ROOT = Path(__file__).resolve().parents[1]


class TestUpdateProtocol(unittest.TestCase):
    """Only create repositories, state and stub services inside a disposable home."""

    def setUp(self):
        """Build an offline single-branch installation with synthetic settings."""
        home = tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        self.home = Path(home.name)
        self.env = dict(HOME=home.name, PATH=os.environ["PATH"], GIT_ALLOW_PROTOCOL="file",
                        GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
        self.origin = self.home / "origin"
        self.repo = self.home / "pbgui"
        self.origin.mkdir()
        self.git(self.origin, "init", "-b", "stable")
        self.copy_release()
        self.commit("initial")
        self.git(self.home, "clone", "--depth=1", "--single-branch", self.origin.as_uri(), str(self.repo))
        (self.repo / "pbgui.ini").write_bytes(b"local settings\n")
        (self.repo / "data").mkdir()
        (self.repo / "data/jobs").write_bytes(b"running\n")

    def git(self, cwd, *args):
        """Never use the working repository's push or fetch configuration."""
        return subprocess.check_output(
            ["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", *args],
            cwd=cwd, env=self.env, text=True, stderr=subprocess.PIPE, timeout=30,
        ).strip()

    def copy_release(self):
        """Stage the real target entry point with an inert systemd command."""
        for name in update.required_paths() | {*LEGACY_TARGETS, "setup/upgrade/bootstrap.py",
                                               "setup/upgrade/switch_branch.py", ".gitignore"}:
            target = self.origin / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / name, target)
        (self.origin / "setup/setup_systemd.sh").write_text(
            '#!/bin/bash\nprintf "%s\\n" "$*" > "$HOME/service-args"\n'
        )

    def commit(self, description):
        """Publish a local revision only to the fixture."""
        self.git(self.origin, "add", "-f", ".")
        self.git(self.origin, "commit", "-m", description)
        return self.git(self.origin, "rev-parse", "HEAD")

    def invoke(self, *args, success=True):
        """Run the pre-merge controller or the installed entry point in isolation."""
        result = subprocess.run([sys.executable, "-I", "-B", "-S", *args], env=self.env,
                                cwd=self.repo, text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode == 0, success, result.stderr)
        return result.stdout.strip()

    def upgrade(self, success=True):
        """Use the installed bootstrap to load the target's updater from Git."""
        self.git(self.repo, "fetch", "--no-tags", "origin", "+refs/heads/stable:refs/remotes/origin/stable")
        return self.invoke("setup/upgrade/bootstrap.py", "stable", success=success)

    def test_target_controls_layout_and_next_update(self):
        """The old playbook does not have to know where the new service script lives."""
        previous = self.git(self.repo, "rev-parse", "HEAD")
        old = self.origin / "setup/setup_systemd.sh"
        old.rename(old.with_name("new-location.sh"))
        script = self.origin / "setup/update.py"
        script.write_text(script.read_text().replace("setup/setup_systemd.sh", "setup/new-location.sh"))
        target = self.commit("move service")
        self.assertEqual(self.upgrade(), target)
        self.assertEqual(self.git(self.repo, "rev-parse", "refs/pbgui/previous"), previous)
        self.invoke("setup/update.py", "migrate")
        self.invoke("setup/update.py", "systemd", "--preserve-state")
        self.assertEqual((self.home / "service-args").read_text(), "--preserve-state\n")
        self.assertEqual(self.upgrade(), target)  # still awaiting handler acknowledgement
        self.invoke("setup/update.py", "finish", target)
        self.assertEqual(self.upgrade(), "")
        (self.origin / "next").touch()
        next_target = self.commit("next")
        self.assertEqual(self.upgrade(), next_target)
        self.invoke("setup/update.py", "finish", target, success=False)
        self.assertEqual(self.git(self.repo, "rev-parse", update.PENDING), next_target)
        self.assertEqual((self.repo / "pbgui.ini").read_bytes(), b"local settings\n")
        self.assertEqual((self.repo / "data/jobs").read_bytes(), b"running\n")

    def test_new_target_during_retry_keeps_original_recovery_point(self):
        """A partially installed revision cannot replace the recovery point."""
        previous = self.git(self.repo, "rev-parse", "HEAD")
        (self.origin / "interrupted").touch()
        interrupted = self.commit("interrupted")
        self.assertEqual(self.upgrade(), interrupted)
        (self.origin / "fixed").touch()
        fixed = self.commit("fixed")
        self.assertEqual(self.upgrade(), fixed)
        self.assertEqual(self.git(self.repo, "rev-parse", "refs/pbgui/previous"), previous)
        self.invoke("setup/update.py", "finish", interrupted, success=False)
        self.invoke("setup/update.py", "finish", fixed)
        self.assertEqual(self.upgrade(), "")

    def test_skipped_migrations_resume_after_failed_step(self):
        """Upgrade across two revisions, preserving each completed checkpoint and job."""
        script = self.origin / "setup/update.py"
        steps = update.MIGRATIONS
        for index, body in enumerate((
            "    with (root / 'data/count').open('a') as f:\n        f.write('1')\n",
            "    if not (root / 'data/retry').exists():\n        raise RuntimeError('interrupted')\n",
        ), len(steps) + 1):
            name = f"{index:03d}_fixture"
            (self.origin / "setup/migrations" / (name + ".py")).write_text("def upgrade(root):\n" + body)
            new_steps = (*steps, name)
            script.write_text(re.sub(r"^MIGRATIONS = .*", "MIGRATIONS = " + repr(new_steps),
                                     script.read_text(), flags=re.MULTILINE))
            steps = new_steps
            self.commit(name)
        target = self.upgrade()
        self.invoke("setup/update.py", "migrate", success=False)
        history = self.repo / "data/upgrade/migrations.json"
        self.assertEqual(json.loads(history.read_bytes())["completed"], list(steps[:-1]))
        (self.repo / "data/retry").touch()
        self.assertEqual(self.upgrade(), target)
        for _ in range(2):
            self.invoke("setup/update.py", "migrate")
        self.assertEqual(json.loads(history.read_bytes())["completed"], list(steps))
        self.assertEqual((self.repo / "data/count").read_text(), "1")
        self.assertEqual(history.stat().st_mode & 0o777, 0o600)

    def test_invalid_target_does_not_change_checkout(self):
        """No fallback to the old layout on missing, linked or incomplete targets."""
        original = self.git(self.repo, "rev-parse", "HEAD")
        entry = self.origin / "setup/update.py"
        entry.unlink()
        self.commit("missing")
        self.upgrade(success=False)
        entry.symlink_to("requirements.txt")
        self.commit("symlink")
        self.upgrade(success=False)
        entry.unlink()
        self.copy_release()
        (self.origin / "setup/requirements.txt").unlink()
        self.commit("broken")
        self.upgrade(success=False)
        self.assertEqual(self.git(self.repo, "rev-parse", "HEAD"), original)
        self.assertFalse(self.git(self.repo, "for-each-ref", "refs/pbgui"))

    def test_linked_or_unknown_state_is_not_overwritten(self):
        """A corrupt, incompatible or redirected ledger must never restart from zero."""
        self.invoke("setup/update.py", "migrate")
        ledger = self.repo / "data/upgrade/migrations.json"
        for value in (b"{", b'{"format": 1,"completed":["001_unknown"]}'):
            ledger.write_bytes(value)
            self.invoke("setup/update.py", "migrate", success=False)
            self.assertEqual(ledger.read_bytes(), value)
        ledger.unlink()
        ledger.symlink_to(self.repo / "data/jobs")
        self.invoke("setup/update.py", "migrate", success=False)
        self.assertEqual((self.repo / "data/jobs").read_bytes(), b"running\n")

    def test_previous_releases(self):
        """Start at the last two available release trees, including the legacy handoff."""
        tags = self.git(ROOT, "tag", "--merged", "HEAD", "--sort=-version:refname", "--list", "v*")
        head = self.git(ROOT, "rev-parse", "HEAD")
        releases = []
        for tag in tags.splitlines():
            if re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag) and self.git(ROOT, "rev-list", "-1", tag) != head:
                releases.append(tag)
                if len(releases) == 2:
                    break
        if len(releases) < 2:
            if os.environ.get("GITHUB_ACTIONS") == "true":
                self.fail("Upgrade checks require two previous release tags")
            self.skipTest("Shallow source checkout without previous release tags")
        for tag in releases:
            with self.subTest(release=tag):
                self.check_release(tag)

    def check_release(self, tag):
        """Exercise a fast-forward from a real release with only local Git origins."""
        origin = self.home / ("origin-" + tag)
        self.git(self.home, "clone", "--depth=1", "--branch", tag, ROOT.as_uri(), str(origin))
        legacy = not (origin / "setup/update.py").exists()
        branch = "main" if legacy else "stable"
        self.git(origin, "switch", "-c", branch)
        self.repo = self.home / ("checkout-" + tag)
        self.git(self.home, "clone", "--single-branch", origin.as_uri(), str(self.repo))
        (self.repo / "data").mkdir(exist_ok=True)
        (self.repo / "data/jobs").write_bytes(b"running")
        if legacy:
            self.git(origin, "switch", "-c", "stable")
        self.origin = origin
        self.git(origin, "rm", "-qr", "--", ".")
        self.copy_release()
        target = self.commit("target")
        if legacy:
            self.git(origin, "switch", "main")
            self.git(origin, "merge", "--ff-only", "stable")
            prepare(origin, "main", "stable")
            self.commit("legacy handoff")
            self.git(self.repo, "fetch", "origin")
            self.git(self.repo, "merge", "--ff-only", "--no-overwrite-ignore", "origin/main")
            subprocess.run(["bash", "setup/setup_systemd.sh", "--preserve-state"],
                           cwd=self.repo, env=self.env, timeout=15, check=True)
            self.assertEqual(self.git(self.repo, "branch", "--show-current"), "main")
            self.assertTrue((self.repo / "pb7_ref.txt").is_file())
            self.assertTrue((self.repo / "master_update_lock.py").is_file())
            self.assertEqual(self.invoke("setup/upgrade/bootstrap.py", "main"), "")
            self.invoke("setup/update.py", "systemd", "--preserve-state")
        else:
            self.assertEqual(self.upgrade(), target)
        self.assertEqual(self.git(self.repo, "rev-parse", "HEAD"), target)
        self.assertEqual(self.git(self.repo, "branch", "--show-current"), "stable")
        self.invoke("setup/update.py", "migrate")
        self.assertEqual((self.repo / "data/jobs").read_bytes(), b"running")
