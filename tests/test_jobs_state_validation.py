"""Queue state validation uses isolated directories and no worker processes."""

import pytest
from fastapi import HTTPException

from backend.services import task_queue
from api import jobs


@pytest.fixture
def queue(tmp_path, monkeypatch):
    """Create one completed job under an isolated root."""
    monkeypatch.setattr(task_queue, "get_market_data_root_dir", lambda: tmp_path)
    monkeypatch.setattr(task_queue, "get_job_log_path", lambda jid: tmp_path / f"{jid}.log")
    task_queue.ensure_task_dirs()
    job = task_queue.get_task_state_dir("done") / "example.json"
    job.write_text('{"id": "example"}')
    return job


@pytest.mark.parametrize("state", ["unknown", "../other", "/other", "", "done/.", None, []])
def test_queue_rejects_non_states(queue, state):
    """Reject anything outside the state allowlist."""
    with pytest.raises(ValueError):
        task_queue.get_task_state_dir(state)


@pytest.mark.parametrize("state", ["unknown", "../other", "/other", "", "done,unknown"])
def test_invalid_filter_rejected_before_access(queue, state, monkeypatch):
    """Validate the entire filter before queue access."""
    def unexpected(*args, **kwargs):
        """Fail if an invalid filter passes."""
        pytest.fail("invalid filter reached queue")

    for module, name in ((jobs, "list_jobs"), (jobs, "delete_job"),
                         (task_queue, "list_jobs"), (task_queue, "delete_jobs_by_ids")):
        monkeypatch.setattr(module, name, unexpected)
    for call in (
        lambda: jobs.get_jobs(states=state),
        lambda: jobs.delete_job_endpoint("example", states=state),
        lambda: jobs.bulk_delete_jobs({"state": state, "job_ids": ["example"]}),
        lambda: jobs.bulk_delete_jobs({"state": state, "delete_all": True}),
    ):
        with pytest.raises(HTTPException) as error:
            call()
        assert error.value.status_code == 400
    assert queue.exists()


def test_valid_states_and_bulk_delete(queue):
    """Preserve valid filters and scoped deletion."""
    assert jobs._parse_states("pending, RUNNING,done,failed") == list(task_queue.TASK_STATES)
    assert [job["id"] for job in task_queue.list_jobs(states=["done"])] == ["example"]
    assert jobs.bulk_delete_jobs({"state": "DONE", "delete_all": True})["deleted"] == 1
    assert not queue.exists()


def test_queue_skips_linked_json_and_rejects_linked_state(queue, tmp_path):
    """Ignore file links and reject linked directories."""
    (queue.parent / "link.json").symlink_to(queue)
    assert len(task_queue.list_jobs(states=["done"])) == 1
    pending = task_queue.get_task_state_dir("pending")
    pending.rmdir()
    pending.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError):
        task_queue.get_task_state_dir("pending")


def test_linked_queue_root_rejected_before_lock(queue, tmp_path):
    """Never create a lock or access jobs through a redirected queue root."""
    root = queue.parent.parent
    target = root.rename(tmp_path / "other")
    root.symlink_to(target, target_is_directory=True)
    with pytest.raises(ValueError):
        task_queue.delete_job("example")
    assert (target / "done" / queue.name).exists()
    assert not list(target.glob(".queue*"))


def test_delete_skips_linked_job(queue):
    """A linked file cannot cause a job or its log to be removed."""
    link = queue.with_name("linked.json")
    link.symlink_to(queue)
    assert not task_queue.delete_job("linked")
    assert link.is_symlink() and queue.exists()


def test_mixed_states_rejected_before_listing(queue, monkeypatch):
    """An invalid trailing filter must fail even with a low limit."""
    monkeypatch.setattr(task_queue, "ensure_task_dirs", lambda: pytest.fail("queue accessed"))
    with pytest.raises(ValueError):
        task_queue.list_jobs(states=["done", "unknown"], limit=1)
