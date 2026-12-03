"""hold_job, release_job, and remove_job against the live pool, on a cluster
queued for the purpose and removed afterwards."""

from __future__ import annotations

import getpass
import time

import anyio
import pytest
from fastmcp.exceptions import ToolError

from conftest import TAG, call

ME = getpass.getuser()

pytestmark = pytest.mark.anyio


async def _wait_until_gone(cluster: int, timeout: float = 60) -> dict:
    """A removed job can sit in the queue as 'removed' while its shadow exits.
    Returns job_details once it reads the job from the history."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = await call("job_details", cluster_id=cluster)
        if not job["in_queue"]:
            return job
        await anyio.sleep(2)
    raise AssertionError(f"cluster {cluster} still in the queue after {timeout}s")


async def test_hold_release_remove(fresh_job):
    held = await call("hold_job", cluster_id=fresh_job, reason="pausing for a test")
    assert held["action"] == "hold" and held["reason"] == "pausing for a test"
    assert held["changed"] == 1 and "note" not in held
    (row,) = held["jobs"]
    assert row["job_id"] == f"{fresh_job}.0"
    assert row["status_before"] in ("idle", "running") and row["status_after"] == "held"
    assert row["hold_reason"] == f"pausing for a test (by user {ME})"
    job = await call("job_details", cluster_id=fresh_job)
    assert job["status"] == "held"
    assert job["hold"]["code"] == 1 and job["hold"]["reason"] == f"pausing for a test (by user {ME})"

    again = await call("hold_job", cluster_id=fresh_job, reason="a second time")
    assert again["changed"] == 0 and again["note"] == f"Nothing to hold: {fresh_job}.0 is held."
    assert again["jobs"][0]["status_before"] == "held"

    released = await call("release_job", cluster_id=fresh_job, proc_id=0, reason="test is over")
    assert released["action"] == "release" and released["changed"] == 1
    (row,) = released["jobs"]
    assert row["status_before"] == "held" and row["status_after"] in ("idle", "running")
    assert "hold_reason" not in row
    job = await call("job_details", cluster_id=fresh_job)
    assert job["status"] in ("idle", "running") and "hold" not in job
    assert job["last_release_reason"] == f"test is over (by user {ME})"

    removed = await call("remove_job", cluster_id=fresh_job, proc_id=0, reason="done with it")
    assert removed["action"] == "remove" and removed["changed"] == 1
    (row,) = removed["jobs"]
    assert row["status_before"] in ("idle", "running") and row["status_after"] == "removed"
    job = await _wait_until_gone(fresh_job)
    assert job["status"] == "removed" and job["remove_reason"] == f"done with it (by user {ME})"
    assert job["last_hold_reason"] == f"pausing for a test (by user {ME})"
    assert ("ran_on" in job) == (job["usage"]["starts"] > 0)
    history = await call("job_history", cluster_id=fresh_job)
    (row,) = history["jobs"]
    assert row["status"] == "removed" and row["remove_reason"] == f"done with it (by user {ME})"
    assert row["last_hold_reason"] == job["last_hold_reason"]
    assert "exit" not in row

    again = await call("remove_job", cluster_id=fresh_job, all_procs=True, reason="a second time")
    assert again["changed"] == 0 and again["jobs"] == []
    assert again["note"].startswith(f"Nothing to remove: cluster {fresh_job} is not in the queue")


async def test_remove_of_a_missing_job_is_not_an_error():
    out = await call("remove_job", cluster_id=999999, proc_id=3, reason="no such job")
    assert out["changed"] == 0 and out["jobs"] == []
    assert "job 999999.3 is not in the queue" in out["note"] and "ID may be wrong" in out["note"]


async def test_release_of_a_job_not_held(fresh_job):
    out = await call("release_job", cluster_id=fresh_job, reason="nothing to do")
    assert out["changed"] == 0 and out["note"].startswith("Nothing to release")
    (row,) = out["jobs"]
    assert row["status_before"] == row["status_after"] in ("idle", "running")


async def test_act_on_missing_job():
    with pytest.raises(ToolError, match="Cluster 999999 is not in the queue"):
        await call("hold_job", cluster_id=999999, reason="no such job")


async def test_act_on_missing_proc(fresh_job):
    with pytest.raises(ToolError, match=f"Job {fresh_job}.7 is not in the queue"):
        await call("hold_job", cluster_id=fresh_job, proc_id=7, reason="no such proc")


async def test_act_refuses_another_users_job(fresh_job, monkeypatch):
    from condor_mcp import pool

    as_other = pool.settings.model_copy(update={"user": "someone-else"})
    monkeypatch.setattr(pool, "settings", as_other)
    with pytest.raises(ToolError, match=f"Refusing to hold cluster {fresh_job}: it belongs to {ME}, not someone-else"):
        await call("hold_job", cluster_id=fresh_job, reason="not mine")
    with pytest.raises(ToolError, match="Refusing to release"):
        await call("release_job", cluster_id=fresh_job, reason="not mine")
    with pytest.raises(ToolError, match="Refusing to remove"):
        await call("remove_job", cluster_id=fresh_job, all_procs=True, reason="not mine")
    job = await call("job_details", cluster_id=fresh_job)
    assert job["status"] in ("idle", "running") and "hold" not in job


@pytest.mark.parametrize(("changed", "says"), [(1, "1 job"), (0, "0 jobs")])
async def test_act_reports_the_change_when_the_read_back_fails(monkeypatch, changed, says):
    """The hold went through, so a failed query afterwards is a warning, not an error.
    The warning gives the schedd's count, so a hold that changed nothing does not read as done."""
    import classad2 as classad

    from condor_mcp import pool

    job = classad.ClassAd({"ClusterId": 7, "ProcId": 0, "Owner": pool.settings.user, "JobStatus": 1})
    answers = iter([[job]])

    def query_schedd(*args, **kw):
        try:
            return next(answers)
        except StopIteration:
            raise ToolError("Could not reach the schedd (local)") from None

    monkeypatch.setattr(pool, "query_schedd", query_schedd)
    monkeypatch.setattr(pool, "call", lambda fn, *args: classad.ClassAd({"TotalSuccess": changed}))
    out = await call("hold_job", cluster_id=7, proc_id=0, reason="test")
    assert out["changed"] == changed
    assert out["jobs"] == [{"job_id": "7.0", "status_before": "idle"}]
    (warning,) = out["warnings"]
    assert warning.startswith(f"The schedd reported {says} changed, but the jobs could not be read back")
    assert "Could not reach" in warning


async def test_a_large_cluster_returns_50_rows_with_full_counts():
    """A job array's rows stop at 50 in submit_job, hold_reasons and hold_job; the counts
    still cover every job. The jobs are queued on hold, so none of them runs."""
    import htcondor2 as htcondor

    text = f"executable = /bin/sleep\narguments = 600\nhold = true\nrequest_memory = 64MB\n+{TAG} = true\nqueue 60\n"
    out = await call("submit_job", submit_text=text)
    cluster = out["cluster_id"]
    try:
        assert (out["jobs"], len(out["job_list"]), out["truncated"]) == (60, 50, True)
        held = await call("hold_reasons")
        assert len(held["held_jobs"]) == 50 and held["truncated"]
        by_code = {c["code"]: c["count"] for c in held["by_code"]}
        assert held["count"] >= 60 and by_code[15] >= 60  # code 15: submitted on hold
        # Held at submit (code 15), so a hold by the user holds them again, as code 1
        first = await call("hold_job", cluster_id=cluster, reason="test")
        assert first["changed"] == 60 and first["counts_after"] == {"held": 60}
        again = await call("hold_job", cluster_id=cluster, reason="test")
        assert again["changed"] == 0 and len(again["jobs"]) == 50 and again["truncated"]
        assert again["counts_after"] == {"held": 60}
        assert again["note"].endswith(", and 10 more.")
    finally:
        htcondor.Schedd().act(htcondor.JobAction.Remove, f"ClusterId == {cluster}")


@pytest.mark.parametrize("args", [{"reason": ""}, {}, {"proc_id": -1, "reason": "x"}])
async def test_act_argument_errors(args):
    with pytest.raises(ToolError):
        await call("hold_job", cluster_id=1, **args)


@pytest.mark.parametrize("args", [{}, {"proc_id": 0, "all_procs": True}])
async def test_remove_job_needs_exactly_one_target(args):
    # Checked before any schedd query, so the cluster need not exist.
    with pytest.raises(ToolError, match="proc_id for one job, or all_procs=True"):
        await call("remove_job", cluster_id=999999, reason="x", **args)
