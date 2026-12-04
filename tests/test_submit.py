"""The submit tools against the live pool. Every test that queues jobs removes them."""

from __future__ import annotations

import getpass
import os
import subprocess
import sys
from pathlib import Path

import htcondor2 as htcondor
import pytest
from fastmcp.exceptions import ToolError

from condor_mcp import pool, submit, worker
from conftest import TAG, WORKDIR, call

ME = getpass.getuser()

pytestmark = pytest.mark.anyio


async def test_draft_sleep_job():
    out = await call(
        "draft_submit",
        executable="/bin/sleep",
        arguments="30",
        memory_mb=64,
        disk_mb=10,
        extra={"+CondorMcpTest": "true"},
    )
    text = out["submit_text"]
    for line in (
        "executable              = /bin/sleep",
        "arguments               = 30",
        "request_cpus            = 1",
        "request_memory          = 64MB",
        "request_disk            = 10MB",
        f"initialdir              = {WORKDIR}",
        "output                  = $(ClusterId).$(ProcId).out",
        "log                     = $(ClusterId).log",
        "+CondorMcpTest          = true",
        "\nqueue 1\n",
    ):
        assert line in text, line
    assert "transfer_input_files" not in text and "request_gpus" not in text
    assert htcondor.Submit(text).getQArgs() == "1"
    assert out["work_dir"] == str(WORKDIR)
    assert out["warnings"] == []
    assert out["submittable"] is True and out["jobs"] == 1
    assert "TARGET.Memory >= RequestMemory" in out["requirements"]
    assert out["slots"]["fit_requirements"] >= 1
    assert out["slots"]["would_accept"] >= 1
    assert out["slots"]["largest_slot"]["cpus"] >= 1


async def test_draft_queue_over_items_checks_each_input(tmp_path):
    present = tmp_path / "a.csv"
    present.write_text("1\n")
    out = await call(
        "draft_submit",
        executable="/bin/cat",
        arguments="$(item)",
        input_files=["$(item)"],
        queue=[str(present), "missing.csv"],
    )
    text = out["submit_text"]
    assert "transfer_input_files    = $(item)" in text
    assert f"queue item from (\n    {present}\n    missing.csv\n)\n" in text
    assert out["jobs"] == 2 and out["submittable"] is True
    assert len(out["warnings"]) == 1
    assert "missing.csv" in out["warnings"][0] and str(present) not in out["warnings"][0]
    assert "hold" in out["warnings"][0]


def test_workdir_is_created_at_startup(tmp_path):
    """A fresh process, since conftest already created the test workdir."""
    new = tmp_path / "jobs" / "nested"
    env = os.environ | {"CONDOR_MCP_WORKDIR": str(new)}
    subprocess.run([sys.executable, "-c", "import condor_mcp.pool"], env=env, check=True, timeout=60)
    assert new.is_dir()


async def test_draft_missing_executable():
    out = await call("draft_submit", executable="run.sh")
    assert f"executable              = {WORKDIR / 'run.sh'}" in out["submit_text"]
    assert out["submittable"] is False and out["jobs"] == 0 and out["slots"] is None
    joined = "\n".join(out["warnings"])
    assert "does not exist" in joined
    assert "Can't access executable" in joined
    assert "condor-mcp-draft" not in joined  # the temp submit file is not the user's business


async def test_draft_typo_in_extra():
    out = await call(
        "draft_submit",
        executable="/bin/sleep",
        extra={"transfer_input_file": "/etc/hostname"},
    )
    assert out["submittable"] is True
    assert len(out["warnings"]) == 1
    assert "typo" in out["warnings"][0] and "transfer_input_file" in out["warnings"][0]


async def test_draft_impossible_request():
    out = await call(
        "draft_submit",
        executable="/bin/sleep",
        gpus=1,
        memory_mb=64,
        extra={"request_memory": "1000000000"},
    )
    assert "request_gpus            = 1" in out["submit_text"]
    assert out["submittable"] is True
    assert "TARGET.GPUs >= RequestGPUs" in out["requirements"]
    assert out["slots"]["fit_requirements"] == 0  # no machine has a petabyte of memory
    (warning,) = [w for w in out["warnings"] if "No slot" in w]
    assert "1000000000 MB and 1 GPUs" in warning  # what extra set, not memory_mb


async def test_draft_with_empty_pool(monkeypatch):
    from condor_mcp import pool

    narrowed = pool.settings.model_copy(update={"slot_constraint": "False"})
    monkeypatch.setattr(pool, "settings", narrowed)
    out = await call("draft_submit", executable="/bin/sleep", memory_mb=64)
    assert out["submittable"] is True and out["slots"]["slots"] == 0
    (warning,) = out["warnings"]
    assert "collector returned no slots" in warning and "'False'" in warning


async def test_draft_bad_expression():
    out = await call("draft_submit", executable="/bin/sleep", extra={"request_memroy": "64MB"})
    assert out["submittable"] is False and out["jobs"] == 0
    assert out["warnings"] == ["ERROR: Parse error in expression: Requestmemroy = 64MB"]


@pytest.mark.parametrize(
    "args",
    [
        # submit's include and "queue from command |" run commands at parse time
        {"extra": {"include : touch /tmp/condor-mcp-pwned #": "|"}},
        {"extra": {"requirements\ninclude : touch /tmp/condor-mcp-pwned |": "true"}},
        {"extra": {"requirements": "true\ninclude : touch /tmp/condor-mcp-pwned |"}},
        {"extra": {"request memory": "64MB"}},
        {"arguments": "1\ninclude : touch /tmp/condor-mcp-pwned |"},
        {"input_files": ["a\ninclude : touch /tmp/condor-mcp-pwned |"]},
        {"queue": ["a", ")\nqueue item from touch /tmp/condor-mcp-pwned |\n#"]},
        {"queue": [")", "queue item from touch /tmp/condor-mcp-pwned |"]},
        {"queue": ["a", " "]},
        {"queue": ["# a"]},
        {"extra": {"requirements\n": "true"}},
    ],
)
async def test_draft_rejects_second_statement(args):
    with pytest.raises(ToolError, match="one line|not a submit command|not accepted"):
        await call("draft_submit", executable="/bin/sleep", **args)
    assert not os.path.exists("/tmp/condor-mcp-pwned")


async def test_submit_dry_run_of_draft(submitted_job):
    out = await call("submit_job", submit_text=submitted_job["submit_text"], dry_run=True)
    assert out["dry_run"] is True and out["jobs"] == 1 and out["warnings"] == []
    assert "cluster_id" not in out
    assert out["submit_dir"] == str(WORKDIR)
    (row,) = out["job_ads"]
    assert row["proc"] == 0
    assert row["command"] == "/bin/sleep 600"
    assert row["submit_dir"] == str(WORKDIR)
    assert row["requested"]["cpus"] == 1 and row["requested"]["memory_mb"] == 64
    assert row["requested"]["gpus"] == 0
    # HTCondor keeps these relative to submit_dir
    assert row["files"]["stdout"].endswith(".0.out") and row["files"]["log"].endswith(".log")
    assert "TARGET.Memory >= RequestMemory" in row["requirements"]


async def test_submit_dry_run_of_file_with_relative_paths(tmp_path):
    script = tmp_path / "run.sh"
    script.write_text("#!/bin/sh\necho $1\n")
    script.chmod(0o755)
    (tmp_path / "in.txt").write_text("x\n")
    sub = tmp_path / "job.sub"
    sub.write_text(
        "executable = run.sh\narguments = $(item)\ntransfer_input_files = in.txt\n"
        f"request_memory = 64MB\n+{TAG} = true\nqueue item from (\n a\n b\n)\n"
    )
    out = await call("submit_job", submit_file=str(sub), dry_run=True)
    assert out["jobs"] == 2 and out["submit_dir"] == str(tmp_path)
    first, second = out["job_ads"]
    assert first["command"] == f"{script} a" and second["command"] == f"{script} b"
    assert first["submit_dir"] == str(tmp_path)
    assert first["files"]["transfer_input"] == ["in.txt"]
    assert second["requested"] == first["requested"]


async def test_submit_dry_run_of_file_with_relative_initialdir(tmp_path):
    run_dir = tmp_path / "sub"
    run_dir.mkdir()
    script = tmp_path / "run.sh"  # condor_submit takes executable against its cwd, not initialdir
    script.write_text("#!/bin/sh\necho hi\n")
    script.chmod(0o755)
    sub = tmp_path / "job.sub"
    sub.write_text(f"initialdir = sub\nexecutable = run.sh\nrequest_memory = 64MB\n+{TAG} = true\nqueue 1\n")
    out = await call("submit_job", submit_file=str(sub), dry_run=True)
    assert out["submit_dir"] == str(run_dir) and out["warnings"] == []
    (row,) = out["job_ads"]
    assert row["submit_dir"] == str(run_dir)
    assert row["command"] == str(script)


async def test_submit_dry_run_expands_home(tmp_path, monkeypatch):
    """condor_submit takes ~ literally, so submit_job expands it in executable and initialdir."""
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / "run").mkdir()
    script = tmp_path / "run.sh"
    script.write_text("#!/bin/sh\n")
    script.chmod(0o755)
    text = f"Initial_Dir = ~/run\nexecutable = ~/run.sh\n+{TAG} = true\nqueue 1\n"
    out = await call("submit_job", submit_text=text, dry_run=True)
    assert out["submit_dir"] == str(tmp_path / "run") and out["warnings"] == []
    assert out["job_ads"][0]["command"] == str(script)


def test_expand_home_leaves_continued_lines(monkeypatch):
    monkeypatch.setenv("HOME", "/h")
    text = "arguments = a \\\nexecutable = ~/x\n  IWD=~ \r\n"
    assert submit.expand_home(text) == "arguments = a \\\nexecutable = ~/x\n  IWD=/h \r\n"


async def test_submit_dry_run_of_file_with_macro_initialdir(tmp_path):
    for n in (0, 1):
        (tmp_path / f"run_{n}").mkdir()
    sub = tmp_path / "job.sub"
    sub.write_text(f"initialdir = run_$(Process)\nexecutable = /bin/sleep\n+{TAG} = true\nqueue 2\n")
    out = await call("submit_job", submit_file=str(sub), dry_run=True)
    assert out["jobs"] == 2 and out["warnings"] == []
    assert [row["submit_dir"] for row in out["job_ads"]] == [str(tmp_path / "run_0"), str(tmp_path / "run_1")]


async def test_submit_job_queues_it(submitted_job):
    result = submitted_job["result"]
    cluster = submitted_job["cluster"]
    assert result["jobs"] == 1 and result["warnings"] == []
    assert result["submit_dir"] == str(WORKDIR)
    (row,) = result["job_list"]
    assert row["job_id"] == f"{cluster}.0" and row["owner"] == ME
    assert row["status"] in ("idle", "running")
    job = await call("job_details", cluster_id=cluster)
    assert job["command"] == "/bin/sleep 600"
    assert job["submit_dir"] == str(WORKDIR)
    assert job["files"]["stdout"] == f"{cluster}.0.out"  # HTCondor keeps Out relative to submit_dir
    assert job["files"]["log"] == str(WORKDIR / f"{cluster}.log")  # but makes UserLog absolute
    assert job["requested"]["memory_mb"] == 64
    assert "hold" not in job


async def test_submit_job_queues_inline_item_list(tmp_path):
    """The items of a queue ... from ( list reach the schedd, and the relative
    executable is taken against the file's directory."""
    script = tmp_path / "run.sh"
    script.write_text("#!/bin/sh\nsleep 600\n")
    script.chmod(0o755)
    sub = tmp_path / "job.sub"
    sub.write_text(
        "executable = run.sh\narguments = $(item)\nrequest_memory = 64MB\nrequest_disk = 10MB\n"
        f"+{TAG} = true\nqueue item from (\n    a\n    b\n)\n"
    )
    out = await call("submit_job", submit_file=str(sub))
    cluster = out["cluster_id"]
    try:
        assert out["jobs"] == 2
        ads = htcondor.Schedd().query(f"ClusterId == {cluster}", projection=["ProcId", "Cmd", "Args", "Iwd"])
        ads.sort(key=lambda ad: ad["ProcId"])
        assert [(ad["Cmd"], ad["Args"], ad["Iwd"]) for ad in ads] == [
            (str(script), "a", str(tmp_path)),
            (str(script), "b", str(tmp_path)),
        ]
    finally:
        htcondor.Schedd().act(htcondor.JobAction.Remove, f"ClusterId == {cluster}")


async def queued_ads(sub: Path) -> tuple[dict, list]:
    """Submit the file, then return the result and the queued jobs' ads, removing them."""
    out = await call("submit_job", submit_file=str(sub))
    cluster = out["cluster_id"]
    try:
        ads = htcondor.Schedd().query(f"ClusterId == {cluster}", projection=["ProcId", "Cmd", "Args", "Iwd"])
    finally:
        htcondor.Schedd().act(htcondor.JobAction.Remove, f"ClusterId == {cluster}")
    return out, sorted(ads, key=lambda ad: ad["ProcId"])


async def test_submit_job_honours_initial_dir_spelling(tmp_path):
    """initial_dir is one of initialdir's other spellings; the job runs there, and the
    relative executable is still taken against the file's directory."""
    (tmp_path / "other").mkdir()
    script = tmp_path / "run.sh"
    script.write_text("#!/bin/sh\n")
    script.chmod(0o755)
    sub = tmp_path / "job.sub"
    sub.write_text(f"initial_dir = other\nexecutable = run.sh\nhold = true\n+{TAG} = true\nqueue 1\n")
    out, ads = await queued_ads(sub)
    assert out["submit_dir"] == str(tmp_path / "other")
    assert [(ad["Iwd"], ad["Cmd"]) for ad in ads] == [(str(tmp_path / "other"), str(script))]


async def test_submit_job_queues_from_relative_item_file(tmp_path):
    (tmp_path / "items.txt").write_text("a\nb\n")
    sub = tmp_path / "job.sub"
    sub.write_text(
        f"executable = /bin/sleep\narguments = $(item)\nhold = true\n+{TAG} = true\nqueue item from items.txt\n"
    )
    out, ads = await queued_ads(sub)
    assert out["jobs"] == 2
    assert [ad["Args"] for ad in ads] == ["a", "b"]


async def test_submit_job_not_truncated_when_jobs_left_the_queue(tmp_path, monkeypatch):
    """A job that leaves the queue before the read-back is missing from job_list, but
    the list was not cut at MAX_ROWS."""
    real_call = pool.call

    def drop_one(fn, *args):
        out = real_call(fn, *args)
        return out[:-1] if fn is worker.schedd_query else out

    monkeypatch.setattr(pool, "call", drop_one)
    out = await call("submit_job", submit_text=f"executable = /bin/sleep\nhold = true\n+{TAG} = true\nqueue 2\n")
    try:
        assert out["jobs"] == 2 and len(out["job_list"]) == 1 and out["truncated"] is False
    finally:
        htcondor.Schedd().act(htcondor.JobAction.Remove, f"ClusterId == {out['cluster_id']}")


async def test_submit_job_reports_missing_submit_dir(tmp_path, monkeypatch):
    """The directory is gone between the dry run and the submit: a ToolError, not a raw OSError."""
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    sub = run_dir / "job.sub"
    sub.write_text(f"executable = /bin/sleep\nhold = true\n+{TAG} = true\nqueue 1\n")
    real_dry_run = submit.dry_run

    def dry_run_then_remove(text, cwd):
        out = real_dry_run(text, cwd=cwd)
        sub.unlink()
        run_dir.rmdir()
        return out

    monkeypatch.setattr(submit, "dry_run", dry_run_then_remove)
    with pytest.raises(ToolError, match=f"Could not submit from {run_dir}.*Nothing was queued"):
        await call("submit_job", submit_file=str(sub))


async def test_submit_refuses_missing_executable():
    with pytest.raises(ToolError, match="Refusing to submit.*Can't access executable"):
        await call("submit_job", submit_text=f"executable = /nonexistent/x\n+{TAG} = true\nqueue 1\n")


async def test_submit_refuses_missing_initialdir():
    with pytest.raises(ToolError, match="Refusing to submit.*No such directory: /nonexistent/d"):
        await call("submit_job", submit_text="executable = /bin/sleep\ninitialdir = /nonexistent/d\nqueue 1\n")


@pytest.mark.parametrize(
    "text",
    [
        "include : /etc/hostname\nexecutable = /bin/sleep\nqueue 1\n",
        "executable = /bin/sleep\nINCLUDE command : touch /tmp/condor-mcp-should-not-exist |\nqueue 1\n",
        "executable = /bin/sleep\nqueue item from touch /tmp/condor-mcp-should-not-exist |\n",
        "executable = /bin/sleep\nqueue item from \\\n  touch /tmp/condor-mcp-should-not-exist |\n",
        "executable = /bin/sleep\nCMD = touch /tmp/condor-mcp-should-not-exist |\nqueue item from $(CMD)\n",
        "executable = /bin/sleep\nincl\\\nude : touch /tmp/condor-mcp-should-not-exist |\nqueue 1\n",
        "executable = /bin/sleep\nincl\\   \nude : touch /tmp/condor-mcp-should-not-exist |\nqueue 1\n",
        (
            "executable = /bin/sleep\nqueue item from (\n    )\n"
            "    queue item from touch /tmp/condor-mcp-should-not-exist |\n)\n"
        ),
        # Comment lines do not continue, so the next line is still a statement.
        "executable = /bin/sleep\n# note \\\ninclude command : touch /tmp/condor-mcp-should-not-exist |\nqueue 1\n",
        "executable = /bin/sleep\nqueue 1\n# note \\\nqueue item from touch /tmp/condor-mcp-should-not-exist |\n",
        "executable = /bin/sleep\n# note \\\nincl\\\nude command : touch /tmp/condor-mcp-should-not-exist |\nqueue 1\n",
        "executable = /bin/sleep\nqueue 1\n# note \\\nque\\\nue item from touch /tmp/condor-mcp-should-not-exist |\n",
        "executable = /bin/sleep\n@include command : touch /tmp/condor-mcp-should-not-exist |\nqueue 1\n",
        "executable = /bin/sleep\ninclude\x0bcommand : touch /tmp/condor-mcp-should-not-exist |\nqueue 1\n",
        # \x1f and \xa0 are not blanks to HTCondor, so the backslash before them does not continue.
        "executable = /bin/sleep\nx=1\\\x1f\nincl\\\nude command : touch /tmp/condor-mcp-should-not-exist |\nqueue 1\n",
        "executable = /bin/sleep\nqueue 1\nx=1\\\xa0\nque\\\nue item from touch /tmp/condor-mcp-should-not-exist |\n",
        # A comment inside a continued statement leaves its last character: this is a first queue.
        "executable = /bin/sleep\nqueu\\\n# e\nqueue item from touch /tmp/condor-mcp-should-not-exist |\n",
    ],
)
async def test_submit_refuses_command_statements(text):
    Path("/tmp/condor-mcp-should-not-exist").unlink(missing_ok=True)  # so one leak fails one case, not all after it
    with pytest.raises(ToolError, match="not accepted"):
        await call("submit_job", submit_text=text)
    assert not os.path.exists("/tmp/condor-mcp-should-not-exist")


async def test_submit_allows_queue_from_file_and_inline_list(tmp_path):
    (tmp_path / "items.txt").write_text("a\nb\n")
    sub = tmp_path / "job.sub"
    sub.write_text(f"executable = /bin/sleep\narguments = $(item)\n+{TAG} = true\nqueue item from items.txt\n")
    out = await call("submit_job", submit_file=str(sub), dry_run=True)
    assert [row["command"] for row in out["job_ads"]] == ["/bin/sleep a", "/bin/sleep b"]
    text = f"executable = /bin/sleep\narguments = $(item)\n+{TAG} = true\nqueue item in (a, b)\n"
    out = await call("submit_job", submit_text=text, dry_run=True)
    assert [row["command"] for row in out["job_ads"]] == ["/bin/sleep a", "/bin/sleep b"]


async def test_submit_allows_macro_named_like_include():
    text = f"include_dir = /bin\nexecutable = $(include_dir)/sleep\n+{TAG} = true\nqueue 1\n"
    out = await call("submit_job", submit_text=text, dry_run=True)
    assert out["job_ads"][0]["command"] == "/bin/sleep"


async def test_submit_argument_errors(tmp_path):
    with pytest.raises(ToolError, match="exactly one"):
        await call("submit_job")
    with pytest.raises(ToolError, match="exactly one"):
        await call("submit_job", submit_text="queue 1\n", submit_file="x.sub")
    with pytest.raises(ToolError, match="Could not read submit file"):
        await call("submit_job", submit_file=str(tmp_path / "missing.sub"))
