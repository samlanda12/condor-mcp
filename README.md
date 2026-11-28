# condor-mcp

An [MCP](https://modelcontextprotocol.io/) server that lets an AI assistant work with an
[HTCondor](https://htcondor.readthedocs.io/en/latest/) pool. The assistant can answer
questions like "why isn't my job running?" and then act on the answer: draft and submit
jobs, and hold, release, or remove them. It talks to the pool through the
[htcondor2 Python bindings](https://htcondor.readthedocs.io/en/latest/apis/python-bindings/).

Built with [FastMCP](https://gofastmcp.com/) for Syracuse University's OrangeGrid
cluster. Example submit files for testing are in
[OrangeGridExamples](https://github.com/SyracuseUniversity/OrangeGridExamples).

## Example session

These are from a Claude Code session on a one-machine
[htcondor/mini](https://hub.docker.com/r/htcondor/mini) dev pool, with a few jobs queued
ahead of time: one running, one that will never match because it asks for 128 GB on a
32 GB machine, and one on hold because its input file doesn't exist. Any MCP client
works.

Asking why a job is stuck:

<img src="docs/images/screenshot-stuck-jobs.png" width="720" alt="Claude Code explaining an idle job and a held job">

<details>
<summary>Transcript</summary>

```text
❯ Why isn't my job running?

● I'll check your queue with the condor tools and look at the idle jobs.

  Called condor 4 times

● Two of your three jobs are stuck, for different reasons.

  Job 112.0 (train.py) is idle because it asks for more memory than the pool has. It will never match a machine as
  submitted.

  ┌──────────────────────────┬────────┐
  │                          │ Memory │
  ├──────────────────────────┼────────┤
  │ Job requests             │ 128 GB │
  ├──────────────────────────┼────────┤
  │ Whole pool (one machine) │ 32 GB  │
  ├──────────────────────────┼────────┤
  │ Free right now           │ 30 GB  │
  └──────────────────────────┴────────┘

  CPUs are fine: it wants 4 and the machine has 14 free. The fix is to lower request_memory in the submit file to
  something under 30 GB and resubmit. If the training genuinely needs 128 GB, this pool cannot run it. Note the job also
  sends stdout and stderr to /dev/null, so if it fails after it starts you will only have the log file to go on.

  Job 3.0 (cat results_input.csv) has been held since October 15 because its input file does not exist. The transfer
  failed looking for this path:

  /work/data/results_input.csv

  Create or restore that file and release the job, or remove the job if it is no longer needed.

  Job 110.0 (sleep 3600) is running normally and is the one holding the single claimed slot.

✻ Baked for 13s · done 1:21 PM
```

</details>

`draft_submit` builds a submit file and checks it against the pool without queuing
anything. Here the user asks for a GPU on a pool that has none:

<img src="docs/images/screenshot-draft-job.png" width="720" alt="A drafted submit file with a warning that no slot has a GPU">

<details>
<summary>Transcript</summary>

```text
❯ Draft a job that runs analyze.py on data.csv with 1 GPU. Show me the submit file and anything wrong with it.

● I'll load the draft tool and build the submit description for review.

  Called condor

● Here is the draft. Nothing was queued.

  executable              = /home/user/jobs/analyze.py
  arguments               = data.csv
  transfer_input_files    = /home/user/jobs/data.csv
  should_transfer_files   = YES
  when_to_transfer_output = ON_EXIT
  request_cpus            = 1
  request_memory          = 4096MB
  request_gpus            = 1
  initialdir              = /home/user/jobs
  output                  = $(ClusterId).$(ProcId).out
  error                   = $(ClusterId).$(ProcId).err
  log                     = $(ClusterId).log

  queue 1

  What is wrong with it: this pool has no GPUs, so the job would sit idle forever. The dry run parsed cleanly and both
  analyze.py and data.csv were found in the work directory, but requirements matching found zero slots that could ever
  accept it. The single machine has 16 CPUs and 32 GB of memory and reports 0 GPUs.

  You have two ways forward:

  - Drop the GPU request and run analyze.py on CPU here. Everything else in the draft is sound, and I can resubmit the
    draft with the GPU line removed.
  - Submit it to a GPU pool instead. On OrangeGrid the same file works as is, though you may want a requirements line
    naming the GPU model you need.

  I picked 4 GB of memory and 1 CPU as reasonable defaults since you did not specify them. Tell me if analyze.py needs
  more and which way you want to go, and I will submit it.

✻ Churned for 12s · done 1:25 PM
```

</details>

The full session, including submitting this job and then holding, releasing, and
removing jobs, is in [docs/examples.md](docs/examples.md).

## Requirements

- A submit host: a machine where `condor_q` works against the pool. The server runs as
  the user whose jobs it should see, with that user's credentials. It doesn't need root.
- Python 3.12 or newer and [uv](https://docs.astral.sh/uv/). `uv sync` installs the
  HTCondor bindings, pinned in [pyproject.toml](pyproject.toml) to the pool's daemon
  version; change the pin if your pool runs a different one. The bindings are Linux-only
  wheels, so `uv sync` fails on macOS and Windows. Run the server on the submit host.

## Install

```sh
git clone https://github.com/samlanda12/condor-mcp.git
cd condor-mcp
uv sync
```

Check it can see the pool:

```sh
uv run python -c "import htcondor2 as h; print(h.Schedd().query(projection=['ClusterId'], limit=1))"
```

## Running it

The server speaks MCP over stdio. Point any MCP client at this command, run from the
repo directory:

```sh
uv run condor-mcp
```

For Claude Code, drop a `.mcp.json` in the repo root:

```json
{
  "mcpServers": {
    "condor": {
      "command": "uv",
      "args": ["run", "--directory", "/path/to/condor-mcp", "condor-mcp"]
    }
  }
}
```

Other clients take the same command and args in their own config format. Put any
`CONDOR_MCP_*` settings (below) in the client's `env` block.

## Tools

`job_details` and `job_output` also cover jobs that have left the queue.
The other job tools only see jobs still in it.

| Tool | What it does |
| --- | --- |
| `job_details(cluster_id, proc_id=0)` | One job, queued or finished: status, where it runs or ran, requested vs used resources, input and output files, the hold reason in plain language, and the exit code or remove reason once it ends. |
| `list_jobs(owner="me", status=None, limit=50)` | One line per job plus a count by status. `owner` is `me`, `all`, or a username. |
| `hold_reasons(owner="me")` | Every held job with its hold message, the hold code and what it means, and a count per code. |
| `job_history(owner="me", cluster_id=None, limit=20)` | Jobs that have left the queue, newest first: exit code or remove reason, wall time, memory and disk used vs requested, and the machine. The schedd history drops its oldest jobs as it fills. |
| `job_output(cluster_id, proc_id=0, which="stdout", tail_lines=50)` | The last lines of a job's stdout, stderr, or event log (`which="log"`), queued or finished. With file transfer, stdout and stderr only arrive when the job ends; until then it points you to the log. Only reads the configured user's jobs, up to 64 KB. |
| `pool_status(detail=False)` | Machines, slots by state, CPU, memory and GPU totals and free amounts, GPUs by model, and the largest free CPU block. Per schedd: running, idle and held jobs, whether it is at its `MaxJobsRunning` cap, and its load (ok below a duty cycle of 0.50, busy from 0.50, strained from 0.80, overloaded from 0.95). `detail=True` adds a row per slot. |
| `user_priority(owner="me")` | Fair-share standing from the negotiator: effective priority (lower runs first), the real priority and factor behind it, CPUs in use, usage hours, the user's idle, running and held jobs, and their rank among users with idle jobs. A user with no usage yet ranks best. One row per accounting group with queued jobs; `owner="all"` lists every user with queued jobs. Cached for up to five minutes. |
| `why_idle(cluster_id, proc_id=0)` | Why an idle job hasn't started, along the lines of `condor_q -better-analyze`. It leads with the likely cause, then shows how many slots meet the requirements, would accept the job, and could start it now; how many slots each requirement clause rules out; the request vs the largest slot; free GPUs stranded on machines with no CPU or memory left; whether the schedd is capped or overloaded; and the user's fair-share rank. A held, running or finished job gets a short answer. Scheduler-universe (DAGMan), local and grid jobs never use a slot, so it explains what they wait on instead. Reads every slot that passes `CONDOR_MCP_SLOT_CONSTRAINT`. |
| `draft_submit(executable, arguments="", input_files=None, cpus=1, memory_mb=1024, gpus=0, queue=1, extra=None, ...)` | Builds a submit file and checks it with `condor_submit -dry-run` and against the pool's slots. Warns about a missing executable or input, a typo in `extra`, or a request no slot can fit. Queues nothing. |
| `submit_job(submit_text=None, submit_file=None, dry_run=False)` | Queues a submit description, given as text (a draft the user approved) or as a path to a submit file on the submit host. Runs `condor_submit -dry-run` first and refuses on any error; `dry_run=True` returns the job ads instead of queuing. Submits to the first schedd in `CONDOR_MCP_SCHEDDS` and returns the cluster id, job count, and a `list_jobs` row per job. |
| `hold_job(cluster_id, reason, proc_id=None)` | Holds one job, or the whole cluster if `proc_id` is omitted. A running job stops but stays in the queue until released. Returns each job's status before and after. |
| `release_job(cluster_id, reason, proc_id=None)` | Puts a held job back to idle so it can match again. If the hold cause is still there, it goes straight back on hold. Returns each job's status before and after. |
| `remove_job(cluster_id, reason, proc_id=None, all_procs=False)` | Removes a job for good, killing it if it's running. Needs `proc_id` for one job or `all_procs=True` for the whole cluster. There is no undo. Output already written stays on disk. |

### Read-only and write tools

All tools except `submit_job`, `hold_job`, `release_job` and `remove_job` are read-only.
`draft_submit` contacts no schedd and leaves nothing behind. Those four change the queue
and are marked non-read-only in their MCP annotations, so clients can ask the user before calling them.

`submit_job` queues jobs as the user the server runs as. Because some submit syntax can
run commands at submit time, it refuses:

- `include` lines, which read files or run a shell command
- `queue ... |` statements, which run a command
- macros in the `queue` line and more than one `queue` statement, since either could
  hide one of the above

`hold_job`, `release_job`, and `remove_job` only touch jobs owned by `CONDOR_MCP_USER`.
They refuse anyone else's before HTCondor's own permission check runs. Each one records
its reason on the job and leaves alone any job already in the requested state.
`remove_job` is the only tool marked destructive in its annotations, and the only one
that won't act on a whole cluster by default.

## Configuration

With no settings the server uses the local HTCondor config: the default collector, the
local schedd, and the user it runs as. Override with environment variables. They are
read once at startup, and an empty value is the same as unset.

| Variable | Default | What it does |
| --- | --- | --- |
| `CONDOR_MCP_COLLECTOR` | from the HTCondor config | Collector to talk to, as `host[:port]`. |
| `CONDOR_MCP_SCHEDDS` | local schedd | Schedds to query, comma-separated. Results are tagged with the schedd name; `submit_job` uses the first. |
| `CONDOR_MCP_USER` | the user running the server | Who `owner="me"` refers to. |
| `CONDOR_MCP_SLOT_CONSTRAINT` | `True` | Only slots matching this ClassAd expression count in `pool_status`, `why_idle` and the `draft_submit` slot check. |
| `CONDOR_MCP_JOB_ATTRS` | none | Extra job attributes to return, comma-separated. |
| `CONDOR_MCP_SLOT_ATTRS` | none | Extra slot attributes to return from `pool_status(detail=True)`, comma-separated. |
| `CONDOR_MCP_CALL_LOG` | off | File that logs every tool call. Handy during a demo. |
| `CONDOR_MCP_WORKDIR` | `~/condor-mcp-jobs` | Where drafted jobs run (their `initialdir`) and where their log, stdout and stderr go, named by job id. Relative paths in a draft resolve against it. Created at startup if missing. |
| `CONDOR_MCP_TIMEOUT` | `60` | Seconds to wait on each schedd, collector or negotiator call, up to 3600. The read tools query every schedd at once and skip, with a warning, any that fail or don't answer; they only error when none answers. A submit, hold, release or remove that times out may still have gone through, and the error says so. |

GPU attributes are always fetched. On a pool without GPUs they come back empty, which is
expected.

## Tests

The tests submit real jobs to a live pool, so they need permission to submit. They tag
their jobs `CondorMcpTest`, remove only those when they finish, and keep their files in a
temp directory. Don't run them against a production schedd you don't own.

```sh
uv run pytest
```

## Developing

Any HTCondor pool you can submit to works for development, including a single-machine
one such as the [htcondor/mini](https://hub.docker.com/r/htcondor/mini) container. Whatever
you use, run the server and the tests inside it as a user allowed to submit.

Code layout:

- [classads.py](condor_mcp/classads.py): turns ClassAds into dicts; holds the hold-code table
- [pool.py](condor_mcp/pool.py): reads the settings, finds the pool, wraps connection errors
- [worker.py](condor_mcp/worker.py): makes every schedd and collector call in a child
  process, so a daemon that never answers can't hang the server
- [submit.py](condor_mcp/submit.py): builds and checks submit files
- [diagnose.py](condor_mcp/diagnose.py): matches an idle job against the slots
- [tools/](condor_mcp/tools): the tools, one module per area (jobs, pool, diagnosis,
  submit, actions), registered on the FastMCP instance in [app.py](condor_mcp/app.py)
- [server.py](condor_mcp/server.py): loads the tools and runs the server

## License

Licensed under the [Apache License 2.0](LICENSE).
