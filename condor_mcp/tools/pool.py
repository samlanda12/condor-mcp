"""Tools that read the pool: its capacity, its schedds, and fair-share priority."""

from __future__ import annotations

from collections import Counter
from typing import Annotated, Any

from fastmcp.exceptions import ToolError
from pydantic import Field

from condor_mcp import classads, diagnose, pool
from condor_mcp.app import MAX_ROWS, READ_ONLY, OwnerField, mcp, no_slots, priority_row, priority_table, submitter_name
from condor_mcp.classads import get
from condor_mcp.pool import log


@mcp.tool(annotations=READ_ONLY, tags={"pool", "read-only"})
def pool_status(
    detail: Annotated[bool, Field(description="Also return one row per slot, for the first 50 slots.")] = False,
) -> dict[str, Any]:
    """Report the pool's capacity from the collector: machines, slots by state,
    total and available CPUs, memory and GPUs, GPUs by model where the pool
    reports one, and the largest block of free CPUs on any one machine.
    For each schedd the server uses: its running, idle and held jobs, its
    MaxJobsRunning cap (past which none of its jobs start), and its recent duty
    cycle with a load name: ok below 0.50, busy from 0.50, strained from 0.80,
    overloaded from 0.95. An overloaded schedd is slow to start jobs and to
    answer queries.
    Use this for "is the cluster busy" or "are there free GPUs"; use why_idle for
    why one job is still idle. Slot counts include dynamic slots, so a machine
    with a partitionable slot shows one unclaimed slot holding its spare
    resources plus one claimed slot per running job. The server's slot filter
    decides which slots count."""
    log.info("pool_status detail=%s", detail)
    projection = classads.SLOT_PROJECTION + [a for a in pool.settings.slot_attrs if a not in classads.SLOT_PROJECTION]
    ads = pool.query_slots(projection)
    if not ads:
        raise ToolError(no_slots())

    by_state: Counter[str] = Counter()
    machines: set[str] = set()
    cpus = {"total": 0, "available": 0}
    memory = {"total": 0, "available": 0}
    gpus = {"total": 0, "available": 0}
    gpu_models: dict[str, dict[str, int]] = {}
    largest: dict[str, Any] | None = None

    for ad in ads:
        machines.add(get(ad, "Machine") or get(ad, "Name"))
        by_state[get(ad, "State", "Unknown")] += 1
        if get(ad, "DynamicSlot", False):
            continue  # its resources are accounted for through the parent slot
        totals = classads.slot_totals(ad)
        total_c, total_m, total_g = totals["Cpus"], totals["Memory"], totals["GPUs"]
        # A partitionable slot's own Cpus/Memory/GPUs are what its dynamic children left,
        # and a static slot's are all of it. Either is free only while Unclaimed or Backfill, as in
        # diagnose.free_now: a drained or owner-reserved machine starts no job, and a
        # claimed partitionable slot's leftovers belong to the schedd that claimed it.
        free = diagnose.free_now(ad)
        free_c = int(get(ad, "Cpus", 0) or 0) if free else 0
        free_m = int(get(ad, "Memory", 0) or 0) if free else 0
        free_g = int(get(ad, "GPUs", 0) or 0) if free else 0
        cpus["total"] += total_c
        cpus["available"] += free_c
        memory["total"] += total_m
        memory["available"] += free_m
        gpus["total"] += total_g
        gpus["available"] += free_g
        if total_g:
            model = classads.gpu_model(ad) or "unknown model"
            entry = gpu_models.setdefault(model, {"total": 0, "available": 0})
            entry["total"] += total_g
            entry["available"] += free_g
        if largest is None or free_c > largest["free_cpus"]:
            largest = {"machine": get(ad, "Machine"), "free_cpus": free_c, "machine_cpus": total_c}

    out = {
        "collector": pool.settings.collector or "from HTCondor config",
        "slot_filter": pool.settings.slot_constraint,
        "machines": len(machines),
        "slots": {"total": len(ads), "by_state": dict(by_state)},
        "cpus": cpus,
        "memory_mb": memory,
        "gpus": {**gpus, "by_model": gpu_models},
        "largest_free_cpu_block": largest,
    }
    try:
        out["schedds"] = [classads.schedd_health(name, ad) for name, ad in pool.schedd_ads().items()]
    except ToolError as exc:  # the slots are still worth returning
        out["warnings"] = [str(exc)]
    if detail:
        out["slot_list"] = [classads.summarize_slot(ad, pool.settings.slot_attrs) for ad in ads[:MAX_ROWS]]
        out["slot_list_truncated"] = len(ads) > MAX_ROWS
    log.info("  -> %d slots, %d/%d cpus free", len(ads), cpus["available"], cpus["total"])
    return out


def _group_submitters(constraint: str) -> tuple[set[str], list[str]]:
    """The accounting-group submitter names, such as group_physics.alice@domain, that the
    owner's queued jobs run under, and why any schedd could not be read. The name alone
    cannot tell a group prefix from a dotted username (john.alice), and without GROUP_NAMES
    the negotiator does not record the group, so the jobs are the only reliable source."""
    try:
        found, failed = pool.query_jobs(f"({constraint}) && AccountingGroup =!= undefined", ["User", "AccountingGroup"])
    except ToolError as exc:
        return set(), [f"Could not read the queues for the user's accounting groups: {exc}"]
    return {name for _, ad in found if (name := submitter_name(ad))}, list(failed.values())


@mcp.tool(annotations=READ_ONLY, tags={"pool", "read-only"})
def user_priority(owner: Annotated[str, OwnerField] = "me") -> dict[str, Any]:
    """Report fair-share priority from the negotiator. When more jobs wait than slots
    are free, the negotiator offers slots to users in order of effective priority,
    lowest (best) first. Effective priority is the real priority times a per-user
    factor that admins set. The real priority worsens with recent usage, which
    decays with a half-life of a day by default.

    Each row has the effective priority, the real priority and factor, CPUs in use
    now, total usage hours (both weighted by CPUs unless the pool weights slots
    otherwise), the user's idle, running and held jobs, and their rank among users
    with idle jobs. Rank 1 is offered slots first; for a user with no idle jobs,
    rank is where their next one would land. A user with no usage record yet has
    the best priority. A user who submits under accounting groups gets one row per
    group they have jobs queued in. 'all' lists every user with jobs in a queue now.
    Job counts come from the schedds' submitter ads, which can trail the queue by a
    few minutes. The negotiator's answer is cached for up to five minutes, and
    as_of says when it was read. If the negotiator does not answer, the last answer
    comes back with a warning."""
    log.info("user_priority owner=%s", owner)
    constraint, name = pool.owner_constraint(owner)
    table = priority_table()
    warnings = [table.warning] if table.warning else []
    if name is None:
        users = [user for user, counts in table.jobs.items() if sum(counts.values())]
    else:
        groups, failed = _group_submitters(constraint)
        warnings += failed
        users = [user for user in {*table.records, *table.jobs} if user.rsplit("@", 1)[0] == name or user in groups]
    rows = [priority_row(user, table) for user in users]
    rows.sort(key=lambda row: row.get("effective_priority", float("-inf")))

    out: dict[str, Any] = {
        "as_of": classads.ts(table.read_at),
        "users_competing": len(table.competing),
        "users": rows,
    }
    if not rows:
        out["note"] = (
            "No user has jobs in a queue."
            if name is None
            else f"The negotiator has no record of {name} and they have no jobs in a queue. "
            "A user's first jobs start at the best priority."
        )
    if warnings:
        out["warnings"] = warnings
    log.info("  -> %d rows, %d users competing", len(rows), len(table.competing))
    return out
