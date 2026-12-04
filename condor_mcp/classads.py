"""Translate ClassAds into the plain dicts the model sees.

The hold-code table lives here too; status names come from htcondor2's JobStatus
enum. Hold rows give the numeric code next to its meaning. A status is given only
as its name, or as unknown(code) for a code the enum lacks.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

import classad2 as classad
from htcondor2 import JobStatus

# JobStatus code -> the lowercase name the model sees ("idle", "held", ...)
JOB_STATUS = {status.value: status.name.lower() for status in JobStatus}
STATUS_CODE = {name: code for code, name in JOB_STATUS.items()}

# HoldReasonCode -> plain language. Matches the table in the HTCondor manual
HOLD_CODES = {
    1: "user requested hold (condor_hold)",
    3: "the job's own periodic_hold / on_exit_hold expression became true",
    4: "the job's credentials are invalid",
    5: "a job policy expression evaluated to undefined",
    6: "failed to start the program (bad executable or permissions)",
    7: "the job's stdout file could not be opened",
    8: "the job's stdin file could not be opened",
    9: "the job's stdout stream could not be opened",
    10: "the job's stdin stream could not be opened",
    11: "internal HTCondor protocol error while transferring files",
    12: "output file transfer failed",
    13: "input file transfer failed (a file listed in transfer_input_files is missing or unreadable)",
    14: "the submit directory (initialdir) is missing or unreadable",
    15: "submitted on hold (hold = true in the submit file)",
    16: "input files are being spooled",
    17: "standard universe job is not compatible with the available condor_shadow",
    18: "internal HTCondor protocol error while transferring files",
    19: "the site's prepare-job hook failed",
    20: "the job missed its deferred execution time",
    21: "held by the execute machine",
    22: "unable to initialize the job event log",
    23: "failed to access the user account",
    24: "no compatible condor_shadow",
    25: "invalid cron settings",
    26: "held by pool-wide system policy",
    27: "the pool's system periodic policy evaluated to undefined",
    32: "input files exceed the pool's maximum transfer size",
    33: "output files exceed the pool's maximum transfer size",
    34: "job used more memory or disk than it requested",
    35: "container image is invalid",
    36: "job failed when sent the checkpoint signal it requested",
    37: "user error in the EC2 universe",
    38: "internal error in the EC2 universe",
    39: "administrator error in the EC2 universe",
    40: "connection problem in the EC2 universe",
    41: "server error in the EC2 universe",
    42: "instance potentially lost in the EC2 universe",
    43: "DAG pre-script failed",
    44: "DAG post-script failed",
    45: "test of the singularity/apptainer runtime failed before the job launched",
    46: "job exceeded its allowed runtime",
    47: "job exceeded its allowed execution time",
    48: "the site's shadow prepare-job hook asked for the job to be held",
}

# Job ad attribute holding the file of each kind of output, and the submit command that sets it
OUTPUT_FILES = {"stdout": ("Out", "output"), "stderr": ("Err", "error"), "log": ("UserLog", "log")}
OUTPUT_ATTRS = {kind: attr for kind, (attr, _) in OUTPUT_FILES.items()}

# One line per group of related attributes; fmt: off stops ruff from reflowing them
# fmt: off
# Attributes we ask the schedd for when describing one job in full
JOB_PROJECTION = [
    "ClusterId", "ProcId", "Owner", "JobStatus", "EnteredCurrentStatus",
    "Cmd", "Args", "Arguments", "Iwd",
    "QDate", "JobStartDate", "CompletionDate", "RemoteHost",
    "RequestCpus", "RequestMemory", "RequestDisk", "RequestGPUs",
    "MemoryUsage", "RemoteWallClockTime", "NumJobStarts",
    "HoldReason", "HoldReasonCode", "HoldReasonSubCode", "ReleaseReason",
    "ExitCode", "ExitBySignal", "ExitSignal", "LastRemoteHost", "RemoveReason", "LastHoldReason",
    *OUTPUT_ATTRS.values(), "TransferInput",
]

# Enough for one line per job in a listing
JOB_LIST_PROJECTION = [
    "ClusterId", "ProcId", "Owner", "JobStatus", "EnteredCurrentStatus",
    "Cmd", "Args", "Arguments", "QDate", "RemoteHost",
    "HoldReasonCode",
]

HELD_PROJECTION = [
    "ClusterId", "ProcId", "Owner", "Cmd", "Args", "Arguments",
    "EnteredCurrentStatus", "NumHolds",
    "HoldReason", "HoldReasonCode", "HoldReasonSubCode", "TransferInput",
]

# A job that has left the queue, as read from the schedd history
HISTORY_PROJECTION = [
    "ClusterId", "ProcId", "Owner", "JobStatus", "EnteredCurrentStatus",
    "Cmd", "Args", "Arguments", "QDate", "LastRemoteHost",
    "RemoteWallClockTime", "NumJobStarts",
    # The schedd adds ResidentSetSize, which MemoryUsage is computed from
    "RequestMemory", "MemoryUsage", "RequestDisk", "DiskUsage",
    "ExitCode", "ExitBySignal", "ExitSignal", "RemoveReason", "LastHoldReason",
]

# What job_output needs to find a job's files and explain a missing one
OUTPUT_PROJECTION = [
    "ClusterId", "ProcId", "Owner", "JobStatus", "NumJobStarts", "Iwd", *OUTPUT_ATTRS.values(),
    "ShouldTransferFiles", "StreamOut", "StreamErr",
]

# Slot attributes from the collector
SLOT_PROJECTION = [
    "Name", "Machine", "State", "Activity", "SlotType",
    "PartitionableSlot", "DynamicSlot",
    "Cpus", "Memory", "Disk", "GPUs",
    "TotalSlotCpus", "TotalSlotMemory", "TotalSlotGPUs",
    "GPUs_DeviceName", "CUDADeviceName", "RemoteOwner", "LoadAvg",
    "EnteredCurrentActivity",
    "TotalSlotDisk",
]
# fmt: on


def ts(value: Any) -> str | None:
    if not value:
        return None
    return datetime.fromtimestamp(int(value), tz=UTC).isoformat()


def get(ad: classad.ClassAd, attr: str, default: Any = None) -> Any:
    """ad.get() with expressions evaluated; Undefined/Error count as missing."""
    val = ad.get(attr)
    if isinstance(val, classad.ExprTree):
        val = ad.eval(attr)
    if val is None or isinstance(val, classad.Value):
        return default
    return val


def status_name(ad: classad.ClassAd) -> str:
    """The job's status as the model sees it: "idle", "held", ... or "unknown(code)"."""
    code = get(ad, "JobStatus")
    return JOB_STATUS.get(code, f"unknown({code})")


def command_line(ad: classad.ClassAd) -> str:
    args = get(ad, "Arguments") or get(ad, "Args")
    return " ".join(s for s in (get(ad, "Cmd"), args) if s)


def job_id(ad: classad.ClassAd) -> str:
    return f"{get(ad, 'ClusterId')}.{get(ad, 'ProcId')}"


def split_files(value: Any) -> list[str]:
    if not value:
        return []
    return [f.strip() for f in str(value).split(",") if f.strip()]


def requested(ad: classad.ClassAd) -> dict[str, Any]:
    """What a job asked for, in HTCondor's units."""
    return {
        "cpus": get(ad, "RequestCpus"),
        "memory_mb": get(ad, "RequestMemory"),
        "disk_kb": get(ad, "RequestDisk"),
        "gpus": get(ad, "RequestGPUs", 0),
    }


def job_files(ad: classad.ClassAd) -> dict[str, Any]:
    files = {kind: get(ad, attr) for kind, attr in OUTPUT_ATTRS.items()}
    return {**files, "transfer_input": split_files(get(ad, "TransferInput"))}


SLOT_RESOURCES = ("Cpus", "Memory", "Disk", "GPUs")


def slot_totals(ad: classad.ClassAd) -> dict[str, int]:
    """A slot's full size by resource, whether it is partitionable (TotalSlotX)
    or static (X). Site attribute names differ, so this is the one place to adapt."""
    return {res: int(get(ad, f"TotalSlot{res}", get(ad, res, 0)) or 0) for res in SLOT_RESOURCES}


def gpu_model(ad: classad.ClassAd) -> str | None:
    """The model of a slot's GPUs. Current HTCondor publishes it as GPUs_DeviceName.
    CUDADeviceName is the older name: some sites still define it as an alias of
    GPUs_DeviceName, which evaluates to nothing when only the alias is fetched."""
    return get(ad, "GPUs_DeviceName") or get(ad, "CUDADeviceName")


def site_attrs(ad: classad.ClassAd, attrs: Iterable[str]) -> dict[str, Any]:
    return {attr: get(ad, attr) for attr in attrs}


def hold_meaning(code: Any) -> str:
    """A hold code in plain language, from HOLD_CODES."""
    return HOLD_CODES.get(code, "see HoldReasonCode in the HTCondor manual")


def hold_info(ad: classad.ClassAd) -> dict[str, Any]:
    code = get(ad, "HoldReasonCode")
    return {
        "reason": get(ad, "HoldReason"),
        "code": code,
        "subcode": get(ad, "HoldReasonSubCode"),
        "meaning": hold_meaning(code),
    }


def exit_info(ad: classad.ClassAd) -> dict[str, Any]:
    """How a completed job's program exited."""
    return {
        "code": get(ad, "ExitCode"),
        "by_signal": bool(get(ad, "ExitBySignal", False)),
        "signal": get(ad, "ExitSignal"),
    }


def job_ending(ad: classad.ClassAd) -> dict[str, Any]:
    """How a job that left the queue (or is leaving it) ended: where it ran, and its
    exit or why it was removed. Empty for a job that has not ended."""
    status_code = get(ad, "JobStatus")
    out: dict[str, Any] = {}
    if status_code not in (JobStatus.COMPLETED, JobStatus.REMOVED):
        return out
    # LastRemoteHost is set once a slot is claimed, even if input transfer then fails
    # there. A job that ran, was evicted, and then failed on a second slot still names
    # that second slot: the ad keeps no record of the last slot it ran on (the event log does).
    if get(ad, "NumJobStarts", 0):
        out["ran_on"] = get(ad, "LastRemoteHost")
    if status_code == JobStatus.COMPLETED:
        out["exit"] = exit_info(ad)
    else:
        # A removed job is killed, so its exit fields describe the kill, not the program
        out["remove_reason"] = get(ad, "RemoveReason")
        if get(ad, "LastHoldReason"):  # often why it was removed: held, then given up on
            out["last_hold_reason"] = get(ad, "LastHoldReason")
    return out


def summarize_job(ad: classad.ClassAd, extra_attrs: Iterable[str] = ()) -> dict[str, Any]:
    status_code = get(ad, "JobStatus")
    out = {
        "job_id": job_id(ad),
        "owner": get(ad, "Owner"),
        "status": status_name(ad),
        "status_since": ts(get(ad, "EnteredCurrentStatus")),
        "command": command_line(ad),
        "submit_dir": get(ad, "Iwd"),
        "submitted_at": ts(get(ad, "QDate")),
        "started_at": ts(get(ad, "JobStartDate")),
        "running_on": get(ad, "RemoteHost"),
        "requested": requested(ad),
        "usage": {
            "memory_mb": get(ad, "MemoryUsage"),
            "wall_clock_s": get(ad, "RemoteWallClockTime"),
            "starts": get(ad, "NumJobStarts", 0),
        },
        "files": job_files(ad),
    }
    if status_code == JobStatus.HELD:
        out["hold"] = hold_info(ad)
    if get(ad, "ReleaseReason"):  # stays on the ad after a release, whatever the job did next
        out["last_release_reason"] = get(ad, "ReleaseReason")
    out.update(job_ending(ad))
    if "exit" in out:
        out["exit"]["completed_at"] = ts(get(ad, "CompletionDate"))
    extra = site_attrs(ad, extra_attrs)
    if extra:
        out["site"] = extra
    return out


def compact_job(ad: classad.ClassAd) -> dict[str, Any]:
    """One row of a job listing."""
    status_code = get(ad, "JobStatus")
    row = {
        "job_id": job_id(ad),
        "owner": get(ad, "Owner"),
        "status": status_name(ad),
        "status_since": ts(get(ad, "EnteredCurrentStatus")),
        "command": command_line(ad),
        "submitted_at": ts(get(ad, "QDate")),
    }
    if status_code == JobStatus.RUNNING:
        row["running_on"] = get(ad, "RemoteHost")
    if status_code == JobStatus.HELD:
        code = get(ad, "HoldReasonCode")
        row["hold_code"] = code
        row["hold_meaning"] = hold_meaning(code)
    return row


def held_job(ad: classad.ClassAd) -> dict[str, Any]:
    """One row of the held-jobs report."""
    row = {
        "job_id": job_id(ad),
        "owner": get(ad, "Owner"),
        "command": command_line(ad),
        "held_since": ts(get(ad, "EnteredCurrentStatus")),
        "times_held": get(ad, "NumHolds"),
        **hold_info(ad),
    }
    files = split_files(get(ad, "TransferInput"))
    if files:
        row["transfer_input"] = files
    return row


def finished_job(ad: classad.ClassAd) -> dict[str, Any]:
    """One row of the job history: how a job that left the queue ended."""
    row = {
        "job_id": job_id(ad),
        "owner": get(ad, "Owner"),
        "status": status_name(ad),
        "command": command_line(ad),
        "submitted_at": ts(get(ad, "QDate")),
        "finished_at": ts(get(ad, "EnteredCurrentStatus")),
        "starts": get(ad, "NumJobStarts", 0),
        "memory_mb": {"requested": get(ad, "RequestMemory"), "used": get(ad, "MemoryUsage")},
        "disk_kb": {"requested": get(ad, "RequestDisk"), "used": get(ad, "DiskUsage")},
    }
    if row["starts"]:  # counts a claimed slot even if input transfer then failed there
        row["wall_clock_s"] = get(ad, "RemoteWallClockTime")
    return {**row, **job_ending(ad)}


def priority_row(ad: classad.ClassAd) -> dict[str, Any]:
    """One user's record from the negotiator's accountant. Priority is the effective
    priority, the real priority times the factor. Usage is weighted by SLOT_WEIGHT, which
    is CPUs unless the pool sets otherwise; the unweighted counts are not reliable."""
    priority = float(get(ad, "Priority", 0))
    factor = float(get(ad, "PriorityFactor", 0))
    return {
        "user": get(ad, "Name"),
        "effective_priority": round(priority, 2),
        "real_priority": round(priority / factor, 3) if factor else None,
        "priority_factor": factor,
        "in_use": get(ad, "WeightedResourcesUsed", 0),
        "usage_hours": round(float(get(ad, "WeightedAccumulatedUsage", 0)) / 3600, 2),
    }


# RecentDaemonCoreDutyCycle, the share of the last few minutes the schedd spent busy, at
# which its load gets each name. Past 0.95 it is saturated: slow to start jobs and to answer.
SCHEDD_LOAD = [(0.95, "overloaded"), (0.80, "strained"), (0.50, "busy"), (0.0, "ok")]


def schedd_health(name: str, ad: classad.ClassAd | None) -> dict[str, Any]:
    """One schedd's load and job counts from its collector ad. Uses the recent duty cycle,
    not the lifetime DaemonCoreDutyCycle, which hides a schedd that is busy now."""
    if ad is None:
        return {"name": name, "note": "The collector has no ad for this schedd, so it may be down."}
    row: dict[str, Any] = {"name": name}
    duty = get(ad, "RecentDaemonCoreDutyCycle")
    if duty is not None:
        duty = max(float(duty), 0.0)  # derived as 1 - idle/cycle time, it can dip below 0
        row["duty_cycle"] = round(duty, 3)
        row["load"] = next(label for floor, label in SCHEDD_LOAD if duty >= floor)
    running, cap = get(ad, "TotalRunningJobs"), get(ad, "MaxJobsRunning")
    row["jobs"] = {"running": running, "idle": get(ad, "TotalIdleJobs"), "held": get(ad, "TotalHeldJobs")}
    row["max_running"] = cap
    row["at_cap"] = running is not None and cap is not None and running >= cap
    if row["at_cap"]:
        row["note"] = "At its MaxJobsRunning cap: no more of its jobs start until running ones end."
    return row


def summarize_slot(ad: classad.ClassAd, extra_attrs: Iterable[str] = ()) -> dict[str, Any]:
    """One row of the per-slot pool listing."""
    row = {
        "name": get(ad, "Name"),
        "machine": get(ad, "Machine"),
        "state": get(ad, "State"),
        "activity": get(ad, "Activity"),
        "slot_type": get(ad, "SlotType"),
        "cpus": get(ad, "Cpus"),
        "memory_mb": get(ad, "Memory"),
        "disk_kb": get(ad, "Disk"),
        "gpus": get(ad, "GPUs"),
        "gpu_model": gpu_model(ad),
        "claimed_by": get(ad, "RemoteOwner"),
        "load_avg": get(ad, "LoadAvg"),
        "since": ts(get(ad, "EnteredCurrentActivity")),
    }
    extra = site_attrs(ad, extra_attrs)
    if extra:
        row["site"] = extra
    return row
