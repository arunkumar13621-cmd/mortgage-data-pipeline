"""Run the pipeline as a small DAG: each task declares what it depends on, runs with
retries and backoff, and is timed and logged. A failure stops the run, writes a
'failed' manifest, and nothing downstream (like gold) is published."""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable

from .analysis import run_analysis
from .common import RunContext, retry
from .edits import run_edits
from .gold import build_gold
from .governance import apply_governance
from .ingest import ingest_bronze, load_current_bronze, verify_source
from .lineage import build_lineage, write_manifest
from .reconcile import reconcile
from .schema_check import check_header
from .silver import build_silver, monitor_thresholds


@dataclass
class Task:
    name: str
    fn: Callable[[RunContext], object]
    deps: list[str] = field(default_factory=list)
    retries: int | None = None  # None = use the default from config


def _load_bronze(ctx: RunContext):
    ctx.state["_bronze"] = load_current_bronze(ctx)
    return {"rows": ctx.state["_bronze"].num_rows}


TASKS = [
    Task("verify_source", verify_source),
    Task("check_schema", check_header, ["verify_source"], retries=0),
    Task("ingest_bronze", ingest_bronze, ["check_schema"], retries=0),
    Task("load_bronze", _load_bronze, ["ingest_bronze"]),
    Task("run_edits", lambda c: run_edits(c, c.state["_bronze"]), ["load_bronze"], retries=0),
    Task("build_silver", lambda c: build_silver(c, c.state["_bronze"]), ["run_edits"], retries=0),
    Task("monitor_thresholds", monitor_thresholds, ["build_silver"], retries=0),
    Task("reconcile_silver", lambda c: reconcile(c, c.state["_bronze"]), ["monitor_thresholds"], retries=0),
    Task("build_gold", build_gold, ["reconcile_silver"], retries=0),
    Task("reconcile_gold", lambda c: reconcile(c, c.state["_bronze"]), ["build_gold"], retries=0),
    Task("apply_governance", apply_governance, ["reconcile_gold"], retries=0),
    Task("run_analysis", run_analysis, ["apply_governance"], retries=0),
    Task("write_lineage", build_lineage, ["run_analysis"], retries=0),
]


def topological(tasks: list[Task]) -> list[Task]:
    done, order, by_name = set(), [], {t.name: t for t in tasks}

    def visit(t: Task, path: tuple = ()):
        if t.name in path:
            raise ValueError(f"cycle in task graph at {t.name}")
        if t.name in done:
            return
        for d in t.deps:
            visit(by_name[d], path + (t.name,))
        done.add(t.name)
        order.append(t)

    for t in tasks:
        visit(t)
    return order


def run_pipeline(config_path: str = "config/pipeline.yaml", force: bool = False, ctx: RunContext | None = None,
                 tasks: list[Task] | None = None) -> dict:
    ctx = ctx or RunContext(config_path=config_path, force=force)
    default_retries = ctx.cfg["run"]["retries"]
    backoff = ctx.cfg["run"]["backoff_seconds"]
    ctx.state["tasks"] = []
    ctx.log("run_started", pipeline=ctx.cfg["pipeline_name"], version=ctx.cfg["pipeline_version"], force=force)
    for task in topological(tasks or TASKS):
        start = time.perf_counter()
        retries = default_retries if task.retries is None else task.retries
        ctx.log("task_started", task=task.name)
        try:
            retry(lambda: task.fn(ctx), retries, backoff, ctx, task.name)
        except Exception as exc:
            secs = round(time.perf_counter() - start, 2)
            ctx.state["tasks"].append({"task": task.name, "status": "failed", "seconds": secs})
            ctx.log("task_failed", level="ERROR", task=task.name, error=repr(exc))
            write_manifest(ctx, status="failed", error=f"{task.name}: {exc}")
            ctx.log("run_failed", level="ERROR", failed_task=task.name)
            raise
        secs = round(time.perf_counter() - start, 2)
        ctx.state["tasks"].append({"task": task.name, "status": "ok", "seconds": secs})
        ctx.log("task_finished", task=task.name, seconds=secs)
    manifest = write_manifest(ctx, status="succeeded")
    ctx.log("run_succeeded", seconds=round(sum(t["seconds"] for t in ctx.state["tasks"]), 2))
    return manifest
