"""Execution engine interface + local dry-run executor.

HONEST SCOPE: there is no Spark cluster here. The local dry-run executor
validates the generated package (compiles Python, scans for credentials,
checks the CDC guardrail) and records an execution row labelled
executor='local_dry_run' with status 'dry_run_passed'/'dry_run_failed'.
Record counts are null — never invented. Real execution requires deploying
the generated code to Databricks/EMR/etc. and reporting results back via
POST /executions/{id}/report (future) or the orchestrator's own monitoring.
"""
from __future__ import annotations

import datetime as dt
from abc import ABC, abstractmethod

from sqlalchemy.orm import Session

from app.agents.generation import generate_package
from app.agents.models import PipelineSpec
from app.models import Execution


class ExecutionEngine(ABC):
    """Interface every executor implements."""

    name: str = "abstract"

    @abstractmethod
    def execute(self, db: Session, spec: PipelineSpec, pipeline_id: str | None) -> Execution:
        """Run (or dry-run) a pipeline and persist the execution record."""


class LocalDryRunExecutor(ExecutionEngine):
    """Validates the generated package locally; does not move any data."""

    name = "local_dry_run"

    def execute(self, db: Session, spec: PipelineSpec, pipeline_id: str | None) -> Execution:
        started = dt.datetime.now(dt.timezone.utc)
        result = generate_package(spec)
        errors = [i for i in result.validation if i.severity == "error"]
        execution = Execution(
            pipeline_id=pipeline_id,
            pipeline_name=spec.pipeline_name,
            source_system=spec.source_system,
            destination_system=spec.destination_system,
            status="dry_run_failed" if errors else "dry_run_passed",
            executor=self.name,
            started_at=started,
            ended_at=dt.datetime.now(dt.timezone.utc),
            records_extracted=None,  # unknown without real execution — not invented
            records_loaded=None,
            records_rejected=None,
            dq_score=None,
            error="; ".join(i.message for i in errors) if errors else None,
        )
        db.add(execution)
        db.commit()
        db.refresh(execution)
        return execution


def get_executor() -> ExecutionEngine:
    """Return the configured executor (only local dry-run exists today)."""
    return LocalDryRunExecutor()
