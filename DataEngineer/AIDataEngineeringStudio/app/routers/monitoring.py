"""Executions history, lineage queries, optimization report."""
from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from app.agents.generation import generate_package
from app.agents.models import PipelineSpec
from app.auth import require_role
from app.db import get_db
from app.models import Execution, LineageRecord
from app.schemas import ExecutionOut, LineageOut

router = APIRouter(tags=["monitoring"])


def _execution_out(row: Execution) -> ExecutionOut:
    return ExecutionOut(**{c.name: getattr(row, c.name) for c in row.__table__.columns})


@router.get("/executions", response_model=list[ExecutionOut],
            dependencies=[Depends(require_role("viewer"))])
def list_executions(db: Session = Depends(get_db), limit: int = 100):
    """Execution history, newest first."""
    rows = (db.query(Execution).order_by(Execution.created_at.desc())
            .limit(min(limit, 500)).all())
    return [_execution_out(r) for r in rows]


@router.get("/executions/{execution_id}", response_model=ExecutionOut,
            dependencies=[Depends(require_role("viewer"))])
def get_execution(execution_id: str, db: Session = Depends(get_db)):
    """One execution record."""
    row = db.get(Execution, execution_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Execution not found")
    return _execution_out(row)


@router.get("/lineage", response_model=list[LineageOut],
            dependencies=[Depends(require_role("viewer"))])
def list_lineage(db: Session = Depends(get_db), pipeline_name: str | None = None):
    """Column-level lineage records, optionally filtered by pipeline name."""
    query = db.query(LineageRecord)
    if pipeline_name:
        query = query.filter(LineageRecord.pipeline_name == pipeline_name)
    rows = query.order_by(LineageRecord.created_at).all()
    return [LineageOut(**{c.name: getattr(r, c.name)
                           for c in r.__table__.columns if c.name in LineageOut.model_fields})
            for r in rows]


@router.post("/optimization/report", dependencies=[Depends(require_role("viewer"))])
def optimization_report(spec_dict: dict):
    """Rule-based Spark tuning + labelled approximate cost report (markdown)."""
    spec = PipelineSpec(**spec_dict)
    result = generate_package(spec)
    for generated in result.files:
        if generated.name == "optimization-report.md":
            return {"pipeline_name": spec.pipeline_name, "report_markdown": generated.content}
    raise HTTPException(status_code=500, detail="Optimization report not generated")
