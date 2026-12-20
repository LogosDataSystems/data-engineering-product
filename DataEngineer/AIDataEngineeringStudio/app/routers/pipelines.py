"""Pipeline CRUD, architecture recommendation, generation, ZIP download,
validation, optimization, and dry-run execution."""
from __future__ import annotations

import io
import json
import zipfile

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import ValidationError
from sqlalchemy.orm import Session

from app.agents.agents import (ArchitectureInput, ArchitectureRecommendationAgent,
                               SchemaMappingAgent, SchemaMappingInput)
from app.agents.generation import generate_package
from app.agents.models import PipelineSpec
from app.auth import require_role
from app.db import get_db
from app.execution import get_executor
from app.models import AuditLog, LineageRecord, Pipeline
from app.schemas import ExecutionOut, PipelineCreate, PipelineOut

router = APIRouter(prefix="/pipelines", tags=["pipelines"])


def _parse_spec(raw: dict) -> PipelineSpec:
    """Validate a raw dict as PipelineSpec or raise 422."""
    try:
        return PipelineSpec(**raw)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors())


def _to_out(row: Pipeline) -> PipelineOut:
    return PipelineOut(id=row.id, name=row.name, spec=json.loads(row.spec_json),
                       created_at=row.created_at, updated_at=row.updated_at)


def _record_lineage(db: Session, spec: PipelineSpec, pipeline_id: str | None) -> None:
    """Persist column-level lineage from the spec's mappings."""
    for mapping in spec.mappings:
        db.add(LineageRecord(
            pipeline_id=pipeline_id, pipeline_name=spec.pipeline_name,
            source_system=spec.source_system, source_table=spec.source_table,
            source_column=mapping.source_column,
            destination_system=spec.destination_system,
            destination_table=spec.destination_table,
            destination_column=mapping.destination_column,
            transformation=mapping.transformation,
        ))
    db.commit()


@router.post("", response_model=PipelineOut, dependencies=[Depends(require_role("engineer"))])
def create_pipeline(payload: PipelineCreate, request: Request, db: Session = Depends(get_db)):
    """Save a pipeline design and its lineage."""
    spec = _parse_spec(payload.spec)
    row = Pipeline(name=payload.name, spec_json=spec.model_dump_json())
    db.add(row)
    db.commit()
    db.refresh(row)
    _record_lineage(db, spec, row.id)
    db.add(AuditLog(actor_role=getattr(request.state, "actor_role", "unknown"),
                    action="pipeline.create", resource=row.id))
    db.commit()
    return _to_out(row)


@router.get("", response_model=list[PipelineOut], dependencies=[Depends(require_role("viewer"))])
def list_pipelines(db: Session = Depends(get_db)):
    """List saved pipelines."""
    return [_to_out(r) for r in db.query(Pipeline).order_by(Pipeline.created_at).all()]


@router.get("/{pipeline_id}", response_model=PipelineOut, dependencies=[Depends(require_role("viewer"))])
def get_pipeline(pipeline_id: str, db: Session = Depends(get_db)):
    """Fetch one pipeline."""
    row = db.get(Pipeline, pipeline_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Pipeline not found")
    return _to_out(row)


@router.delete("/{pipeline_id}", dependencies=[Depends(require_role("admin"))])
def delete_pipeline(pipeline_id: str, db: Session = Depends(get_db)):
    """Delete a pipeline (admin only)."""
    row = db.get(Pipeline, pipeline_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Pipeline not found")
    db.delete(row)
    db.commit()
    return {"deleted": pipeline_id}


@router.post("/recommend-architecture", dependencies=[Depends(require_role("viewer"))])
def recommend_architecture(spec_dict: dict):
    """ETL/ELT/Streaming/Hybrid recommendation with reasoning (rule-based)."""
    spec = _parse_spec(spec_dict)
    agent = ArchitectureRecommendationAgent()
    return agent.run(ArchitectureInput(
        source_system=spec.source_system, destination_system=spec.destination_system,
        load_strategy=spec.load_strategy, industry_context=spec.industry_context,
    )).model_dump()


@router.post("/map-schema", dependencies=[Depends(require_role("viewer"))])
def map_schema(payload: dict):
    """Recommend column mappings + type conversions with warnings.

    Body: {"source_columns": [SchemaColumn...], "destination_columns": [...]}.
    """
    from app.agents.models import SchemaColumn

    source = [SchemaColumn(**c) for c in payload.get("source_columns", [])]
    destination = [SchemaColumn(**c) for c in payload.get("destination_columns", [])]
    return SchemaMappingAgent().run(SchemaMappingInput(source_columns=source, destination_columns=destination)).model_dump()


@router.post("/generate", dependencies=[Depends(require_role("engineer"))])
def generate(spec_dict: dict):
    """Generate the full artifact package (files + validation) as JSON."""
    spec = _parse_spec(spec_dict)
    result = generate_package(spec)
    return result.model_dump()


@router.post("/generate.zip", dependencies=[Depends(require_role("engineer"))])
def generate_zip(spec_dict: dict):
    """Generate the package as a downloadable ZIP."""
    spec = _parse_spec(spec_dict)
    result = generate_package(spec)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for generated in result.files:
            archive.writestr(generated.name, generated.content)
    buffer.seek(0)
    filename = f"{spec.pipeline_name.replace(' ', '_').lower()}.zip"
    return StreamingResponse(
        buffer, media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.post("/validate", dependencies=[Depends(require_role("viewer"))])
def validate(spec_dict: dict):
    """Static validation only: Python compile + credential scan + guardrails."""
    spec = _parse_spec(spec_dict)
    result = generate_package(spec)
    return {"valid": not any(i.severity == "error" for i in result.validation),
            "issues": [i.model_dump() for i in result.validation]}


@router.post("/{pipeline_id}/execute", response_model=ExecutionOut,
             dependencies=[Depends(require_role("engineer"))])
def execute_pipeline(pipeline_id: str, db: Session = Depends(get_db)):
    """Dry-run execute a saved pipeline (local validation; no data moves)."""
    row = db.get(Pipeline, pipeline_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Pipeline not found")
    spec = _parse_spec(json.loads(row.spec_json))
    execution = get_executor().execute(db, spec, pipeline_id=row.id)
    return ExecutionOut(**{c.name: getattr(execution, c.name)
                            for c in execution.__table__.columns})
