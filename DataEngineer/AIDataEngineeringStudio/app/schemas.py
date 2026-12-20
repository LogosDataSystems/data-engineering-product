"""API request/response schemas (Pydantic). Secret values never appear here:
connection fields carry secret references (env:NAME etc.) only, validated
in the connections router against each connector's form schema."""
from __future__ import annotations

import datetime as dt

from pydantic import BaseModel, Field


class ConnectionCreate(BaseModel):
    name: str
    system: str
    role: str = "source"
    fields: dict[str, str] = Field(default_factory=dict)


class ConnectionOut(BaseModel):
    id: str
    name: str
    system: str
    role: str
    fields: dict[str, str]
    created_at: dt.datetime
    updated_at: dt.datetime


class TestConnectionRequest(BaseModel):
    system: str
    fields: dict[str, str] = Field(default_factory=dict)


class DiscoverRequest(BaseModel):
    system: str
    fields: dict[str, str] = Field(default_factory=dict)


class PipelineCreate(BaseModel):
    name: str
    spec: dict  # PipelineSpec payload; validated via app.agents.models


class PipelineOut(BaseModel):
    id: str
    name: str
    spec: dict
    created_at: dt.datetime
    updated_at: dt.datetime


class ExecutionOut(BaseModel):
    id: str
    pipeline_id: str | None
    pipeline_name: str
    source_system: str
    destination_system: str
    status: str
    executor: str
    started_at: dt.datetime | None
    ended_at: dt.datetime | None
    records_extracted: int | None
    records_loaded: int | None
    records_rejected: int | None
    dq_score: float | None
    error: str | None
    created_at: dt.datetime


class LineageOut(BaseModel):
    id: str
    pipeline_name: str
    source_system: str
    source_table: str
    source_column: str
    destination_system: str
    destination_table: str
    destination_column: str
    transformation: str | None
