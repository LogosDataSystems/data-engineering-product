"""AI Enterprise Data Engineering Studio — backend entry point.

Run locally:  uvicorn app.main:app --reload --port 8000
Docs:         http://localhost:8000/docs
"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.db import init_db
from app.routers import connections, health, metadata, monitoring, pipelines

@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield


app = FastAPI(
    lifespan=lifespan,
    title="AI Enterprise Data Engineering Studio API",
    version="3.0.0-local",
    description=(
        "Backend for the AI Enterprise Data Engineering Studio: connector "
        "registry, secret references, metadata discovery, schema mapping, "
        "architecture recommendation, code generation, validation, lineage, "
        "optimization, and execution records. Local build — live execution "
        "requires deployment (see README honest-scope section)."
    ),
)

# Local development CORS for the studio frontend; tighten before deployment.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://localhost:5173"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(health.router)
app.include_router(connections.router)
app.include_router(metadata.router)
app.include_router(pipelines.router)
app.include_router(monitoring.router)
