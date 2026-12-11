import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from de_agent.api.routes import router

raw_origins = os.environ.get("CORS_ORIGINS", "*")
allow_origins = [o.strip() for o in raw_origins.split(",") if o.strip()] or ["*"]

app = FastAPI(
    title="Data Engineering Agent (de-agent-v2) Gateway",
    description="Enterprise-grade Stage 1 -> 4 Gate Chain, Graph Analyzer, SQL Linter, dbt 1.8+ TDD Synthesizer & RBAC GitOps Release Gate",
    version="2.0.0",
    # Authorization-only service: no OAuth/login flows, so no Swagger OAuth2 redirect route either.
    swagger_ui_oauth2_redirect_url=None,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=allow_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(router, prefix="/api")


@app.get("/health")
def health():
    return {
        "status": "HEALTHY",
        "service": "de-agent-v2-backend",
        "stage_max": "Stage 4",
        "stages": [
            "Stage 1: Pydantic v2 Contract & PII Gate",
            "Stage 2: Graph, Strategy & dbt Synthesis Gate",
            "Stage 3: SQL Synthesis, SQL Linter & dbt Unit Tests",
            "Stage 4: RBAC Production Approval & GitOps Release Gate",
        ],
        "rbac": "authorization-only (trusted upstream proxy headers)",
    }
