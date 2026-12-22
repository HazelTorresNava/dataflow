import os
from fastapi import FastAPI, File, Header, HTTPException, UploadFile
from psycopg.errors import UniqueViolation

from app.db import get_conn
from app.ingestion_csv import process_csv_ingestion
from app.schemas import SourceCreate


app = FastAPI(title="DataFlow API", version="0.1.0")

@app.get("/health")
def health() -> dict[str, str]:
    try:
        with get_conn() as conn:
            conn.execute("SELECT 1;")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"db unavailable: {exc}") from exc
    return {"status": "ok", "db": "up"}


@app.post("/sources", status_code=201)
def create_source(payload: SourceCreate) -> dict:
    try:
        with get_conn() as conn:
            row = conn.execute(
                """
                INSERT INTO data_sources (name, source_type, schema_version)
                VALUES (%s, %s, %s)
                RETURNING id, name, source_type, schema_version, is_active, created_at
                """,
                (payload.name, payload.source_type, payload.schema_version),
            ).fetchone()
            conn.commit()
            return row
    except UniqueViolation:
        raise HTTPException(status_code=409, detail="Ya existe una fuente con ese nombre.")


@app.get("/sources")
def list_sources() -> list[dict]:
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT id, name, source_type, schema_version, is_active, created_at
            FROM data_sources
            ORDER BY created_at DESC
            """
        ).fetchall()
        return rows


@app.post("/sources/{source_id}/ingest-csv")
async def ingest_csv(
    source_id: str,
    file: UploadFile = File(...),
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
) -> dict:
    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="El archivo CSV está vacío.")

    with get_conn() as conn:
        source = conn.execute(
            "SELECT id FROM data_sources WHERE id = %s",
            (source_id,),
        ).fetchone()
        if not source:
            raise HTTPException(status_code=404, detail="Fuente no encontrada.")

        existing_run = conn.execute(
            """
            SELECT id, status, rows_read, rows_inserted, rows_updated, rows_rejected
            FROM ingestion_runs
            WHERE source_id = %s AND idempotency_key = %s
            """,
            (source_id, idempotency_key),
        ).fetchone()
        if existing_run:
            return {"idempotent_replay": True, **existing_run}

        run = conn.execute(
            """
            INSERT INTO ingestion_runs (source_id, idempotency_key, status, started_at)
            VALUES (%s, %s, 'running', NOW())
            RETURNING id
            """,
            (source_id, idempotency_key),
        ).fetchone()
        run_id = str(run["id"])

        try:
            result = process_csv_ingestion(conn, source_id, run_id, content)
            conn.commit()
            return {"idempotent_replay": False, **result}
        except ValueError as exc:
            conn.execute(
                """
                UPDATE ingestion_runs
                SET status = 'failed', error_summary = %s, finished_at = NOW()
                WHERE id = %s
                """,
                (str(exc), run_id),
            )
            conn.commit()
            raise HTTPException(status_code=400, detail=str(exc))