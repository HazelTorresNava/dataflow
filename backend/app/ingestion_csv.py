import csv
import hashlib
import io
import json
from typing import Any
from pydantic import ValidationError
from psycopg.types.json import Jsonb

from app.schemas import CsvRecordRow


def compute_payload_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def process_csv_ingestion(
    conn,
    source_id: str,
    run_id: str,
    csv_bytes: bytes,
) -> dict[str, Any]:
    text = csv_bytes.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))

    if not reader.fieldnames or "external_key" not in reader.fieldnames:
        raise ValueError("El CSV debe incluir la columna obligatoria 'external_key'.")

    rows_read = 0
    rows_inserted = 0
    rows_updated = 0
    rows_rejected = 0

    for row_number, raw_row in enumerate(reader, start=2):  # fila 1 = encabezado
        rows_read += 1
        cleaned = {
            (k.strip() if k else ""): (v.strip() if isinstance(v, str) else v)
            for k, v in raw_row.items()
        }

        try:
            validated = CsvRecordRow.model_validate(cleaned)
        except ValidationError as exc:
            rows_rejected += 1
            conn.execute(
                """
                INSERT INTO ingestion_errors (run_id, row_number, raw_payload, error_code, error_message)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    row_number,
                    Jsonb(cleaned),
                    "VALIDATION_ERROR",
                    exc.errors()[0]["msg"] if exc.errors() else str(exc),
                ),
            )
            continue

        payload_dict = validated.model_dump(mode="json")
        external_key = payload_dict.pop("external_key")
        payload_hash = compute_payload_hash(payload_dict)

        existing = conn.execute(
            """
            SELECT id, payload_hash
            FROM records
            WHERE source_id = %s AND external_key = %s
            """,
            (source_id, external_key),
        ).fetchone()

        if existing is None:
            conn.execute(
                """
                INSERT INTO records (source_id, run_id, external_key, payload_hash, data)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (source_id, run_id, external_key, payload_hash, Jsonb(payload_dict)),
            )
            rows_inserted += 1
        elif existing["payload_hash"] != payload_hash:
            conn.execute(
                """
                UPDATE records
                SET run_id = %s, payload_hash = %s, data = %s, ingested_at = NOW()
                WHERE id = %s
                """,
                (run_id, payload_hash, Jsonb(payload_dict), existing["id"]),
            )
            rows_updated += 1

    if rows_rejected == 0:
        status = "succeeded"
    elif rows_inserted > 0 or rows_updated > 0:
        status = "partial_success"
    else:
        status = "failed"

    conn.execute(
        """
        UPDATE ingestion_runs
        SET status = %s,
            rows_read = %s,
            rows_inserted = %s,
            rows_updated = %s,
            rows_rejected = %s,
            finished_at = NOW()
        WHERE id = %s
        """,
        (status, rows_read, rows_inserted, rows_updated, rows_rejected, run_id),
    )

    return {
        "run_id": run_id,
        "status": status,
        "rows_read": rows_read,
        "rows_inserted": rows_inserted,
        "rows_updated": rows_updated,
        "rows_rejected": rows_rejected,
    }