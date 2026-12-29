"""Inspect two incident rows. Never source a database URL from application defaults."""

import argparse
import asyncio
import json
import os
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

# No IDs or payloads from the affected deployment are shipped.
MATCH = """
FROM outbox_events e
WHERE e.aggregate_type='service' AND e.event_type='service.reconcile'
 AND e.created_at IN ('2026-12-29T06:13:29.861094Z','2026-12-29T06:13:30.234917Z')
 AND e.payload->>'reason'='created' AND e.payload->>'service_id'=e.aggregate_id::text
 AND e.payload->>'project_id' IS NOT NULL
 AND e.attempts=0 AND e.locked_by IS NULL AND e.locked_until IS NULL
 AND (e.last_error IS NULL OR e.last_error='QUARANTINED_NOT_SENT')
 AND NOT EXISTS (SELECT FROM projects p WHERE p.id::text=e.payload->>'project_id')
 AND NOT EXISTS (SELECT FROM model_services s WHERE s.id=e.aggregate_id)
 ORDER BY e.created_at
"""


async def review(dsn: str, action: str, backup: Path | None) -> int:
    from urllib.parse import urlsplit

    url = urlsplit(dsn)
    if (
        url.scheme not in {"postgres", "postgresql"}
        or not url.hostname
        or not url.port
        or not url.path.strip("/")
    ):
        raise ValueError("Explicit dedicated PostgreSQL DSN required")
    conn = await asyncpg.connect(dsn, command_timeout=5, server_settings={"timezone": "UTC"})
    try:
        async with conn.transaction(isolation="serializable", readonly=action == "inspect"):
            rows = await conn.fetch(
                "SELECT row_to_json(e)::text AS body "
                + MATCH
                + ("" if action == "inspect" else " FOR UPDATE OF e")
            )
            data = [json.loads(r["body"]) for r in rows]
            print("matched", len(data), "pending", sum(d["processed_at"] is None for d in data))
            if action == "inspect":
                return len(data)
            if backup is None or len(data) != 2 or data[0]["created_at"] == data[1]["created_at"]:
                raise RuntimeError("Expected exactly both timestamps and a private backup path")
            if action == "quarantine":
                if any(d["processed_at"] or d["last_error"] for d in data):
                    raise RuntimeError("Already processed")
                stamp = await conn.fetchval("SELECT to_json(transaction_timestamp())::text")
                body = json.dumps({"before": data, "stamp": json.loads(stamp)})
                with os.fdopen(
                    os.open(backup, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
                ) as f:
                    f.write(body)
                    f.flush()
                    os.fsync(f.fileno())
                await conn.execute(
                    "UPDATE outbox_events SET processed_at=transaction_timestamp(), "
                    "last_error='QUARANTINED_NOT_SENT' WHERE id=ANY($1::uuid[])",
                    [d["id"] for d in data],
                )
            elif action == "restore":
                snapshot = json.loads(await asyncio.to_thread(backup.read_text))
                expected = [
                    dict(d, processed_at=snapshot["stamp"], last_error="QUARANTINED_NOT_SENT")
                    for d in snapshot["before"]
                ]
                if not snapshot["stamp"] or data != expected:
                    raise RuntimeError("Changed since quarantine")
                await conn.execute(
                    "UPDATE outbox_events SET processed_at=NULL, last_error=NULL "
                    "WHERE id=ANY($1::uuid[])",
                    [d["id"] for d in data],
                )
            else:
                raise ValueError(action)
            return len(data)
    finally:
        await conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("inspect", "quarantine", "restore"), default="inspect")
    parser.add_argument("--backup", type=Path)
    args = parser.parse_args()
    asyncio.run(review(os.environ["OUTBOX_REVIEW_DSN"], args.action, args.backup))
