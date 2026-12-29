"""Import a single trusted kubelet observation. Never fall back to the service DSN."""

import argparse
import asyncio
import os
from pathlib import Path

from core.database import Database
from core.runtime_profiles import RuntimeProfileCatalog
from repositories.podresources import AllocationEvidence, record_pod_resources
from repositories.reservations import AllocationObservationConflict


async def ingest(
    db: Database,
    evidence: AllocationEvidence,
    catalog: RuntimeProfileCatalog,
    *,
    apply: bool = False,
) -> str:
    async with db.session() as session:
        changed = await record_pod_resources(session, evidence, catalog)
        if not apply:
            await session.rollback()
            return "would_record" if changed else "unchanged"
        await session.commit()
        return "recorded" if changed else "unchanged"


async def _run(
    dsn: str, evidence: AllocationEvidence, catalog: RuntimeProfileCatalog, apply: bool
) -> str:
    db = Database(dsn)
    try:
        async with asyncio.timeout(10):
            return await ingest(db, evidence, catalog, apply=apply)
    finally:
        await db.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--manifest", type=Path, default=Path("runtime_profiles/manifest.json"))
    parser.add_argument("--apply", action="store_true", help="commit the validated allocation")
    args = parser.parse_args(argv)
    dsn = os.environ.get("MINI_PODRESOURCES_DSN", "")
    if not dsn.startswith("postgresql+asyncpg://"):
        print("unknown: explicit MINI_PODRESOURCES_DSN required (postgresql+asyncpg)")
        return 2
    try:
        with args.evidence.open("rb") as stream:
            raw = stream.read(65537)
        if len(raw) > 65536:
            raise ValueError("oversized evidence")
        evidence = AllocationEvidence.model_validate_json(raw)
        catalog = RuntimeProfileCatalog.from_path(args.manifest)
        result = asyncio.run(_run(dsn, evidence, catalog, args.apply))
    except AllocationObservationConflict as exc:
        print(f"unknown: {exc}")
        return 1
    except Exception as exc:
        # Driver errors and validation details can include credentials or the input.
        print(f"unknown: {type(exc).__name__}")
        return 2
    print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
