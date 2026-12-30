import importlib.util
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError
from typer.testing import CliRunner

from api.schemas.orbit import (
    PolicyApplication,
    PolicyProposal,
    PolicyReference,
    PolicyRollback,
    SnapshotBody,
    SnapshotQuality,
)
from api.services.orbit_snapshot import _Aliases
from cli import __main__ as cli
from models.scheduling import SchedulerPolicyRevision
from scheduler.policies import _taints_tolerated, labels_match

_VALUE = st.sampled_from(["blue", "zone-1", "value-1", "计算节点", ""])
_LABELS = st.dictionaries(_VALUE, _VALUE)
_CONSTRAINT = st.fixed_dictionaries(
    {},
    optional={
        "key": _VALUE,
        "value": _VALUE,
        "effect": st.sampled_from(["NoSchedule", "PreferNoSchedule", "NoExecute"]),
    },
)


@given(_LABELS, _LABELS, st.lists(_CONSTRAINT, max_size=4), st.lists(_CONSTRAINT, max_size=4))
def test_projection_preserves_placement_constraints(
    required: dict[str, str],
    offered: dict[str, str],
    taints: list[dict[str, str]],
    tolerations: list[dict[str, str]],
) -> None:
    aliases = _Aliases()
    assert labels_match(required, offered) == labels_match(
        aliases.labels(required),
        aliases.labels(offered),
    )
    assert _taints_tolerated(tuple(taints), tuple(tolerations)) == _taints_tolerated(
        tuple(aliases.constraints(taints)),
        tuple(aliases.constraints(tolerations)),
    )


@pytest.mark.parametrize(
    "invalid",
    [
        {"policy": "mini-spread"},
        {"policy": "fit"},
        {"policy": "spread", "params": {}},
        {"policy": "spread", "project_id": "another-project"},
        {"policy": "spread", "code": "not executable"},
        {"expected_version": -1},
        {"expected_version": False},
        {"expected_version": "0"},
        {"request_id": "not-a-uuid"},
        {"experiment_id": "../other"},
        {"experiment_id": "x" * 65},
        {"snapshot_digest": "F" * 64},
        {"snapshot_digest": "a" * 63},
        {"confirm": False},
        {"confirm": 1},
        {"confirm": "true"},
    ],
)
def test_policy_schema_rejects_ambiguous_commands(invalid: dict[str, object]) -> None:
    change = {
        "policy": "spread",
        "expected_version": 0,
        "request_id": str(uuid.uuid4()),
        "experiment_id": "example-1",
        "snapshot_digest": "a" * 64,
        "confirm": True,
    }
    with pytest.raises(ValidationError):
        PolicyApplication.model_validate(change | invalid)


def test_preview_and_rollback_require_distinct_intent() -> None:
    change = {
        "policy": "spread",
        "expected_version": 1,
        "request_id": str(uuid.uuid4()),
        "experiment_id": "example-1",
        "snapshot_digest": "b" * 64,
        "confirm": True,
    }
    with pytest.raises(ValidationError):
        PolicyProposal.model_validate(change)
    with pytest.raises(ValidationError):
        PolicyRollback.model_validate(change)
    del change["policy"]
    assert PolicyRollback.model_validate(change).confirm
    del change["confirm"]
    with pytest.raises(ValidationError):
        PolicyRollback.model_validate(change)


def test_new_table_migration_is_reversible_and_preserves_business_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = Path(__file__).parents[2] / "migrations/versions/0019_scheduler_policy_revisions.py"
    spec = importlib.util.spec_from_file_location("orbit_policy_migration", path)
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    assert migration.down_revision == "0018_k8s_batch_node_placement"
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'migrate.sqlite3'}")
    project = uuid.uuid4()
    with engine.begin() as conn:
        metadata = sa.MetaData()
        projects = sa.Table("projects", metadata, sa.Column("id", sa.Uuid, primary_key=True))
        sa.Table("users", metadata, sa.Column("id", sa.Uuid, primary_key=True))
        metadata.create_all(conn)
        conn.execute(projects.insert().values(id=project))
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(conn)))
        migration.upgrade()
        name = SchedulerPolicyRevision.__tablename__
        inspection = sa.inspect(conn)
        columns = {c["name"] for c in inspection.get_columns(name)}
        assert columns == set(SchedulerPolicyRevision.__table__.columns.keys())
        assert inspection.get_pk_constraint(name)["constrained_columns"] == [
            "project_id",
            "version",
        ]
        assert inspection.get_unique_constraints(name)[0]["column_names"] == [
            "project_id",
            "request_id",
        ]
        migration.downgrade()
        assert set(sa.inspect(conn).get_table_names()) == {"projects", "users"}
        migration.upgrade()
        assert conn.scalar(sa.select(projects.c.id)) == project
    engine.dispose()


@pytest.mark.parametrize("fake", [False, True])
def test_snapshot_cli_checks_source_digest_and_preserves_existing_files(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fake: bool
) -> None:
    body = SnapshotBody(
        snapshot_id=uuid.uuid4(),
        captured_at=datetime.now(UTC),
        producer="mini/example",
        source="FAKE_RUNTIME" if fake else "MINI",
        policy=PolicyReference(
            policy="spread", version=1, mode="global", aging_interval_seconds=60
        ),
        tasks=[],
        workers=[],
        quality=SnapshotQuality(missing=["无拓扑"]),
    )
    payload = body.model_dump(mode="json") | {"digest": body.content_digest()}
    calls = []

    def request(method: str, path: str) -> dict[str, object]:
        calls.append((method, path))
        return payload

    monkeypatch.setattr(cli, "_request", request)
    runner = CliRunner()
    output = tmp_path / "项目 快照.json"
    args = ["orbit", "snapshot", "--output", str(output)] + (["--fake"] if fake else [])
    result = runner.invoke(cli.app, args)
    assert result.exit_code == 0, result.output
    assert calls == [("GET", "/api/v1/orbit/snapshot" + ("/fake" if fake else ""))]
    assert json.loads(output.read_text("utf-8")) == payload
    assert runner.invoke(cli.app, args).exit_code == 1
    assert json.loads(output.read_text("utf-8")) == payload
    bad = tmp_path / "invalid.json"
    args[3] = str(bad)
    payload["digest"] = "0" * 64
    assert runner.invoke(cli.app, args).exit_code == 1
    assert not bad.exists()
    payload["digest"] = body.content_digest()
    swapped = args[:-1] if fake else [*args, "--fake"]
    assert runner.invoke(cli.app, swapped).exit_code == 1
    assert not bad.exists()
