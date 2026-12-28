from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.integrations.celery.tasks import rewrite_series_short_ids_task as rewrite_task
from app.repositories.data_migration_repository import DataMigrationRepository
from tests.utils.migrations import load_migration

migration = load_migration("2026_12_21_1200-0b1e044e76aa_short_ids.py")
fill_migration = load_migration("2026_12_23_1200-bc7919069555_series_sample_fill_short_ids.py")

# Fork: turns the constraint of 0b1e044e76aa into a partial index, which the test database has from the models.
index_migration = load_migration("2026_12_28_1800-f11911bb1228_merge_heads_partial_source_short_id_index.py")

Step = Callable[[Callable[[], None]], None]
_START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def downgrade() -> None:
    index_migration.downgrade()  # fork: 0b1e044e76aa drops the constraint by name
    fill_migration.downgrade()
    migration.downgrade()


def upgrade() -> None:
    migration.upgrade()
    fill_migration.upgrade()
    index_migration.upgrade()  # fork


@pytest.fixture
def run(db: Session) -> Step:
    def _run(step: Callable[[], None]) -> None:
        with Operations.context(MigrationContext.configure(connection=db.connection())):
            step()
        db.expire_all()

    return _run


def old_user(db: Session, created_minutes: int) -> str:
    user_id = str(uuid4())
    db.execute(
        text('INSERT INTO "user" (id, created_at) VALUES (:id, :at)'),
        {"id": user_id, "at": _START + timedelta(minutes=created_minutes)},
    )
    return user_id


def old_source(db: Session, user_id: str | None, created_minutes: int) -> UUID:
    source_id = uuid4()
    db.execute(
        text(
            "INSERT INTO data_source (id, user_id, provider, device_model, created_at)"
            " VALUES (:id, :user, 'apple', :id, :at)"
        ),
        {"id": source_id, "user": user_id, "at": _START + timedelta(minutes=created_minutes)},
    )
    return source_id


def short_id(db: Session, table: str, row_id: UUID | str) -> int:
    return db.execute(text(f'SELECT short_id FROM "{table}" WHERE id = :id'), {"id": row_id}).scalar_one()


class TestShortIdsMigration:
    def test_existing_rows_are_numbered_in_creation_order_and_new_rows_continue(self, db: Session, run: Step) -> None:
        run(downgrade)
        later, earlier = old_user(db, 2), old_user(db, 1)
        second, first = old_source(db, later, 4), old_source(db, later, 3)
        users = db.execute(text('SELECT count(*) FROM "user"')).scalar_one()

        run(upgrade)

        assert short_id(db, "user", later) == short_id(db, "user", earlier) + 1
        numbers = db.execute(text('SELECT short_id FROM "user" ORDER BY short_id')).scalars().all()
        assert numbers == list(range(users))
        assert (short_id(db, "data_source", first), short_id(db, "data_source", second)) == (0, 1)
        assert short_id(db, "user", old_user(db, 5)) == users
        assert short_id(db, "data_source", old_source(db, later, 5)) == 2

    def test_a_user_without_sources_starts_its_sources_at_zero(self, db: Session, run: Step) -> None:
        run(downgrade)
        user_id = old_user(db, 1)

        run(upgrade)

        assert short_id(db, "data_source", old_source(db, user_id, 2)) == 0

    # begin fork: detached sources (AGENTS.md rule 41)
    def test_detached_sources_are_numbered_too_and_do_not_stop_the_upgrade(self, db: Session, run: Step) -> None:
        run(downgrade)
        user_id = old_user(db, 1)
        owned = [old_source(db, user_id, minutes) for minutes in (2, 3)]
        detached = [old_source(db, None, minutes) for minutes in (4, 5, 6)]

        run(upgrade)

        assert [short_id(db, "data_source", source_id) for source_id in owned] == [0, 1]
        assert [short_id(db, "data_source", source_id) for source_id in detached] == [0, 1, 2]
        owners = db.execute(text("SELECT count(*) FROM data_source WHERE user_id IS NULL")).scalar_one()
        assert owners == len(detached)
        # The detached ones used up none of the user's numbers.
        assert short_id(db, "data_source", old_source(db, user_id, 7)) == 2

    # end fork: detached sources

    def test_a_user_with_more_sources_than_short_ids_stops_the_upgrade(self, db: Session, run: Step) -> None:
        run(downgrade)
        user_id = old_user(db, 1)
        db.execute(
            text("""
                INSERT INTO data_source (id, user_id, provider, device_model)
                SELECT gen_random_uuid(), :user, 'apple', n::text FROM generate_series(1, 65537) n
            """),
            {"user": user_id},
        )

        with pytest.raises(RuntimeError, match="1 user\\(s\\) have more than 65536 data sources \\(up to 65537\\)"):
            run(upgrade)

    @pytest.mark.parametrize(("n", "expected"), [(0, 0), (32767, 32767), (32768, -1), (32769, -2), (65535, -32768)])
    def test_the_nth_short_id_continues_below_zero_past_the_maximum(self, db: Session, n: int, expected: int) -> None:
        assert db.execute(text("SELECT nth_short_id(:n, 32767)"), {"n": n}).scalar_one() == expected


def rewrite_recorded(db: Session) -> None:
    for name in (rewrite_task.MIGRATION, rewrite_task.STARTED):
        DataMigrationRepository().mark_completed(db, name)


def rewrite_markers(db: Session) -> list[str]:
    return list(db.execute(text("SELECT name FROM data_migration WHERE name LIKE 'series_short_ids%'")).scalars())


class TestFillShortIdsMigration:
    def test_a_downgrade_lets_the_rewrite_run_again(self, db: Session, run: Step) -> None:
        rewrite_recorded(db)

        run(fill_migration.downgrade)

        assert rewrite_markers(db) == []
        run(fill_migration.upgrade)

    def test_an_upgrade_runs_the_rewrite_again(self, db: Session, run: Step) -> None:
        run(fill_migration.downgrade)
        rewrite_recorded(db)

        run(fill_migration.upgrade)

        assert rewrite_markers(db) == []


# begin fork: partial index (AGENTS.md rule 41)
def source_short_id_index(db: Session) -> tuple[str, bool]:
    """The index's definition, and whether a constraint owns it."""
    return (
        db.execute(
            text("""
            SELECT pg_get_indexdef(i.oid), EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = i.oid)
            FROM pg_class i WHERE i.oid = to_regclass('uq_data_source_user_short_id')
        """)
        )
        .one()
        ._tuple()
    )


def share_short_id(db: Session, source_id: UUID) -> None:
    db.execute(text("UPDATE data_source SET short_id = 0 WHERE id = :id"), {"id": source_id})


class TestPartialIndexMigration:
    def test_upgrade_makes_it_partial_and_keeps_a_users_numbers_unique(self, db: Session, run: Step) -> None:
        run(index_migration.downgrade)

        run(index_migration.upgrade)

        definition, constraint = source_short_id_index(db)
        assert definition.startswith("CREATE UNIQUE INDEX")
        assert definition.endswith("(user_id, short_id) WHERE (user_id IS NOT NULL)")
        assert not constraint
        user_id = old_user(db, 1)
        old_source(db, user_id, 2)
        second = old_source(db, user_id, 3)
        with pytest.raises(IntegrityError, match="uq_data_source_user_short_id"), db.begin_nested():
            share_short_id(db, second)

    def test_downgrade_restores_the_constraint_with_equal_numbers_detached(self, db: Session, run: Step) -> None:
        sources = [old_source(db, old_user(db, minutes), minutes) for minutes in (1, 2)]
        db.execute(text("UPDATE data_source SET user_id = NULL WHERE id = ANY(:ids)"), {"ids": sources})
        assert [short_id(db, "data_source", source_id) for source_id in sources] == [0, 0]

        run(index_migration.downgrade)

        definition, constraint = source_short_id_index(db)
        assert definition.endswith("(user_id, short_id)")
        assert constraint
        assert [short_id(db, "data_source", source_id) for source_id in sources] == [0, 0]


# end fork: partial index
