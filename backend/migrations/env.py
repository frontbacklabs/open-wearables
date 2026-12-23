from logging.config import fileConfig

from alembic import context
from sqlalchemy import UUID, Connection, String, Table, engine_from_config, event, pool

from app.config import settings
from app.database import BaseDbModel
from app.extensions.migrations import is_core_object

config = context.config
# db_uri percent-encodes the password; escape % so ConfigParser interpolation
# doesn't treat it as interpolation syntax (get_main_option un-escapes it).
config.set_main_option("sqlalchemy.url", settings.db_uri.replace("%", "%%"))

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = BaseDbModel.metadata


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode.

    This configures the context with just a URL
    and not an Engine, though an Engine is acceptable
    here as well.  By skipping the Engine creation
    we don't even need a DBAPI to be available.

    Calls to context.execute() here emit the given string to the
    script output.

    """
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        include_name=is_core_object,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode.

    In this scenario we need to create an Engine
    and associate a connection with the context.

    """
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
        hide_parameters=True,
    )

    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            include_name=is_core_object,
        )

        with context.begin_transaction():
            context.run_migrations()


def _firebase_legal_acceptance(table: Table, connection: Connection, **kwargs: object) -> None:
    # Upstream 3c9e8b1f4d27 creates the FK inline. A later revision is too
    # late to match the fork's VARCHAR user.id, so adapt only this CREATE.
    if table.name == "legal_acceptance" and isinstance(table.c.user_id.type, UUID):
        table.c.user_id.type = String(255)


event.listen(Table, "before_create", _firebase_legal_acceptance)
try:
    if context.is_offline_mode():
        run_migrations_offline()
    else:
        run_migrations_online()
finally:
    event.remove(Table, "before_create", _firebase_legal_acceptance)
