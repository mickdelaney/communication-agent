"""PostgreSQL connection and SQLAlchemy session setup for the prototype."""

import os

from sqlalchemy import URL, Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker


def _database_url() -> URL:
    return URL.create(
        drivername='postgresql+psycopg',
        username=os.getenv('POSTGRES_USER', 'communication_agent'),
        password=os.getenv('POSTGRES_PASSWORD', ''),
        host=os.getenv('POSTGRES_HOST', 'localhost'),
        port=int(os.getenv('POSTGRES_PORT', '5432')),
        database=os.getenv('POSTGRES_DB', 'communication_agent'),
    )


engine: Engine = create_engine(_database_url(), pool_pre_ping=True)
SessionLocal: sessionmaker[Session] = sessionmaker(bind=engine, expire_on_commit=False)


def initialize_database() -> None:
    """Create prototype tables. Replace with migrations as the schema grows."""
    import domain.models  # noqa: F401  # Register ORM models with Base.metadata.
    from domain.models import Base

    Base.metadata.create_all(engine)
