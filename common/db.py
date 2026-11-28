from collections.abc import Generator

from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from common.config import settings


# --------------------------------------------------
# Database Engine
# --------------------------------------------------

engine = create_engine(
    settings.DATABASE_URL,

    # Connection pool
    pool_size=settings.DB_POOL_SIZE,
    max_overflow=settings.DB_MAX_OVERFLOW,
    pool_timeout=settings.DB_POOL_TIMEOUT,
    pool_recycle=settings.DB_POOL_RECYCLE,

    # Connection reliability
    pool_pre_ping=True,

    # SQL logging
    echo=settings.DB_ECHO,
)


# --------------------------------------------------
# Session Factory
# --------------------------------------------------

SessionLocal = sessionmaker(
    bind=engine,
    class_=Session,
    autocommit=False,
    autoflush=False,
    expire_on_commit=False,
)


# --------------------------------------------------
# Database Dependency
# --------------------------------------------------

def get_db() -> Generator[Session, None, None]:
    """
    Create a database session for one unit of work.

    - Creates a session.
    - Provides it to the caller.
    - Rolls back if an exception occurs.
    - Always closes the session.
    """

    db = SessionLocal()

    try:
        yield db

    except Exception:
        db.rollback()
        raise

    finally:
        db.close()


# --------------------------------------------------
# Database Health Check
# --------------------------------------------------

def check_database_connection() -> bool:
    """
    Check whether PostgreSQL is reachable.
    """

    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        return True

    except SQLAlchemyError:
        return False


# --------------------------------------------------
# Database Shutdown
# --------------------------------------------------

def close_database_connection() -> None:
    """
    Dispose of the connection pool during shutdown.
    """

    engine.dispose()