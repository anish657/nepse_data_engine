"""common/db.py - database engine that tolerates special characters in the password.

Accepts DATABASE_URL even when the password contains '@', ':', '/', '#', '?' or '%'
unencoded, e.g.  postgresql://postgres:pa@ss4560@db.xxxx.supabase.co:5432/postgres

Exports (unchanged API): engine, SessionLocal, check_database_connection,
close_database_connection, build_database_url.
"""

import logging
import re
from urllib.parse import unquote

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.orm import sessionmaker

from common.config import settings

log = logging.getLogger(__name__)

_SCHEME_RE = re.compile(r"^(?P<scheme>[a-zA-Z][a-zA-Z0-9+.\-]*)://(?P<rest>.*)$", re.S)


def _default_driver() -> str:
    """Pick psycopg2 if installed (bulk upserts use it), otherwise psycopg v3."""
    try:
        import psycopg2  # noqa: F401
        return "postgresql+psycopg2"
    except ImportError:
        return "postgresql+psycopg"


def build_database_url(raw: str) -> URL:
    """Parse a possibly-malformed Postgres URL into a SQLAlchemy URL.

    Rules: the LAST '@' separates credentials from host (a hostname can never
    contain '@'); the FIRST ':' in the credentials separates user from password.
    The password is taken literally (already-encoded %40 etc. is decoded first).
    """
    raw = (raw or "").strip().strip("'\"")
    if raw.upper().startswith("DATABASE_URL="):          # pasted with the variable name
        raw = raw.split("=", 1)[1].strip().strip("'\"")
    if not raw:
        raise RuntimeError("DATABASE_URL is empty or not set")

    m = _SCHEME_RE.match(raw)
    if not m:
        raise RuntimeError("DATABASE_URL must look like postgresql://user:password@host:5432/dbname")
    scheme, rest = m.group("scheme").lower(), m.group("rest")

    if scheme in ("postgres", "postgresql"):
        scheme = _default_driver()
    elif not scheme.startswith("postgresql+"):
        raise RuntimeError(f"Unsupported database scheme: {scheme!r}")

    creds, sep, hostpart = rest.rpartition("@")           # LAST '@'
    if not sep:
        raise RuntimeError("DATABASE_URL has no '@' separating credentials from host")

    user, _, password = creds.partition(":")              # FIRST ':'
    user, password = unquote(user), unquote(password)

    hostpath, _, query = hostpart.partition("?")
    hostport, _, database = hostpath.partition("/")
    host, _, port = hostport.rpartition(":")
    if not host:                                          # no port given
        host, port = hostport, ""

    query_dict = {}
    if query:
        for pair in query.split("&"):
            k, _, v = pair.partition("=")
            if k:
                query_dict[unquote(k)] = unquote(v)

    return URL.create(
        drivername=scheme,
        username=user or None,
        password=password or None,
        host=host or None,
        port=int(port) if port else None,
        database=unquote(database) or None,
        query=query_dict,
    )


# settings.DATABASE_URL comes from the real environment (GitHub Actions secret) or, locally,
# from <project>/.env (pydantic-settings, see common/config.py).
DATABASE_URL = build_database_url(settings.DATABASE_URL)

engine = create_engine(
    DATABASE_URL,
    pool_size=settings.DB_POOL_SIZE,
    max_overflow=settings.DB_MAX_OVERFLOW,
    pool_timeout=settings.DB_POOL_TIMEOUT,
    pool_recycle=settings.DB_POOL_RECYCLE,
    echo=settings.DB_ECHO,
    pool_pre_ping=True,
)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)


def check_database_connection() -> bool:
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception as exc:
        # Log the type and host only - never the URL or password.
        log.error("Database connection failed: %s (host=%s)", type(exc).__name__, DATABASE_URL.host)
        return False


def close_database_connection() -> None:
    try:
        engine.dispose()
    except Exception:
        log.exception("Error while disposing the database engine")