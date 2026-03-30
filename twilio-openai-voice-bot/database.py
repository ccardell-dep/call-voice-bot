from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, declarative_base

DATABASE_URL = "sqlite:///./calls.db"

engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


def get_session():
    return SessionLocal()


def init_db():
    from models import CallLog, ScheduledCall  # noqa: F401 — imported for side-effect (Base registration)
    Base.metadata.create_all(bind=engine)
    # Safe migrations: add new columns if they don't exist yet
    from sqlalchemy import text
    for col_sql in [
        "ALTER TABLE scheduled_calls ADD COLUMN error_message TEXT",
        "ALTER TABLE scheduled_calls ADD COLUMN contact_name VARCHAR(100)",
        "ALTER TABLE scheduled_calls ADD COLUMN custom_instructions TEXT",
    ]:
        try:
            with engine.connect() as conn:
                conn.execute(text(col_sql))
                conn.commit()
        except Exception:
            pass  # Column already exists
