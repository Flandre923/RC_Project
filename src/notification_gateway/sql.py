"""
Database models and session management for Notification Gateway.

This module provides SQLAlchemy models for persisting dead letter tasks
and database connection utilities.

Example:
    >>> from notification_gateway.sql import SessionLocal, DeadLetterTask
    >>> db = SessionLocal()
    >>> tasks = db.query(DeadLetterTask).filter(DeadLetterTask.status == "PENDING").all()
"""

from datetime import datetime

from sqlalchemy import Column, DateTime, Integer, JSON, String, create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

Base = declarative_base()


class DeadLetterTask(Base):
    """
    Model for storing failed notification tasks in cold storage.

    When Redis dead letter queue exceeds capacity, failed tasks are
    persisted to PostgreSQL for later replay and auditing.

    Attributes:
        id: Primary key auto-increment identifier.
        task_id: Unique Celery task identifier.
        vendor_id: Vendor/isolation identifier for task grouping.
        target_url: Original notification target URL.
        payload: Complete task payload (args and kwargs).
        error_msg: Last error message from task failure.
        created_at: Timestamp when task was created.
        status: Current task status (PENDING or REPLAYED).

    Example:
        >>> task = DeadLetterTask(
        ...     task_id="celery-task-uuid",
        ...     vendor_id="vendor_a",
        ...     target_url="https://api.example.com/webhook",
        ...     payload={"args": [], "kwargs": {...}},
        ...     error_msg="Connection timeout"
        ... )
    """

    __tablename__ = 'dead_letter_tasks'

    id = Column(Integer, primary_key=True, autoincrement=True)
    task_id = Column(String(64), unique=True, nullable=False, index=True)
    vendor_id = Column(String(32), nullable=False, index=True)
    target_url = Column(String(255), nullable=True)
    payload = Column(JSON, nullable=False, doc="Complete task args and kwargs")
    error_msg = Column(String(500), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    status = Column(
        String(20),
        default="PENDING",
        nullable=False,
        doc="Task status: PENDING or REPLAYED"
    )


# Database connection configuration
# Modify these values to match your PostgreSQL instance
DATABASE_URL = 'postgresql://user:pass@localhost/dbname'

engine = create_engine(
    DATABASE_URL,
    echo=False,  # Set to True for SQL logging
    pool_pre_ping=True,  # Verify connections before use
    pool_recycle=3600,  # Recycle connections after 1 hour
)

SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)


def get_db():
    """
    Dependency for FastAPI to get database session.

    Yields:
        Session: SQLAlchemy database session.

    Example:
        >>> @app.get("/tasks")
        ... def list_tasks(db: Session = Depends(get_db)):
        ...     return db.query(DeadLetterTask).all()
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
