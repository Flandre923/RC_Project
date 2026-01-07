"""
FastAPI REST API for Unity Notification Gateway.

This module provides HTTP endpoints for:
    - Triggering notification delivery
    - Replaying failed tasks from dead letter queues
    - Querying task status across all storage layers
    - Monitoring system health and queue metrics

Usage:
    >>> import uvicorn
    >>> from notification_gateway.main import app
    >>> uvicorn.run(app, host="0.0.0.0", port=8000)

API Documentation:
    - POST /api/v1/notify - Trigger notification delivery
    - POST /api/v1/replay - Replay failed tasks
    - GET /api/v1/task/{job_id} - Query task status
    - GET /api/v1/monitor/health - System health check
"""

import json
import uuid

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, HttpUrl
from typing import Any, Dict, Optional

from notification_gateway.sql import DeadLetterTask, SessionLocal
from notification_gateway.tasks import (
    CELERY_APP,
    REDIS_CLIENT,
    NotificationTask,
    send_external_notification,
)

app = FastAPI(
    title="Unity Notification Gateway",
    description="HTTP API for managing external notification delivery with dead letter handling",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)


class NotificationRequest(BaseModel):
    """
    Request model for triggering a notification.

    Attributes:
        targetUrl: HTTP endpoint URL to send notification.
        method: HTTP method (default: POST).
        headers: Optional HTTP request headers.
        body: Optional request payload.
        vendorId: Vendor/isolation identifier for task grouping.
    """

    targetUrl: HttpUrl
    method: str = "POST"
    headers: Optional[Dict[str, str]] = None
    body: Optional[Dict[str, Any]] = None
    vendorId: Optional[str] = "default"


@app.post(
    "/api/v1/notify",
    status_code=202,
    summary="Trigger Notification",
    description="Submit a notification request to be processed asynchronously.",
    tags=["Notifications"]
)
async def trigger_notification(payload: NotificationRequest) -> Dict[str, Any]:
    """
    Submit a notification for asynchronous delivery via Celery worker.

    The notification is queued to Redis and processed by Celery workers
    with retry, circuit breaker, and dead letter handling.

    Args:
        payload: Notification request details.

    Returns:
        Dict containing job_id for tracking and success status.

    Example:
        >>> import httpx
        >>> response = httpx.post(
        ...     "http://localhost:8000/api/v1/notify",
        ...     json={
        ...         "targetUrl": "https://hooks.example.com/webhook",
        ...         "method": "POST",
        ...         "headers": {"Authorization": "Bearer token"},
        ...         "body": {"event": "test"},
        ...         "vendorId": "crm_system"
        ...     }
        ... )
        >>> print(response.json())
        {'success': True, 'jobId': 'notify_abc123def456', 'message': 'Notification queued successfully'}
    """
    job_id = f"notify_{uuid.uuid4().hex[:12]}"

    # Queue task to Celery worker
    send_external_notification.delay(
        target_url=str(payload.targetUrl),
        method=payload.method,
        headers=payload.headers or {},
        body=payload.body or {},
        vendor_id=payload.vendorId
    )

    return {
        "success": True,
        "jobId": job_id,
        "message": "Notification queued successfully"
    }


@app.post(
    "/api/v1/replay",
    status_code=200,
    summary="Replay Failed Tasks",
    description="Re-queue tasks from dead letter queues for retry.",
    tags=["Admin"]
)
async def replay_tasks(
    source: str = "all",
    vendor_id: Optional[str] = None
) -> Dict[str, Any]:
    """
    Replay failed tasks from dead letter queues.

    Tasks are re-queued for processing with the original payload.
    Redis DLQ entries are removed after replay. SQL entries are
    marked as REPLAYED for audit purposes.

    Args:
        source: Source of dead letters to replay (redis, sql, or all).
        vendor_id: Optional vendor filter for selective replay.

    Returns:
        Dict with replayed count and status.

    Example:
        >>> # Replay all failed tasks
        >>> httpx.post("http://localhost:8000/api/v1/replay?source=all")
        {'replayed': 42, 'status': 'success'}

        >>> # Replay only specific vendor tasks from Redis
        >>> httpx.post("http://localhost:8000/api/v1/replay?source=redis&vendor_id=crm")
        {'replayed': 5, 'status': 'success'}
    """
    replayed_count = 0

    # Replay from Redis dead letter queue
    if source in ["redis", "all"]:
        redis_tasks = REDIS_CLIENT.lrange(NotificationTask.DLQ_REDIS_KEY, 0, -1)
        for task_json in redis_tasks:
            data = json.loads(task_json)
            if not vendor_id or data['vendor_id'] == vendor_id:
                send_external_notification.delay(**data['kwargs'])
                REDIS_CLIENT.lrem(NotificationTask.DLQ_REDIS_KEY, 1, task_json)
                replayed_count += 1

    # Replay from SQL cold storage
    if source in ["sql", "all"]:
        db = SessionLocal()
        try:
            query = db.query(DeadLetterTask).filter(DeadLetterTask.status == "PENDING")
            if vendor_id:
                query = query.filter(DeadLetterTask.vendor_id == vendor_id)

            sql_tasks = query.all()
            for task in sql_tasks:
                send_external_notification.delay(**task.payload['kwargs'])
                task.status = "REPLAYED"  # Keep for audit trail
                replayed_count += 1

            db.commit()
        finally:
            db.close()

    return {"replayed": replayed_count, "status": "success"}


@app.get(
    "/api/v1/task/{job_id}",
    summary="Get Task Status",
    description="Query task status across all storage layers.",
    tags=["Monitoring"]
)
async def get_task_status(job_id: str) -> Dict[str, Any]:
    """
    Query the status of a notification task.

    This endpoint searches multiple storage layers in order:
        1. Realtime: Celery result backend (PENDING, SUCCESS, FAILURE)
        2. Redis DLQ: Hot dead letter queue (FAILED_PERMANENT)
        3. SQL Cold Storage: Persisted dead letters (PENDING, REPLAYED)

    Args:
        job_id: Celery task ID to look up.

    Returns:
        Task status information including source and metadata.

    Raises:
        HTTPException: 404 if task not found or expired.

    Example:
        >>> httpx.get("http://localhost:8000/api/v1/task/celery-task-uuid-123")
        {
            'source': 'realtime',
            'job_id': 'celery-task-uuid-123',
            'status': 'SUCCESS',
            'meta': 'None'
        }
    """
    # 1. Check Celery result backend
    result = CELERY_APP.AsyncResult(job_id)
    if result.state != "PENDING":
        return {
            "source": "realtime",
            "job_id": job_id,
            "status": result.state,
            "meta": str(result.info)
        }

    # 2. Check Redis dead letter queue
    dlq_tasks = REDIS_CLIENT.lrange(NotificationTask.DLQ_REDIS_KEY, 0, -1)
    for task_json in dlq_tasks:
        task_data = json.loads(task_json)
        if task_data.get("task_id") == job_id:
            return {
                "source": "redis_dlq",
                "job_id": job_id,
                "status": "FAILED_PERMANENT",
                "error": task_data.get("error"),
                "vendor_id": task_data.get("vendor_id"),
                "suggestion": "Task in dead letter queue. Use /api/v1/replay to retry."
            }

    # 3. Check SQL cold storage
    db = SessionLocal()
    try:
        sql_task = db.query(DeadLetterTask).filter(
            DeadLetterTask.task_id == job_id
        ).first()
    finally:
        db.close()

    if sql_task:
        return {
            "source": "sql_cold_storage",
            "job_id": job_id,
            "status": sql_task.status,
            "error": sql_task.error_msg,
            "created_at": str(sql_task.created_at),
            "suggestion": "Task persisted in cold storage. Check external system, then replay."
        }

    # 4. Task not found
    raise HTTPException(
        status_code=404,
        detail="Task ID not found or has expired"
    )


@app.get(
    "/api/v1/monitor/health",
    summary="System Health Check",
    description="Get current system metrics and health status.",
    tags=["Monitoring"]
)
async def get_system_health() -> Dict[str, Any]:
    """
    Retrieve system health metrics and queue statistics.

    Returns:
        Dict containing:
            - queue_backlog: Pending tasks in Celery queue
            - dead_letter_hot: Tasks in Redis DLQ
            - dead_letter_cold: Tasks in SQL cold storage

    Example:
        >>> httpx.get("http://localhost:8000/api/v1/monitor/health")
        {
            'queue_backlog': 15,
            'dead_letter_hot': 3,
            'dead_letter_cold': 127,
            'circuit_breakers': 'Check Dashboard for real-time status'
        }
    """
    queue_len = REDIS_CLIENT.llen("celery")
    dlq_len = REDIS_CLIENT.llen(NotificationTask.DLQ_REDIS_KEY)

    db = SessionLocal()
    try:
        cold_len = db.query(DeadLetterTask).filter(
            DeadLetterTask.status == "PENDING"
        ).count()
    finally:
        db.close()

    return {
        "queue_backlog": queue_len,
        "dead_letter_hot": dlq_len,
        "dead_letter_cold": cold_len,
        "circuit_breakers": "Check Dashboard for real-time status"
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
