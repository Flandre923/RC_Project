"""
Celery tasks for external notification delivery.

This module implements the core notification worker with the following features:
    - Circuit breaker pattern for downstream service protection
    - Exponential backoff retry strategy
    - Dead letter queue (DLQ) for failed tasks
    - Cold storage migration for overflow handling

Usage:
    >>> from notification_gateway.tasks import send_external_notification
    >>> send_external_notification.delay(
    ...     target_url="https://api.example.com/webhook",
    ...     method="POST",
    ...     headers={"Content-Type": "application/json"},
    ...     body={"event": "test"},
    ...     vendor_id="vendor_a"
    ... )
"""

import json
import random
import time
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import httpx
import redis
from celery import Celery, Task
from celery.utils.log import get_task_logger

from notification_gateway.sql import DeadLetterTask, SessionLocal

logger = get_task_logger(__name__)


# Celery application configuration
# Uses Redis as both message broker and result backend
CELERY_APP = Celery(
    'notification_tasks',
    broker='redis://localhost:6379/0',
    backend='redis://localhost:6379/0'
)

# Redis client for direct operations (DLQ, circuit breaker state)
REDIS_CLIENT = redis.StrictRedis(
    host='localhost',
    port=6379,
    db=1,
    decode_responses=True
)

# Circuit breaker state constants
STATE_CLOSED = "CLOSED"
STATE_OPEN = "OPEN"
STATE_HALF_OPEN = "HALF_OPEN"


class NotificationTask(Task):
    """
    Enhanced Celery task base class with resilience patterns.

    This class extends Celery's base Task to provide:
        - Circuit breaker protection against downstream failures
        - Configurable retry with exponential backoff
        - Dead letter queue management
        - Automatic cold storage migration

    Attributes:
        FAILURE_THRESHOLD: Number of failures before opening circuit.
        RECOVERY_TIMEOUT: Seconds to wait before attempting recovery.
        DLQ_REDIS_KEY: Redis key for hot dead letter queue.
        COLD_STORAGE_THRESHOLD: DLQ size threshold for cold storage migration.

    Example:
        >>> @CELERY_APP.task(
        ...     base=NotificationTask,
        ...     bind=True,
        ...     max_retries=12
        ... )
        ... def my_task(self, *args, **kwargs):
        ...     # Task logic here
        ...     pass
    """

    # Configuration parameters
    FAILURE_THRESHOLD = 20
    RECOVERY_TIMEOUT = 300
    DLQ_REDIS_KEY = "dlq:failed_notifications"
    COLD_STORAGE_THRESHOLD = 10000

    def get_cb_keys(self, isolation_id: str) -> Dict[str, str]:
        """
        Generate Redis keys for circuit breaker state.

        Args:
            isolation_id: Unique identifier for the isolation context
                (vendor_id or target URL hostname).

        Returns:
            Dict containing state, fails, and probe Redis keys.
        """
        return {
            "state": f"cb:state:{isolation_id}",
            "fails": f"cb:fails:{isolation_id}",
            "probe": f"cb:probe:{isolation_id}"
        }

    def get_current_state(self, isolation_id: str) -> str:
        """
        Determine current circuit breaker state for an isolation context.

        Args:
            isolation_id: Unique identifier for the isolation context.

        Returns:
            Circuit breaker state: CLOSED, OPEN, or HALF_OPEN.
        """
        keys = self.get_cb_keys(isolation_id)

        # Check if circuit is open (Redis key exists)
        if REDIS_CLIENT.exists(keys["state"]):
            return STATE_OPEN

        # Check if failure threshold reached, enter half-open
        fails = int(REDIS_CLIENT.get(keys["fails"]) or 0)
        if fails >= self.FAILURE_THRESHOLD:
            return STATE_HALF_OPEN

        return STATE_CLOSED

    def get_isolation_id(self, kwargs: Dict[str, Any]) -> str:
        """
        Determine isolation context from task arguments.

        Isolation is used to:
            - Group tasks by vendor for circuit breaker tracking
            - Enable targeted replay of failed tasks

        Args:
            kwargs: Task keyword arguments.

        Returns:
            Isolation identifier (vendor_id or hostname).
        """
        # Prefer explicit vendor_id
        vendor_id = kwargs.get('vendor_id')
        if vendor_id and vendor_id != 'default':
            return vendor_id

        # Fall back to URL hostname
        target_url = kwargs.get('target_url')
        if target_url:
            return urlparse(target_url).netloc

        return "unknown_host"

    def on_failure(
        self,
        exc: Exception,
        task_id: str,
        args: tuple,
        kwargs: Dict[str, Any],
        einfo: Any
    ) -> None:
        """
        Handle task failure after all retries exhausted.

        Args:
            exc: The exception that caused the failure.
            task_id: Celery task identifier.
            args: Positional task arguments.
            kwargs: Keyword task arguments.
            einfo: Exception info traceback.
        """
        if self.request.retries >= self.max_retries:
            self.handle_dead_letter(task_id, args, kwargs, str(exc))

    def handle_dead_letter(
        self,
        task_id: str,
        args: tuple,
        kwargs: Dict[str, Any],
        error_msg: str
    ) -> None:
        """
        Process a task that has exhausted all retries.

        This method:
            1. Checks DLQ capacity
            2. Migrates to cold storage if needed
            3. Sends alerting webhook notification

        Args:
            task_id: Celery task identifier.
            args: Positional task arguments.
            kwargs: Keyword task arguments.
            error_msg: Error message from task failure.
        """
        payload = {
            "task_id": task_id,
            "args": args,
            "kwargs": kwargs,
            "error": error_msg,
            "failed_at": time.time(),
            "vendor_id": kwargs.get('vendor_id', 'unknown')
        }

        try:
            dlq_len = REDIS_CLIENT.llen(self.DLQ_REDIS_KEY)

            if dlq_len >= self.COLD_STORAGE_THRESHOLD:
                # Migrate to PostgreSQL cold storage
                self.move_to_cold_storage(payload)
                logger.warning(
                    f"DLQ full ({dlq_len}), task {task_id} moved to SQL Cold Storage."
                )
            else:
                # Store in Redis hot DLQ
                REDIS_CLIENT.lpush(self.DLQ_REDIS_KEY, json.dumps(payload))

            # Send alerting notification
            self.send_alert_webhook(payload)

        except Exception as e:
            logger.critical(f"CRITICAL: Failed to handle dead letter! Data loss risk: {e}")

    def move_to_cold_storage(self, payload: Dict[str, Any]) -> None:
        """
        Persist dead letter task to PostgreSQL.

        Args:
            payload: Dead letter task payload.
        """
        db = SessionLocal()
        try:
            new_task = DeadLetterTask(
                task_id=payload['task_id'],
                vendor_id=payload['vendor_id'],
                target_url=payload['kwargs'].get('target_url'),
                payload=payload,
                error_msg=payload['error']
            )
            db.add(new_task)
            db.commit()
        except Exception as e:
            db.rollback()
            logger.error(f"SQL Cold Storage Failed: {e}")
        finally:
            db.close()

    def send_alert_webhook(self, payload: Dict[str, Any]) -> None:
        """
        Send alerting notification via webhook.

        Supports DingTalk, Feishu, and other webhook integrations.

        Args:
            payload: Dead letter task payload.
        """
        webhook_url = "https://oapi.dingtalk.com/robot/send?access_token=YOUR_TOKEN"
        msg = {
            "msgtype": "markdown",
            "markdown": {
                "title": "任务彻底失败告警",
                "text": (
                    f"### 外部通知任务失败\n"
                    f"- **供应商**: {payload['vendor_id']}\n"
                    f"- **任务ID**: {payload['task_id']}\n"
                    f"- **错误原因**: {payload['error']}\n"
                    f"- **状态**: 已进入死信队列，等待人工复苏。"
                )
            }
        }

        try:
            httpx.post(webhook_url, json=msg, timeout=2.0)
        except Exception as e:
            logger.error(f"Failed to send alert: {e}")

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """
        Execute task with circuit breaker protection.

        This method is called before task execution and implements
        the circuit breaker state machine.

        Args:
            *args: Positional arguments for task execution.
            **kwargs: Keyword arguments for task execution.

        Returns:
            Task execution result.
        """
        isolation_id = self.get_isolation_id(kwargs)
        state = self.get_current_state(isolation_id)
        keys = self.get_cb_keys(isolation_id)

        if state == STATE_OPEN:
            # Circuit open: fail fast without external API call
            raise self.retry(countdown=self.RECOVERY_TIMEOUT)

        if state == STATE_HALF_OPEN:
            # Circuit half-open: attempt single probe request
            # Use SETNX to ensure only one task performs the probe
            if REDIS_CLIENT.set(keys["probe"], "lock", ex=30, nx=True):
                logger.info(f"Circuit Half-Open: Probing {isolation_id}...")
                # Proceeding with actual request
                pass
            else:
                # Another task is probing, wait
                raise self.retry(countdown=60)

        return super().__call__(*args, **kwargs)

    def record_success(self, isolation_id: str) -> None:
        """
        Record successful execution and close circuit.

        Args:
            isolation_id: Isolation context identifier.
        """
        keys = self.get_cb_keys(isolation_id)
        REDIS_CLIENT.delete(keys["state"], keys["fails"], keys["probe"])
        logger.info(f"Circuit CLOSED for {isolation_id}. Recovery successful.")

    def record_failure(self, isolation_id: str) -> None:
        """
        Record failure and potentially open circuit.

        Args:
            isolation_id: Isolation context identifier.
        """
        keys = self.get_cb_keys(isolation_id)
        fails = REDIS_CLIENT.incr(keys["fails"])

        if fails >= self.FAILURE_THRESHOLD:
            # Open circuit for recovery timeout period
            REDIS_CLIENT.setex(keys["state"], self.RECOVERY_TIMEOUT, "is_open")
            REDIS_CLIENT.delete(keys["probe"])
            logger.error(f"Circuit OPEN for {isolation_id}. Threshold reached.")


# Task function decorated with NotificationTask base class
@CELERY_APP.task(
    base=NotificationTask,
    bind=True,
    max_retries=12,
    name='send_external_notification'
)
def send_external_notification(
    self: Task,
    target_url: str,
    method: str,
    headers: Dict[str, str],
    body: Dict[str, Any],
    vendor_id: str = "default"
) -> Dict[str, str]:
    """
    Send external HTTP notification with retry and circuit breaker support.

    This task implements:
        - HTTP request delivery to target URL
        - Exponential backoff retry strategy
        - Circuit breaker state tracking
        - Task execution tracing in Redis

    Args:
        self: Bound task instance for Celery context access.
        target_url: HTTP endpoint to send notification.
        method: HTTP method (POST, PUT, GET, etc.).
        headers: HTTP request headers.
        body: HTTP request body payload.
        vendor_id: Vendor/isolation identifier for grouping.

    Returns:
        Dict with status and target information on success.

    Raises:
        httpx.RequestError: Network-related errors.
        httpx.HTTPStatusError: Non-2xx HTTP responses.

    Example:
        >>> send_external_notification.delay(
        ...     target_url="https://hooks.example.com/webhook",
        ...     method="POST",
        ...     headers={"Authorization": "Bearer token"},
        ...     body={"event": "user.created", "data": {"id": 123}},
        ...     vendor_id="crm_system"
        ... )
    """
    isolation_id = self.get_isolation_id({
        'target_url': target_url,
        'vendor_id': vendor_id
    })
    job_id = self.request.id

    # Record task trace in Redis for monitoring
    trace_data = {
        "status": "PROCESSING",
        "vendor_id": vendor_id,
        "retries": self.request.retries,
        "timestamp": time.time()
    }
    REDIS_CLIENT.setex(f"task_trace:{job_id}", 86400, json.dumps(trace_data))

    try:
        with httpx.Client(timeout=10.0) as client:
            response = client.request(
                method=method,
                url=target_url,
                headers=headers,
                json=body
            )

            if 200 <= response.status_code < 300:
                # Success: close circuit and clean up trace
                self.record_success(isolation_id)
                REDIS_CLIENT.delete(f"task_trace:{job_id}")
                return {"status": "success", "target": isolation_id}

            # Non-2xx response, treat as error for retry
            raise httpx.HTTPStatusError(
                f"Status {response.status_code}",
                request=None,
                response=response
            )

    except (httpx.RequestError, httpx.HTTPStatusError) as exc:
        # Update trace and record failure
        self.record_failure(isolation_id)

        trace_data["status"] = "RETRYING"
        trace_data["last_error"] = str(exc)
        REDIS_CLIENT.setex(f"task_trace:{job_id}", 86400, json.dumps(trace_data))

        # Exponential backoff with jitter
        retry_delay = (2 ** self.request.retries) + random.randint(10, 60)
        raise self.retry(exc=exc, countdown=retry_delay)

    finally:
        # Always clean up trace data
        REDIS_CLIENT.delete(f"task_trace:{job_id}")
