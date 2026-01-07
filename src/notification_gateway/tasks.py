import json
import random
from urllib.parse import urlparse

import httpx
import time
import redis
from celery import Task, Celery
from celery.utils.log import get_task_logger

from notification_gateway.sql import SessionLocal, DeadLetterTask

logger = get_task_logger(__name__)

# 初始化 Celery，使用 Redis 作为 Broker 和 Backend
app = Celery('notification_tasks', broker='redis://localhost:6379/0')
redis_client = redis.StrictRedis(host='localhost', port=6379, db=1, decode_responses=True)

# 状态常量
STATE_CLOSED = "CLOSED"
STATE_OPEN = "OPEN"
STATE_HALF_OPEN = "HALF_OPEN"


class NotificationTask(Task):
    """
    增强版任务基类：熔断 + 指数退避 + 死信队列 + 冷存储
    """
    # 配置参数
    FAILURE_THRESHOLD = 20
    RECOVERY_TIMEOUT = 300
    DLQ_REDIS_KEY = "dlq:failed_notifications"
    COLD_STORAGE_THRESHOLD = 10000  # 触发冷存的阈值

    def get_cb_keys(self, isolation_id):
        return {
            "state": f"cb:state:{isolation_id}",  # 存储当前状态 (OPEN)
            "fails": f"cb:fails:{isolation_id}",  # 失败计数器
            "probe": f"cb:probe:{isolation_id}"  # 半开状态下的探测锁
        }

    def get_current_state(self, isolation_id):
        keys = self.get_cb_keys(isolation_id)
        # 如果 OPEN key 存在，说明处于熔断期
        if redis_client.exists(keys["state"]):
            return STATE_OPEN

        # 如果没有 OPEN key，但失败次数达到了阈值，说明刚过冷却期，进入 HALF_OPEN
        fails = int(redis_client.get(keys["fails"]) or 0)
        if fails >= self.FAILURE_THRESHOLD:
            return STATE_HALF_OPEN

        return STATE_CLOSED

    def get_isolation_id(self, kwargs):
        """
        核心逻辑：确定隔离维度。
        优先使用显式指定的 vendor_id，否则使用 target_url 的域名。
        """
        if kwargs.get('vendor_id') and kwargs['vendor_id'] != 'default':
            return kwargs['vendor_id']

        target_url = kwargs.get('target_url')
        if target_url:
            return urlparse(target_url).netloc
        return "unknown_host"

    def is_circuit_open(self, isolation_id):
        keys = self.get_cb_keys(isolation_id)
        return redis_client.exists(keys["blocked"])

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        if self.request.retries >= self.max_retries:
            self.handle_dead_letter(task_id, args, kwargs, str(exc))

    def handle_dead_letter(self, task_id, args, kwargs, error_msg):
        """
        处理死信逻辑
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
            # 1. 检查 Redis DLQ 长度
            dlq_len = redis_client.llen(self.DLQ_REDIS_KEY)

            if dlq_len >= self.COLD_STORAGE_THRESHOLD:
                # 2. 触发冷存储 (存入数据库)
                self.move_to_cold_storage(payload)
                logger.warning(f"DLQ full ({dlq_len}), task {task_id} moved to SQL Cold Storage.")
            else:
                # 3. 存入 Redis DLQ
                redis_client.lpush(self.DLQ_REDIS_KEY, json.dumps(payload))

            # 4. 发送告警
            self.send_alert_webhook(payload)

        except Exception as e:
            logger.critical(f"CRITICAL: Failed to handle dead letter! Data loss risk: {e}")

    def move_to_cold_storage(self, payload):
        """将数据真正写入 PostgreSQL"""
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

    def send_alert_webhook(self, payload):
        """
        触发 Webhook 告警（钉钉/飞书）
        """
        webhook_url = "https://oapi.dingtalk.com/robot/send?access_token=YOUR_TOKEN"
        msg = {
            "msgtype": "markdown",
            "markdown": {
                "title": "任务彻底失败告警",
                "text": f"### ❌ 外部通知任务失败\n"
                        f"- **供应商**: {payload['vendor_id']}\n"
                        f"- **任务ID**: {payload['task_id']}\n"
                        f"- **错误原因**: {payload['error']}\n"
                        f"- **状态**: 已进入死信队列，等待人工复苏。"
            }
        }
        try:
            httpx.post(webhook_url, json=msg, timeout=2.0)
        except Exception as e:
            logger.error(f"Failed to send alert: {e}")

    def __call__(self, *args, **kwargs):
        isolation_id = self.get_isolation_id(kwargs)
        state = self.get_current_state(isolation_id)
        keys = self.get_cb_keys(isolation_id)

        if state == STATE_OPEN:
            # 【状态：开启】直接快速失败，进入 Celery 等待队列
            # 这里的 retry 不会请求外部 API，保护了 Worker 线程
            raise self.retry(countdown=self.RECOVERY_TIMEOUT)

        if state == STATE_HALF_OPEN:
            # 【状态：半开】尝试获取探测权
            # 使用 setnx 确保只有一个任务能去“探测”外部系统
            if redis_client.set(keys["probe"], "lock", ex=30, nx=True):
                logger.info(f"🧪 Circuit Half-Open: Probing {isolation_id}...")
                # 拿到锁的任务会跳出 if，执行下方的 super().__call__ (即真正的 HTTP 请求)
                pass
            else:
                # 没拿到探测权的任务，继续等待
                raise self.retry(countdown=60)

        return super(NotificationTask, self).__call__(*args, **kwargs)

    def record_success(self, isolation_id):
        keys = self.get_cb_keys(isolation_id)
        # 探测成功，彻底重置，回到 CLOSED 状态
        redis_client.delete(keys["state"], keys["fails"], keys["probe"])
        logger.info(f"✅ Circuit CLOSED for {isolation_id}. Recovery successful.")

    def record_failure(self, isolation_id):
        keys = self.get_cb_keys(isolation_id)
        fails = redis_client.incr(keys["fails"])

        # 无论是 CLOSED 状态下失败达到阈值，还是 HALF_OPEN 探测失败
        # 都触发/延长 OPEN 状态
        if fails >= self.FAILURE_THRESHOLD:
            # 设置 OPEN 状态的 TTL
            redis_client.setex(keys["state"], self.RECOVERY_TIMEOUT, "is_open")
            # 释放探测锁
            redis_client.delete(keys["probe"])
            logger.error(f"🚨 Circuit OPEN for {isolation_id}. Threshold reached.")
@app.task(
    base=NotificationTask,
    bind=True,
    max_retries=12,
    name='send_external_notification'
)
def send_external_notification(self, target_url, method, headers, body, vendor_id='default'):
    isolation_id = self.get_isolation_id({'target_url': target_url, 'vendor_id': vendor_id})
    job_id = self.request.id
    trace_data = {
        "status": "PROCESSING",
        "vendor_id": vendor_id,
        "retries": self.request.retries,
        "timestamp": time.time()
    }
    redis_client.setex(f"task_trace:{job_id}", 86400, json.dumps(trace_data))


    try:
        with httpx.Client(timeout=10.0) as client:
            response = client.request(method=method, url=target_url, headers=headers, json=body)
            if 200 <= response.status_code < 300:
                self.record_success(isolation_id)
                # --- 终态 A：成功，删除追踪 Key ---
                redis_client.delete(f"task_trace:{job_id}")
                return {"status": "success", "target": isolation_id}
            else:
                raise httpx.HTTPStatusError(f"Status {response.status_code}", request=None, response=response)
    except (httpx.RequestError, httpx.HTTPStatusError) as exc:
        self.record_failure(isolation_id)

        trace_data["status"] = "RETRYING"
        trace_data["last_error"] = str(exc)
        redis_client.setex(f"task_trace:{job_id}", 86400, json.dumps(trace_data))

        retry_delay = (2 ** self.request.retries) + random.randint(10, 60)
        raise self.retry(exc=exc, countdown=retry_delay)
    finally:
        redis_client.delete(f"task_trace:{job_id}")

