import json

from fastapi import FastAPI, BackgroundTasks, HTTPException
from pydantic import BaseModel, HttpUrl
from typing import Optional, Dict, Any

from notification_gateway.sql import SessionLocal, DeadLetterTask
from notification_gateway.tasks import send_external_notification, redis_client, NotificationTask
from notification_gateway.tasks import app as celery_app
import uuid

app = FastAPI(title="Unity Notification Gateway")


class NotificationRequest(BaseModel):
    targetUrl: HttpUrl
    method: str = "POST"
    headers: Optional[Dict[str, str]] = None
    body: Optional[Dict[str, Any]] = None
    vendorId: Optional[str] = "default"


@app.post("/api/v1/notify", status_code=202)
async def trigger_notification(payload: NotificationRequest):
    """
    接收业务系统请求并推入队列
    """
    job_id = f"notify_{uuid.uuid4().hex[:12]}"

    # 将任务异步推送到 Celery/Redis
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


@app.post("/api/v1/replay", status_code=200)
async def replay_tasks(source: str = "all", vendor_id: str = None):
    """
    source: "redis", "sql", "all"
    """
    replayed_count = 0
    # 获取所有死信
    if source in ["redis", "all"]:
        redis_tasks = redis_client.lrange(NotificationTask.DLQ_REDIS_KEY, 0, -1)
        for t_json in redis_tasks:
            data = json.loads(t_json)
            if not vendor_id or data['vendor_id'] == vendor_id:
                send_external_notification.delay(**data['kwargs'])
                redis_client.lrem(NotificationTask.DLQ_REDIS_KEY, 1, t_json)
                replayed_count += 1

        # --- 2. 从 SQL 恢复 ---
        if source in ["sql", "all"]:
            db = SessionLocal()
            query = db.query(DeadLetterTask).filter(DeadLetterTask.status == "PENDING")
            if vendor_id:
                query = query.filter(DeadLetterTask.vendor_id == vendor_id)

            sql_tasks = query.all()
            for task in sql_tasks:
                send_external_notification.delay(**task.payload['kwargs'])
                task.status = "REPLAYED"  # 标记已重放，不删除以备审计
                replayed_count += 1
            db.commit()
            db.close()
    return {"replayed": replayed_count, "status": "success"}


@app.get("/api/v1/task/{job_id}")
async def get_task_status(job_id: str):
    """
    全路径查询接口：实时 -> Redis DLQ -> SQL Cold Storage
    返回任务的精确坐标。
    """

    # 1. 查实时追踪
    # 注意：Celery 的默认 backend 通常存储任务结果。
    # 如果想自定义更轻量的追踪，可以在入队时同时在 Redis 写一个 hash: task_trace:{job_id}
    # 这里演示使用 Celery 原生的 backend 查询
    result = celery_app.AsyncResult(job_id)
    if result.state != "PENDING":
        return {
            "source": "realtime",
            "job_id": job_id,
            "status": result.state,  # SUCCESS, RETRYING, PENDING, FAILURE
            "meta": str(result.info)  # 错误信息
        }

    # 2. 查 Redis 死信队列 (Hot DLQ)
    # 遍历 Redis 列表性能较差，但在 DLQ 数据量不大（<1000）时可以接受。
    # 生产环境建议使用 Set 存储 DLQ 索引以优化查询性能。
    dlq_tasks = redis_client.lrange(NotificationTask.DLQ_REDIS_KEY, 0, -1)
    for task_json in dlq_tasks:
        task_data = json.loads(task_json)
        if task_data.get("task_id") == job_id:
            return {
                "source": "redis_dlq",
                "job_id": job_id,
                "status": "FAILED_PERMANENT",
                "error": task_data.get("error"),
                "vendor_id": task_data.get("vendor_id"),
                "suggestion": "已进入内存死信，可使用 API 重放。"
            }

    # 3. 查 SQL 冷存储
    db = SessionLocal()
    sql_task = db.query(DeadLetterTask).filter(DeadLetterTask.task_id == job_id).first()
    db.close()

    if sql_task:
        return {
            "source": "sql_cold_storage",
            "job_id": job_id,
            "status": sql_task.status,  # PENDING 或 REPLAYED
            "error": sql_task.error_msg,
            "created_at": sql_task.created_at,
            "suggestion": "数据已持久化，请检查外部系统恢复后，使用管理后台深度重放。"
        }

    # 4. 未知状态
    raise HTTPException(status_code=404, detail="Task ID not found or has expired")


@app.get("/api/v1/monitor/health")
async def get_system_health():
    """
    系统大盘数据接口
    """
    # 使用 redis-py 的原生命令获取队列长度 (Celery 默认队列名通常为 celery)
    queue_len = redis_client.llen("celery")
    dlq_len = redis_client.llen(NotificationTask.DLQ_REDIS_KEY)

    db = SessionLocal()
    cold_len = db.query(DeadLetterTask).filter(DeadLetterTask.status == "PENDING").count()
    db.close()

    return {
        "queue_backlog": queue_len,  # 待处理任务
        "dead_letter_hot": dlq_len,  # Redis 死信
        "dead_letter_cold": cold_len,  # SQL 死信
        "circuit_breakers": "Check Dashboard for real-time status"
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)