from datetime import datetime, timezone
import time
import uuid
from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, Header, Request, Response, status
from fastapi.responses import ORJSONResponse
import orjson
from redis.exceptions import ConnectionError as RedisConnectionError, RedisError
from sqlalchemy.ext.asyncio import AsyncSession
import structlog
from services.common.db import check_db_health, get_async_session
from services.common.models import Job
from services.common.redis_client import check_redis_health, get_redis_client
from services.gateway.job_persister import job_persister
from services.gateway.rate_limiter import rate_limiter
from services.gateway.schemas import (
    HealthResponse,
    JobDetailResponse,
    JobSubmitRequest,
    JobSubmitResponse,
    MetricsResponse,
)

IDEMPOTENCY_TTL_SEC = 86400
JOB_META_TTL_SEC = 3600

logger = structlog.get_logger("gateway_routes")
router = APIRouter()


@router.post(
    "/v1/jobs",
    summary="Submit Asynchronous Job",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=JobSubmitResponse,
    responses={
        202: {"description": "Job queued for asynchronous execution", "model": JobSubmitResponse},
        200: {"description": "Duplicate idempotency key; returns existing job", "model": JobSubmitResponse},
        401: {"description": "Missing or invalid API key"},
        422: {"description": "Invalid payload, unknown task type, or priority out of range (1-10)"},
        429: {"description": "Rate limit exceeded (token bucket exhausted)"},
    },
)
async def submit_job(
    request: Request,
    response: Response,
    body: JobSubmitRequest,
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
):
    client_id = x_api_key or (request.client.host if request.client else "unknown")
    request_id = getattr(request.state, "request_id", f"req_{uuid.uuid4().hex[:8]}")
    job_id = uuid.uuid4()
    job_id_str = str(job_id)
    created_at = datetime.now(timezone.utc)
    created_at_iso = created_at.isoformat()

    idem_payload = ""
    if body.idempotency_key:
        idem_payload = orjson.dumps(
            {
                "job_id": job_id_str,
                "status": "QUEUED",
                "priority": body.priority,
                "created_at": created_at_iso,
            }
        ).decode("utf-8")

    job_record = {
        "id": job_id_str,
        "idempotency_key": body.idempotency_key,
        "client_id": client_id,
        "task_type": body.task_type,
        "payload": body.payload,
        "priority": body.priority,
        "status": "QUEUED",
        "attempt": 0,
        "max_retries": body.max_retries,
        "created_at": created_at_iso,
    }
    meta_json = orjson.dumps(job_record).decode("utf-8")

    # Redis priority queue score: (-priority * 1e12) + timestamp_ms
    timestamp_ms = int(time.time() * 1000)
    score = float((-body.priority * 1_000_000_000_000) + timestamp_ms)

    try:
        ingest = await rate_limiter.ingest_job(
            client_id=client_id,
            job_id=job_id_str,
            job_meta_json=meta_json,
            job_meta_ttl_sec=JOB_META_TTL_SEC,
            queue_score=score,
            idempotency_key=body.idempotency_key,
            idem_payload=idem_payload,
            idem_ttl_sec=IDEMPOTENCY_TTL_SEC,
        )
    except (RedisConnectionError, RedisError) as e:
        logger.error("rate_limit_backend_failed", client_id=client_id, error=str(e))
        return ORJSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "error": {
                    "code": "SERVICE_UNAVAILABLE",
                    "message": "Rate limiter storage service unavailable",
                    "request_id": request_id,
                }
            },
            headers={"X-Request-ID": request_id},
        )

    rl = ingest.rate_limit
    if ingest.status_flag == 0:
        return ORJSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content={
                "error": {
                    "code": "RATE_LIMIT_EXCEEDED",
                    "message": f"Token bucket exhausted. Retry after {rl.retry_after} seconds.",
                    "request_id": request_id,
                }
            },
            headers={
                "X-RateLimit-Limit": str(rl.limit),
                "X-RateLimit-Remaining": str(rl.remaining),
                "X-RateLimit-Reset": str(rl.reset),
                "Retry-After": str(rl.retry_after),
                "X-Request-ID": request_id,
            },
        )

    response.headers["X-RateLimit-Limit"] = str(rl.limit)
    response.headers["X-RateLimit-Remaining"] = str(rl.remaining)
    response.headers["X-RateLimit-Reset"] = str(rl.reset)

    if ingest.status_flag == 2 and ingest.existing_idem_json:
        existing_data = orjson.loads(ingest.existing_idem_json)
        logger.info(
            "job_submission_idempotent_hit",
            job_id=existing_data["job_id"],
            idempotency_key=body.idempotency_key,
            client_id=client_id,
        )
        response.status_code = status.HTTP_200_OK
        return JobSubmitResponse(
            job_id=existing_data["job_id"],
            status=existing_data["status"],
            priority=existing_data["priority"],
            created_at=datetime.fromisoformat(existing_data["created_at"]),
        )

    # Persist to PostgreSQL asynchronously in batched background writes
    job_persister.enqueue(job_record)

    logger.info(
        "job_queued",
        job_id=job_id_str,
        task_type=body.task_type,
        priority=body.priority,
        client_id=client_id,
    )

    response.status_code = status.HTTP_202_ACCEPTED
    return JobSubmitResponse(
        job_id=job_id_str,
        status="QUEUED",
        priority=body.priority,
        created_at=created_at,
    )


@router.get(
    "/v1/jobs/{job_id}",
    summary="Get Job Status & Result",
    response_model=JobDetailResponse,
    responses={
        200: {"description": "Full job lifecycle record", "model": JobDetailResponse},
        401: {"description": "Missing or invalid API key"},
        404: {"description": "Job not found"},
    },
)
async def get_job(
    job_id: str,
    request: Request,
    db: AsyncSession = Depends(get_async_session),
):
    try:
        job_uuid = uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found (invalid UUID format)",
        )

    job = await db.get(Job, job_uuid)
    if not job:
        redis = get_redis_client()
        meta_raw = await redis.get(f"job:meta:{job_id}")
        if meta_raw:
            meta = orjson.loads(meta_raw)
            ts = datetime.fromisoformat(meta["created_at"])
            return JobDetailResponse(
                id=meta["id"],
                idempotency_key=meta.get("idempotency_key"),
                client_id=meta["client_id"],
                task_type=meta["task_type"],
                payload=meta["payload"],
                priority=meta["priority"],
                status=meta.get("status", "QUEUED"),
                attempt=meta.get("attempt", 0),
                max_retries=meta["max_retries"],
                assigned_worker=None,
                result=None,
                last_error=None,
                created_at=ts,
                updated_at=ts,
                completed_at=None,
            )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        )

    return JobDetailResponse(
        id=str(job.id),
        idempotency_key=job.idempotency_key,
        client_id=job.client_id,
        task_type=job.task_type,
        payload=job.payload,
        priority=job.priority,
        status=job.status,
        attempt=job.attempt,
        max_retries=job.max_retries,
        assigned_worker=job.assigned_worker,
        result=job.result,
        last_error=job.last_error,
        created_at=job.created_at,
        updated_at=job.updated_at,
        completed_at=job.completed_at,
    )


@router.get(
    "/health",
    summary="Cluster Health Check",
    response_model=HealthResponse,
)
async def health_check():
    pg_healthy = await check_db_health()
    redis_healthy = await check_redis_health()
    
    active_workers = 0
    if redis_healthy:
        try:
            redis = get_redis_client()
            active_workers = await redis.hlen("workers:active")
        except Exception:
            active_workers = 0

    all_healthy = pg_healthy and redis_healthy
    return HealthResponse(
        status="healthy" if all_healthy else "degraded",
        postgres=pg_healthy,
        redis=redis_healthy,
        active_workers=active_workers,
    )


@router.get(
    "/metrics",
    summary="Cluster Metrics",
    response_model=MetricsResponse,
)
async def metrics():
    redis = get_redis_client()
    try:
        pipe = redis.pipeline()
        pipe.get("metrics:jobs_submitted")
        pipe.get("metrics:jobs_completed")
        pipe.get("metrics:jobs_retried")
        pipe.llen("queue:dlq")
        pipe.hlen("workers:active")
        pipe.get("metrics:rate_limited_total")
        results = await pipe.execute()

        jobs_submitted = int(results[0] or 0)
        jobs_completed = int(results[1] or 0)
        jobs_retried = int(results[2] or 0)
        jobs_dlq = int(results[3] or 0)
        active_workers = int(results[4] or 0)
        rate_limited_total = int(results[5] or 0)
    except Exception as e:
        logger.error("metrics_retrieval_failed", error=str(e))
        jobs_submitted = 0
        jobs_completed = 0
        jobs_retried = 0
        jobs_dlq = 0
        active_workers = 0
        rate_limited_total = 0

    return MetricsResponse(
        jobs_submitted=jobs_submitted,
        jobs_completed=jobs_completed,
        jobs_retried=jobs_retried,
        jobs_dlq=jobs_dlq,
        active_workers=active_workers,
        rate_limited_total=rate_limited_total,
    )
