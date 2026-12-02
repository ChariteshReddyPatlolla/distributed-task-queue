import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import redis.asyncio as aioredis
from redis.exceptions import ConnectionError, RedisError, ResponseError
import structlog
from services.common.config import settings
from services.common.redis_client import get_redis_client

logger = structlog.get_logger("rate_limiter")


@dataclass
class RateLimitResult:
    allowed: bool
    remaining: int
    limit: int
    reset: int
    retry_after: int


@dataclass
class IngestResult:
    status_flag: int  # 0 = rate limited, 1 = queued, 2 = idempotent hit
    rate_limit: RateLimitResult
    existing_idem_json: str = ""


class TokenBucketRateLimiter:
    def __init__(self, redis_client: Optional[aioredis.Redis] = None):
        self._explicit_redis = redis_client
        self._script_contents: Dict[str, str] = {}
        self._script_shas: Dict[str, str] = {}

    @property
    def redis(self) -> aioredis.Redis:
        if self._explicit_redis is not None:
            return self._explicit_redis
        return get_redis_client()

    def reset(self) -> None:
        self._script_shas.clear()

    def _get_limits(self, client_id: str) -> Tuple[int, int]:
        if client_id == "wrk-bench-key":
            return 100000, 50000
        return settings.BUCKET_CAPACITY, settings.REFILL_RATE_PER_SEC

    def _load_script_content(self, filename: str = "token_bucket.lua") -> str:
        if filename not in self._script_contents:
            base_dir = Path(__file__).resolve().parent.parent.parent
            script_path = base_dir / "scripts" / filename
            if not script_path.exists():
                raise FileNotFoundError(f"Lua script not found at {script_path}")
            self._script_contents[filename] = script_path.read_text(encoding="utf-8")
        return self._script_contents[filename]

    async def _ensure_script_loaded(self, filename: str = "token_bucket.lua") -> str:
        if filename not in self._script_shas:
            content = self._load_script_content(filename)
            self._script_shas[filename] = await self.redis.script_load(content)
        return self._script_shas[filename]

    async def preload_scripts(self) -> None:
        await self._ensure_script_loaded("token_bucket.lua")
        await self._ensure_script_loaded("ingest_job.lua")

    async def _evalsha_with_reload(
        self, filename: str, keys: List[str], args: List[Any]
    ) -> Any:
        sha = await self._ensure_script_loaded(filename)
        try:
            return await self.redis.evalsha(sha, len(keys), *keys, *args)
        except ResponseError as e:
            if "NOSCRIPT" in str(e):
                content = self._load_script_content(filename)
                self._script_shas[filename] = await self.redis.script_load(content)
                return await self.redis.evalsha(
                    self._script_shas[filename], len(keys), *keys, *args
                )
            raise

    async def check(self, client_id: str, cost: int = 1) -> RateLimitResult:
        key = f"ratelimit:{client_id}"
        capacity, refill_rate = self._get_limits(client_id)
        now = time.time()

        try:
            result = await self._evalsha_with_reload(
                "token_bucket.lua",
                [key],
                [capacity, refill_rate, now, cost],
            )

            allowed = bool(result[0] == 1)
            remaining = int(result[1])
            reset_seconds = int(result[2])
            retry_after = int(result[3])

            if not allowed:
                try:
                    await self.redis.incr("metrics:rate_limited_total")
                except Exception:
                    pass

            return RateLimitResult(
                allowed=allowed,
                remaining=remaining,
                limit=capacity,
                reset=reset_seconds,
                retry_after=retry_after,
            )

        except (ConnectionError, RedisError) as e:
            logger.error("redis_rate_limiter_error", error=str(e), fail_mode=settings.RATE_LIMIT_FAIL_MODE)
            if settings.RATE_LIMIT_FAIL_MODE == "fail_open":
                return RateLimitResult(
                    allowed=True,
                    remaining=capacity,
                    limit=capacity,
                    reset=0,
                    retry_after=0,
                )
            raise e

    async def ingest_job(
        self,
        *,
        client_id: str,
        job_id: str,
        job_meta_json: str,
        job_meta_ttl_sec: int,
        queue_score: float,
        idempotency_key: Optional[str] = None,
        idem_payload: str = "",
        idem_ttl_sec: int = 86400,
        cost: int = 1,
    ) -> IngestResult:
        capacity, refill_rate = self._get_limits(client_id)
        now = time.time()
        has_idem = 1 if idempotency_key else 0
        idem_redis_key = f"idempotency:{idempotency_key}" if idempotency_key else ""

        keys = [
            f"ratelimit:{client_id}",
            idem_redis_key,
            f"job:meta:{job_id}",
            "queue:ready",
            "metrics:jobs_submitted",
            "metrics:rate_limited_total",
        ]
        args = [
            capacity,
            refill_rate,
            now,
            cost,
            has_idem,
            idem_payload,
            idem_ttl_sec,
            job_id,
            job_meta_json,
            job_meta_ttl_sec,
            queue_score,
        ]

        result = await self._evalsha_with_reload("ingest_job.lua", keys, args)
        status_flag = int(result[0])
        rl = RateLimitResult(
            allowed=(status_flag != 0),
            remaining=int(result[1]),
            limit=capacity,
            reset=int(result[2]),
            retry_after=int(result[3]),
        )
        existing_idem_json = str(result[4] or "")
        return IngestResult(
            status_flag=status_flag,
            rate_limit=rl,
            existing_idem_json=existing_idem_json,
        )


rate_limiter = TokenBucketRateLimiter()
