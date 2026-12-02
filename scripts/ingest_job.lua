-- Atomic Token-Bucket Rate Limiter + Idempotency Check + Job Enqueue
-- KEYS[1]: ratelimit:{client_id}
-- KEYS[2]: idempotency:{idempotency_key} (or "" when has_idem == 0)
-- KEYS[3]: job:meta:{job_id}
-- KEYS[4]: queue:ready
-- KEYS[5]: metrics:jobs_submitted
-- KEYS[6]: metrics:rate_limited_total
--
-- ARGV[1]: capacity (maximum tokens)
-- ARGV[2]: refill_rate (tokens refilled per second)
-- ARGV[3]: current_timestamp (float seconds)
-- ARGV[4]: cost (tokens requested, default 1)
-- ARGV[5]: has_idem (1 if idempotency_key present, else 0)
-- ARGV[6]: idem_payload (JSON string stored on new idempotency key)
-- ARGV[7]: idem_ttl_sec (TTL in seconds for idempotency key)
-- ARGV[8]: job_id (UUID string)
-- ARGV[9]: job_meta_json (JSON string stored at KEYS[3])
-- ARGV[10]: job_meta_ttl_sec (TTL in seconds for job metadata)
-- ARGV[11]: queue_score (priority score for queue:ready)
--
-- Returns: { status_flag, remaining_tokens, reset_seconds, retry_after, existing_idem_json }
--   status_flag: 0 = rate-limited (429), 1 = newly queued (202), 2 = idempotent hit (200)

local rl_key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4] or 1)

if not now then
    local rtime = redis.call('TIME')
    now = tonumber(rtime[1]) + (tonumber(rtime[2]) / 1000000)
end

local data = redis.call('HMGET', rl_key, 'tokens', 'last_refill')
local tokens = tonumber(data[1])
local last_refill = tonumber(data[2])

if not tokens or not last_refill then
    tokens = capacity
    last_refill = now
else
    local elapsed = now - last_refill
    if elapsed > 0 then
        tokens = math.min(capacity, tokens + (elapsed * refill_rate))
        last_refill = now
    end
end

if tokens < cost then
    redis.call('HSET', rl_key, 'tokens', tokens, 'last_refill', last_refill)
    redis.call('EXPIRE', rl_key, 3600)
    redis.call('INCR', KEYS[6])

    local needed = cost - tokens
    local retry_after = math.max(1, math.ceil(needed / refill_rate))
    local missing = capacity - tokens
    local reset_seconds = math.max(0, math.ceil(missing / refill_rate))
    local remaining_tokens = math.max(0, math.floor(tokens))
    return { 0, remaining_tokens, reset_seconds, retry_after, "" }
end

tokens = tokens - cost
redis.call('HSET', rl_key, 'tokens', tokens, 'last_refill', last_refill)
redis.call('EXPIRE', rl_key, 3600)

local missing = capacity - tokens
local reset_seconds = math.max(0, math.ceil(missing / refill_rate))
local remaining_tokens = math.max(0, math.floor(tokens))

if tonumber(ARGV[5]) == 1 then
    local idem_ttl = tonumber(ARGV[7])
    local acquired = redis.call('SET', KEYS[2], ARGV[6], 'NX', 'EX', idem_ttl)
    if not acquired then
        local existing = redis.call('GET', KEYS[2]) or ""
        return { 2, remaining_tokens, reset_seconds, 0, existing }
    end
end

redis.call('SET', KEYS[3], ARGV[9], 'EX', tonumber(ARGV[10]))
redis.call('ZADD', KEYS[4], tonumber(ARGV[11]), ARGV[8])
redis.call('INCR', KEYS[5])

return { 1, remaining_tokens, reset_seconds, 0, "" }
