-- wrk POST /v1/jobs pure-2xx benchmark script
wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"
wrk.headers["X-API-Key"] = "wrk-bench-key"
wrk.body = '{"task_type": "sleep", "payload": {"duration_sec": 0.01}}'

local threads = {}

function setup(thread)
    table.insert(threads, thread)
end

function init(args)
    count_2xx = 0
    count_429 = 0
    count_5xx = 0
    count_other = 0
end

function response(status, headers, body)
    if status >= 200 and status < 300 then
        count_2xx = count_2xx + 1
    elseif status == 429 then
        count_429 = count_429 + 1
    elseif status >= 500 and status < 600 then
        count_5xx = count_5xx + 1
    else
        count_other = count_other + 1
    end
end

function done(summary, latency, requests)
    local total_2xx = 0
    local total_429 = 0
    local total_5xx = 0
    local total_other = 0

    for _, thread in ipairs(threads) do
        total_2xx = total_2xx + (thread:get("count_2xx") or 0)
        total_429 = total_429 + (thread:get("count_429") or 0)
        total_5xx = total_5xx + (thread:get("count_5xx") or 0)
        total_other = total_other + (thread:get("count_other") or 0)
    end

    local duration_sec = summary.duration / 1000000.0
    local rps_2xx = duration_sec > 0 and (total_2xx / duration_sec) or 0
    io.write(string.format(
        "\n[WRK_STATUS_BREAKDOWN] 2xx=%d (%.2f req/s) | 429=%d | 5xx=%d | other=%d | errors(connect=%d,read=%d,write=%d,status=%d,timeout=%d)\n",
        total_2xx, rps_2xx, total_429, total_5xx, total_other,
        summary.errors.connect, summary.errors.read, summary.errors.write,
        summary.errors.status, summary.errors.timeout
    ))
end
