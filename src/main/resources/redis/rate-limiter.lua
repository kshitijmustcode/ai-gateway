-- KEYS[1]: rate-limit key for tenantId
-- ARGV: currentTimestampMs, estimatedTokens, rpmLimit, tpmLimit
-- Returns {1, remainingTokens} or {0, retryAfterMs}. -1 means the request exceeds burst capacity.
local window_ms = 60000
local max_limit = 2147483647
local max_timestamp = 2^53 - 1 - window_ms

local now = tonumber(ARGV[1])
local estimated_tokens = tonumber(ARGV[2])
local rpm_limit = tonumber(ARGV[3])
local tpm_limit = tonumber(ARGV[4])

local function is_integer_in_range(value, minimum, maximum)
    return value and value >= minimum and value <= maximum and value == math.floor(value)
end

if #KEYS ~= 1 or #ARGV ~= 4
        or not is_integer_in_range(now, 0, max_timestamp)
        or not is_integer_in_range(estimated_tokens, 0, max_limit)
        or not is_integer_in_range(rpm_limit, 1, max_limit)
        or not is_integer_in_range(tpm_limit, 1, max_limit) then
    return redis.error_reply('ERR invalid rate limiter arguments')
end

if estimated_tokens > tpm_limit then
    return {0, -1}
end

-- One request or token is worth window_ms credits, so refill stays in integer arithmetic.
local request_capacity = rpm_limit * window_ms
local token_capacity = tpm_limit * window_ms
local request_cost = window_ms
local token_cost = estimated_tokens * window_ms

local state = redis.call('HMGET', KEYS[1], 'timestamp', 'requests', 'tokens')
local last = tonumber(state[1]) or now
local effective_now = math.max(now, last)
local elapsed = math.min(effective_now - last, window_ms)
local requests = math.min(request_capacity, (tonumber(state[2]) or request_capacity) + elapsed * rpm_limit)
local tokens = math.min(token_capacity, (tonumber(state[3]) or token_capacity) + elapsed * tpm_limit)

if requests < request_cost or tokens < token_cost then
    local request_wait = math.ceil((request_cost - requests) / rpm_limit)
    local token_wait = math.ceil((token_cost - tokens) / tpm_limit)
    return {0, effective_now - now + math.max(request_wait, token_wait)}
end

-- Charge both buckets together. Retain state until both could have filled again.
redis.call('HSET', KEYS[1],
        'timestamp', string.format('%.0f', effective_now),
        'requests', string.format('%.0f', requests - request_cost),
        'tokens', string.format('%.0f', tokens - token_cost))
redis.call('PEXPIRE', KEYS[1], window_ms + effective_now - now)
return {1, math.floor((tokens - token_cost) / window_ms)}
