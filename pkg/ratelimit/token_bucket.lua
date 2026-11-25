-- Atomic token-bucket check-and-decrement. Redis executes Lua scripts
-- single-threaded, so this whole read-modify-write is race-free even
-- under concurrent requests for the same key from different gateway pods.
--
-- KEYS[1] = bucket key
-- ARGV[1] = capacity (burst size)
-- ARGV[2] = refill rate (tokens per second)
-- ARGV[3] = current time (unix seconds, float)
-- returns 1 if the request is allowed, 0 if rate-limited

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

local bucket = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(bucket[1])
local ts = tonumber(bucket[2])

if tokens == nil then
  tokens = capacity
  ts = now
end

local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * refill_rate)

local allowed = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
end

redis.call("HMSET", key, "tokens", tokens, "ts", now)
redis.call("EXPIRE", key, 60)

return allowed
