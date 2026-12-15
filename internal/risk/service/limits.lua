-- Atomic check-and-reserve for one outgoing money movement.
-- All keys share the {user_id} hash tag, so this also runs on Redis Cluster.
--
-- KEYS[1] idempotency key  -> cached decision for a retried operation
-- KEYS[2] ops counter       (per user, per minute window)
-- KEYS[3] amount counter    (per user, per day)
-- ARGV[1] amount_cents   ARGV[2] max ops per minute
-- ARGV[3] max cents/day  ARGV[4] idempotency TTL seconds
--
-- Returns "allow" or "deny:<reason>". An allowed operation reserves its
-- quota immediately; if the movement then fails (e.g. insufficient funds)
-- the reservation is kept. That errs on the conservative side, which is
-- the right direction for a fraud control.
local prev = redis.call('GET', KEYS[1])
if prev then
  return prev
end

local function decide(result)
  redis.call('SET', KEYS[1], result, 'EX', ARGV[4])
  return result
end

local ops = tonumber(redis.call('GET', KEYS[2]) or '0')
if ops + 1 > tonumber(ARGV[2]) then
  return decide('deny:velocity')
end

local amount = tonumber(ARGV[1])
local spent = tonumber(redis.call('GET', KEYS[3]) or '0')
if spent + amount > tonumber(ARGV[3]) then
  return decide('deny:daily_limit')
end

redis.call('INCR', KEYS[2])
redis.call('EXPIRE', KEYS[2], 120)
redis.call('INCRBY', KEYS[3], amount)
redis.call('EXPIRE', KEYS[3], 172800)
return decide('allow')
