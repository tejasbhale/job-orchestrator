-- Token bucket rate limiter: atomic check-and-take.
--
-- KEYS[1] = bucket key ("ratelimit:{targetService}")
-- ARGV[1] = capacity        (max tokens the bucket holds = max burst)
-- ARGV[2] = refill per sec  (steady-state dispatch rate)
--
-- Returns 1 if a token was taken (dispatch allowed), 0 if the bucket is empty (defer).
--
-- Why a script at all: the operation is read-modify-write (read tokens, refill by elapsed
-- time, decrement if available). Done from the application in separate commands, two workers
-- could both read "1 token left" and both dispatch. Redis executes a script atomically on its
-- single command thread, so check-and-take is indivisible across every worker in every
-- process, with no locks.
--
-- Why redis TIME and not a JVM timestamp: many worker processes share one bucket; using the
-- Redis server's clock makes refill arithmetic immune to clock skew between those processes.

local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])

local t = redis.call('TIME')                       -- {seconds, microseconds}
local now_ms = t[1] * 1000 + math.floor(t[2] / 1000)

local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(bucket[1])
local ts = tonumber(bucket[2])

if tokens == nil then
  -- New bucket starts full: a service that hasn't been called recently can absorb a burst.
  tokens = capacity
  ts = now_ms
end

-- Lazy refill: tokens accrue continuously (fractional) based on time since last touch.
local elapsed_ms = math.max(0, now_ms - ts)
tokens = math.min(capacity, tokens + (elapsed_ms / 1000.0) * rate)

local allowed = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now_ms)

-- Housekeeping: once idle long enough to be full again, the key can vanish — a missing
-- bucket and a full bucket are indistinguishable (see the nil branch above).
if rate > 0 then
  local ttl_ms = math.ceil(((capacity - tokens) / rate) * 1000) + 60000
  redis.call('PEXPIRE', KEYS[1], ttl_ms)
end

return allowed
