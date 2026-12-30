-- Atomically acquire a node execution lease only if unheld (NX) with millisecond TTL (PX).
-- KEYS[1] = lease:node:{nodeId}
-- ARGV[1] = {workerId}:{fencingToken}
-- ARGV[2] = ttlMs
local result = redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', tonumber(ARGV[2]))
if result then
    return 1
end
return 0
