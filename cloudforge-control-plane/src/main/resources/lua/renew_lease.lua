-- Atomically renew lease TTL only if current owner matches {workerId}:{fencingToken}.
-- KEYS[1] = lease:node:{nodeId}
-- ARGV[1] = {workerId}:{fencingToken}
-- ARGV[2] = ttlMs
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return 0
