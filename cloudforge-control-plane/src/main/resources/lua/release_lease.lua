-- Atomically release lease only if current owner matches {workerId}:{fencingToken}.
-- KEYS[1] = lease:node:{nodeId}
-- ARGV[1] = {workerId}:{fencingToken}
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
