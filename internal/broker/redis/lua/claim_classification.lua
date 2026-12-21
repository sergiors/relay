
if redis.call('HEXISTS', KEYS[1], ARGV[2]) == 1 then
  -- Terminal-retained: classification has already been settled; report the
  -- claim as already taken so a stale caller never counts the event again.
  return 0
end
local set = redis.call('HSETNX', KEYS[1], ARGV[1], '1')
if set == 1 then
  redis.call('PERSIST', KEYS[1])
end
return set
