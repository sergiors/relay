if redis.call('HEXISTS', KEYS[1], ARGV[5]) == 1 then
  -- Terminal-retained (its message already left the PEL): never re-open it.
  return {0, 0, '0'}
end
local v = redis.call('HGET', KEYS[1], ARGV[1])
local now = ARGV[2]
if v then
  if v == 'ok' then
    return {0, 0, '0'}
  end
  local ea = parse_exhausted(v)
  if ea then
    return {0, tonumber(ea), '0'}
  end
  local dl, a = parse_active(v, 'running')
  if not dl then dl, a = parse_active(v, 'next_attempt_at') end
  if dl then
    -- Protected strictly while now < deadline (exact integer-ms compare).
    if lt_uint(now, dl) then
      return {0, tonumber(a), dl}
    end
    -- Deadline reached (now >= deadline): eligible. Carry the attempt forward.
    local na = tonumber(a) + 1
    redis.call('HSET', KEYS[1], ARGV[1], 'running:'..ARGV[3]..':'..na..':'..ARGV[4])
    if ARGV[7] == '0' then
      redis.call('HDEL', KEYS[1], ARGV[6])
    else
      redis.call('HSET', KEYS[1], ARGV[6], ARGV[7])
    end
    redis.call('PERSIST', KEYS[1])
    return {1, na, '0'}
  end
  -- Malformed values fail closed on the event path: overwriting an ambiguous
  -- marker would erase an obligation we cannot interpret. The schedule path
  -- keeps its own admission semantics.
  return redis.error_reply('tryStart: invocation "'..ARGV[1]..'" has a malformed invocation-state marker; refusing to overwrite')
end
-- Absent: a fresh claim starts at attempt 1.
redis.call('HSET', KEYS[1], ARGV[1], 'running:'..ARGV[3]..':1:'..ARGV[4])
if ARGV[7] == '0' then
  redis.call('HDEL', KEYS[1], ARGV[6])
else
  redis.call('HSET', KEYS[1], ARGV[6], ARGV[7])
end
redis.call('PERSIST', KEYS[1])
return {1, 1, '0'}
