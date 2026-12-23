
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
  return {0, ''}
end
local existing = redis.call('HGET', KEYS[1], ARGV[2])
if existing then
  return {1, existing}
end
-- Classify every invocation marker present (if any), with a fixed precedence:
-- an ACTIVE marker (running/backoff) WINS and keeps the message pending;
-- otherwise a terminal exhausted marker reports each "<app>/<handler>" + attempt
-- still owed a DLQ entry; otherwise a terminal "ok" reports a completion ACK.
-- This runs whether or not a descriptor is pinned, because a pinned descriptor
-- can accompany a terminal marker (a current-version delivery pinned + claimed,
-- then completed/exhausted but crashed before its ACK/DLQ): a rejection must
-- never overwrite that disposition.
local all = redis.call('HGETALL', KEYS[1])
local active = false
local complete = false
local exhausted = {}
for i = 1, #all, 2 do
  local field = all[i]
  local v = all[i+1]
  if string.sub(field, 1, 2) ~= '__' then
    if v == 'ok' then
      complete = true
    else
      local dl = parse_active(v, 'running')
      if not dl then dl = parse_active(v, 'next_attempt_at') end
      if dl then
        active = true
      else
        local a = parse_exhausted(v)
        if a then
          exhausted[#exhausted+1] = field
          exhausted[#exhausted+1] = a
        else
          return redis.error_reply('reserveScheduleRejection: malformed invocation-state marker; refusing to overwrite')
        end
      end
    end
    local generation = redis.call('HGET', KEYS[1], '__generation:'..field)
    if not generation or
       not (generation == '0' or string.match(generation, '^[1-9]%d*$')) then
      return redis.error_reply('reserveScheduleRejection: malformed invocation-state generation; refusing to overwrite')
    end
  end
end
local function marker_payload()
  local out = {}
  if active then
    out[1] = 'active'
    return out
  end
  if #exhausted > 0 then
    out[1] = 'exhausted'
    for j = 1, #exhausted do out[#out+1] = exhausted[j] end
    return out
  end
  if complete then
    out[1] = 'complete'
    return out
  end
  out[1] = 'none'
  return out
end
local pinned = redis.call('HGET', KEYS[1], ARGV[3])
if pinned then
  -- A descriptor is pinned: return it for adoption PLUS the marker
  -- classification, so TryStartScheduled still adopts the descriptor while a
  -- reserve-only (app-absent) caller can complete a terminal disposition.
  local reply = {2, pinned}
  local payload = marker_payload()
  for j = 1, #payload do reply[#reply+1] = payload[j] end
  return reply
end
local payload = marker_payload()
if payload[1] ~= 'none' then
  return redis.error_reply('reserveScheduleRejection: invocation marker without schedule descriptor')
end
redis.call('HSET', KEYS[1], ARGV[2], ARGV[4])
redis.call('PERSIST', KEYS[1])
return {3, ARGV[4]}
