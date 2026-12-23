
if ARGV[10] == '1' and ARGV[9] == '0' then
  return redis.error_reply('tryStartScheduled: coordinated claim has no deployment generation')
end
local function claim(v, now)
  -- Shared eligibility/claim decision over the caller's invocation field value.
  -- Returns one of:
  --   {'started', attempt}
  --   {'protected', attempt, deadline}
  --   {'terminal', attempt}
  --   {'eligible', attempt}   (absent: fresh claim at attempt 1)
  if v then
    if v == 'ok' then return {'terminal', 0} end
    local ea = parse_exhausted(v)
    if ea then return {'terminal', tonumber(ea)} end
    local dl, a = parse_active(v, 'running')
    if not dl then dl, a = parse_active(v, 'next_attempt_at') end
    if dl then
      if lt_uint(now, dl) then return {'protected', tonumber(a), dl} end
      return {'eligible', tonumber(a)}
    end
  end
  if v then return {'malformed'} end
  return {'eligible', 0}
end

if redis.call('HEXISTS', KEYS[1], ARGV[5]) == 1 then
  -- Terminal-retained (its message already left the PEL): never re-open it.
  return {2, 0, '0', redis.call('HGET', KEYS[1], ARGV[6]) or ''}
end

local currentMarker = redis.call('HGET', KEYS[1], ARGV[1])
local decision = claim(currentMarker, ARGV[2])
if decision[1] == 'malformed' then
  return redis.error_reply('tryStartScheduled: malformed invocation-state marker; refusing to overwrite')
end
if currentMarker then
  local generation = redis.call('HGET', KEYS[1], '__generation:'..ARGV[1])
  if not generation or
     not (generation == '0' or string.match(generation, '^[1-9]%d*$')) then
    return redis.error_reply('tryStartScheduled: invocation has malformed invocation-state generation; refusing to overwrite')
  end
  if ARGV[10] == '1' and generation == '0' then
    return redis.error_reply('tryStartScheduled: invocation has unproven invocation-state generation; refusing to overwrite')
  end
  if lt_uint(ARGV[9], generation) then
    return redis.error_reply('tryStartScheduled: invocation has a newer invocation-state generation; refusing to overwrite')
  end
end
local generationField = '__generation:'..ARGV[1]

local rejected = redis.call('HGET', KEYS[1], ARGV[8])
if rejected then
  -- A terminal pre-admission rejection was reserved by an earlier delivery (or a
  -- concurrent replica) BEFORE any admission: the occurrence can never be
  -- admitted, so no proposal may pin or claim it. The reserved kind is returned
  -- so the caller dispositions the occurrence exactly as the first delivery
  -- decided, even if the current template has since changed.
  return {5, 0, '0', '', rejected}
end

local pinned = redis.call('HGET', KEYS[1], ARGV[6])
local proposed = ARGV[7]

if pinned then
  -- A descriptor is already pinned by an earlier delivery. Only a caller that
  -- supplies EXACTLY that descriptor may claim; anyone else (no descriptor, or a
  -- different proposal) adopts it and retries, so an admitted occurrence is never
  -- cancelled and never re-admitted under another handler.
  if proposed == '' or proposed ~= pinned then
    return {3, 0, '0', pinned}
  end
elseif proposed == '' then
  -- No descriptor pinned and the caller has none to propose: the occurrence was
  -- never admitted and its schedule is gone — obsolete. Deliberately NO write:
  -- the caller reserves the rejection separately, atomically with the check for
  -- a concurrent admission (see reserveScheduleRejectionScript).
  return {4, 0, '0', ''}
end

if decision[1] == 'protected' then
  return {1, decision[2], decision[3], pinned or proposed}
end
if decision[1] == 'terminal' then
  return {2, decision[2], '0', pinned or proposed}
end
-- Eligible: pin the descriptor (only if absent) and claim, atomically.
if not pinned then
  redis.call('HSET', KEYS[1], ARGV[6], proposed)
end
local na = tonumber(decision[2]) + 1
redis.call('HSET', KEYS[1], ARGV[1], 'running:'..ARGV[3]..':'..na..':'..ARGV[4])
redis.call('HSET', KEYS[1], generationField, ARGV[9])
redis.call('PERSIST', KEYS[1])
return {0, na, '0', pinned or proposed}
