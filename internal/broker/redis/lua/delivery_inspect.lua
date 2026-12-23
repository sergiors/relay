
local NOGROUP_ERR = 'NOGROUP no such stream or consumer group'

local streamType = redis.call('TYPE', KEYS[1])
local streamKind = streamType['ok']
if streamKind == 'none' then
  return redis.error_reply(NOGROUP_ERR)
end
if streamKind ~= 'stream' then
  return redis.error_reply('deliveryInspect: source key is not a stream')
end

local groups = redis.pcall('XINFO', 'GROUPS', KEYS[1])
if type(groups) ~= 'table' then
  return redis.error_reply('deliveryInspect: malformed group reply')
end
if groups.err then
  if missing_group(groups.err) then
    return redis.error_reply(NOGROUP_ERR)
  end
  return redis.error_reply('deliveryInspect: group lookup failed')
end

local lastDelivered, groupProblem =
  find_group_last_delivered(groups, ARGV[1])
if groupProblem == 'malformed' then
  return redis.error_reply('deliveryInspect: malformed group reply')
end
if groupProblem == 'missing' then
  return redis.error_reply(NOGROUP_ERR)
end

local pending = redis.pcall('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if type(pending) ~= 'table' then
  return redis.error_reply('deliveryInspect: pending lookup failed')
end
if pending.err then
  if missing_group(pending.err) then
    return redis.error_reply(NOGROUP_ERR)
  end
  return redis.error_reply('deliveryInspect: pending lookup failed')
end
if #pending > 0 then
  local entry = pending[1]
  if type(entry) ~= 'table' or type(entry[1]) ~= 'string' then
    return redis.error_reply('deliveryInspect: malformed pending reply')
  end
  if entry[1] ~= ARGV[2] then
    return redis.error_reply('deliveryInspect: malformed pending reply')
  end
  return 1
end

local cmp = cmp_id(lastDelivered, ARGV[2])
if cmp == nil then
  return redis.error_reply('deliveryInspect: unparseable stream id')
end

local entries = redis.pcall('XRANGE', KEYS[1], ARGV[2], ARGV[2])
if type(entries) ~= 'table' then
  return redis.error_reply('deliveryInspect: source lookup failed')
end
if entries.err then
  if missing_group(entries.err) then
    return redis.error_reply(NOGROUP_ERR)
  end
  return redis.error_reply('deliveryInspect: source lookup failed')
end

if #entries > 0 then
  if cmp < 0 then
    -- The group has not reached it yet: it will be delivered again.
    return 2
  end
  return 3
end

-- A missing body and empty PEL are ambiguous: XAUTOCLAIM may have purged a
-- dangling PEL entry, or retention may have trimmed it before delivery. Only
-- the ACK receipt distinguishes confirmed settlement from missing data.
local stateType = redis.call('TYPE', KEYS[2])['ok']
if stateType ~= 'none' and stateType ~= 'hash' then
  return redis.error_reply('deliveryInspect: invocation-state key is not a hash')
end
if stateType == 'hash' and redis.call('HGET', KEYS[2], ARGV[3]) == '1' then
  return 3
end
return 4
