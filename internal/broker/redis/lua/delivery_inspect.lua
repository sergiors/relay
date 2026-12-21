
local function parse_id(s)
  if type(s) ~= 'string' then return nil end
  local ms, seq = string.match(s, '^(%d+)%-(%d+)$')
  if not ms then return nil end
  return ms, seq
end

local function cmp_uint(a, b)
  if #a ~= #b then
    if #a < #b then return -1 end
    return 1
  end
  if a == b then return 0 end
  if a < b then return -1 end
  return 1
end

local function cmp_id(a, b)
  local am, as = parse_id(a)
  local bm, bs = parse_id(b)
  if not am or not bm then return nil end
  local c = cmp_uint(am, bm)
  if c ~= 0 then return c end
  return cmp_uint(as, bs)
end

local function contains(s, needle)
  if type(s) ~= 'string' then return false end
  return string.find(s, needle, 1, true) ~= nil
end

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
  if contains(groups.err, 'NOGROUP') or contains(groups.err, 'no such key') then
    return redis.error_reply(NOGROUP_ERR)
  end
  return redis.error_reply('deliveryInspect: group lookup failed')
end

local lastDelivered = nil
for _, g in ipairs(groups) do
  if type(g) ~= 'table' then
    return redis.error_reply('deliveryInspect: malformed group reply')
  end
  local name = nil
  local ldid = nil
  for i = 1, #g, 2 do
    if g[i] == 'name' then name = g[i+1] end
    if g[i] == 'last-delivered-id' then ldid = g[i+1] end
  end
  if name == ARGV[1] then
    lastDelivered = ldid
    break
  end
end
if lastDelivered == nil then
  return redis.error_reply(NOGROUP_ERR)
end
if type(lastDelivered) ~= 'string' then
  return redis.error_reply('deliveryInspect: malformed group reply')
end

local pending = redis.pcall('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if type(pending) ~= 'table' then
  return redis.error_reply('deliveryInspect: pending lookup failed')
end
if pending.err then
  if contains(pending.err, 'NOGROUP') or contains(pending.err, 'no such key') then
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
  if contains(entries.err, 'NOGROUP') or contains(entries.err, 'no such key') then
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
