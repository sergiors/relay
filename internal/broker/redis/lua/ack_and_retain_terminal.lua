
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

-- Component-exact comparison of two canonical "<ms>-<seq>" stream IDs.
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

-- A missing stream/group is the only condition that authorizes recovery. Other
-- command errors (WRONGTYPE, ACL, protocol, transport-in-script) stay generic:
-- treating them as NOGROUP would recreate a group that was never lost.
local function missing_group(errstr)
  return contains(errstr, 'NOGROUP') or contains(errstr, 'no such key')
end

local NOGROUP_ERR = 'NOGROUP no such stream or consumer group'
local LOOKUP_ERR = 'ackAndRetainTerminal: group lookup failed'
local MALFORMED_ERR = 'ackAndRetainTerminal: malformed group reply'
local PENDING_ERR = 'ackAndRetainTerminal: pending lookup failed'
local SOURCE_ERR = 'ackAndRetainTerminal: source lookup failed'
local ID_ERR = 'ackAndRetainTerminal: unparseable stream id'

local ttl = tonumber(ARGV[4])
if ttl == nil then ttl = 0 end

-- A same-name consumer can own both an old and replayed PEL entry after another
-- process recreates the group, so check the shared generation before any write.
local currentGeneration = redis.call('GET', KEYS[3])
if not currentGeneration or currentGeneration ~= ARGV[8] then
  return {4, 0, 0}
end

local kt = redis.call('TYPE', KEYS[1])
local kind = kt['ok']
if kind ~= 'none' and kind ~= 'hash' then
  return redis.error_reply('ackAndRetainTerminal: invocation-state key is not a hash')
end

local streamKind = redis.call('TYPE', KEYS[2])['ok']
if streamKind == 'none' then
  return redis.error_reply(NOGROUP_ERR)
end
if streamKind ~= 'stream' then
  return redis.error_reply('ackAndRetainTerminal: stream key is not a stream')
end

local groups = redis.pcall('XINFO', 'GROUPS', KEYS[2])
if type(groups) ~= 'table' then
  return redis.error_reply(LOOKUP_ERR)
end
if groups.err then
  if missing_group(groups.err) then return redis.error_reply(NOGROUP_ERR) end
  return redis.error_reply(LOOKUP_ERR)
end
local lastDelivered = nil
for _, g in ipairs(groups) do
  if type(g) ~= 'table' then return redis.error_reply(MALFORMED_ERR) end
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
  return redis.error_reply(MALFORMED_ERR)
end

local pending = redis.pcall('XPENDING', KEYS[2], ARGV[1], ARGV[2], ARGV[2], 1)
if type(pending) ~= 'table' then
  return redis.error_reply(PENDING_ERR)
end
if pending.err then
  if missing_group(pending.err) then return redis.error_reply(NOGROUP_ERR) end
  return redis.error_reply(PENDING_ERR)
end

local status = 0
local pendingOwner = nil
if #pending > 0 then
  local entry = pending[1]
  if type(entry) ~= 'table' or type(entry[1]) ~= 'string' or type(entry[2]) ~= 'string' then
    return redis.error_reply(PENDING_ERR)
  end
  if entry[1] ~= ARGV[2] then
    return redis.error_reply(PENDING_ERR)
  end
  pendingOwner = entry[2]
  if ARGV[5] ~= '' and pendingOwner ~= ARGV[5] then
    status = 2
  end
else
  local c = cmp_id(lastDelivered, ARGV[2])
  if c == nil then
    return redis.error_reply(ID_ERR)
  end
  local entries = redis.pcall('XRANGE', KEYS[2], ARGV[2], ARGV[2])
  if type(entries) ~= 'table' then
    return redis.error_reply(SOURCE_ERR)
  end
  if entries.err then
    if missing_group(entries.err) then return redis.error_reply(NOGROUP_ERR) end
    return redis.error_reply(SOURCE_ERR)
  end
  if #entries > 0 then
    if c < 0 then
      status = 1
    end
  else
    local hasReceipt = false
    if kind == 'hash' then
      hasReceipt = redis.call('HGET', KEYS[1], ARGV[6]) == '1'
    end
    if not hasReceipt then
      status = 3
    end
  end
end

if status ~= 0 then
  return {status, 0, 0}
end

local hasHash = kind == 'hash'
local alreadyTerminal = false
if hasHash then
  alreadyTerminal = redis.call('HEXISTS', KEYS[1], ARGV[3]) == 1
end

local removed = 0
local trackReceipt = ARGV[7] == '1'
local hasReceipt = false
if hasHash then
  hasReceipt = redis.call('HGET', KEYS[1], ARGV[6]) == '1'
end
local writeReceipt = trackReceipt or (hasHash and alreadyTerminal and not hasReceipt)
if pendingOwner ~= nil then
  if hasHash then
    if not alreadyTerminal then redis.call('HSET', KEYS[1], ARGV[3], '1') end
    -- A terminal hash may arrive here with an old retention TTL from a prior
    -- ACK. It is live in the PEL again, so make it persistent before XACK too.
    redis.call('PERSIST', KEYS[1])
  end
  removed = redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])

  if removed == 1 then
    if hasHash then
      redis.call('HSET', KEYS[1], ARGV[3], '1')
      if writeReceipt then redis.call('HSET', KEYS[1], ARGV[6], '1') end
    elseif writeReceipt then
      redis.call('HSET', KEYS[1], ARGV[3], '1', ARGV[6], '1')
      hasHash = true
    end
    if hasHash then
      if ttl > 0 then
        redis.call('PEXPIRE', KEYS[1], ttl)
      else
        redis.call('PERSIST', KEYS[1])
      end
    end
  end
else
  if not hasHash and writeReceipt then
    redis.call('HSET', KEYS[1], ARGV[3], '1', ARGV[6], '1')
    hasHash = true
  elseif hasHash then
    if not alreadyTerminal then
      redis.call('HSET', KEYS[1], ARGV[3], '1')
      redis.call('PERSIST', KEYS[1])
    end
    if writeReceipt and not hasReceipt then
      redis.call('HSET', KEYS[1], ARGV[6], '1')
    end
  end
  if hasHash then
    if ttl > 0 then
      if redis.call('PTTL', KEYS[1]) < 0 then
        redis.call('PEXPIRE', KEYS[1], ttl)
      end
    else
      redis.call('PERSIST', KEYS[1])
    end
  end
end

return {0, removed, hasHash and 1 or 0}
