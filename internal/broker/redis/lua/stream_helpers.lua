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

-- Missing stream/group is the only condition that authorizes recovery. Other
-- command errors (WRONGTYPE, ACL, protocol, transport-in-script) stay generic:
-- treating them as NOGROUP would recreate a group that was never lost.
local function missing_group(errstr)
  return contains(errstr, 'NOGROUP') or contains(errstr, 'no such key')
end

-- Returns the named group's last-delivered ID and a status of "ok",
-- "missing", or "malformed".
-- A found group without a last-delivered ID remains "missing" for
-- compatibility with the callers' NOGROUP classification.
local function find_group_last_delivered(groups, name)
  local lastDelivered = nil
  for _, g in ipairs(groups) do
    if type(g) ~= 'table' then return nil, 'malformed' end
    local groupName = nil
    local ldid = nil
    for i = 1, #g, 2 do
      if g[i] == 'name' then groupName = g[i+1] end
      if g[i] == 'last-delivered-id' then ldid = g[i+1] end
    end
    if groupName == name then
      lastDelivered = ldid
      break
    end
  end
  if lastDelivered == nil then return nil, 'missing' end
  if type(lastDelivered) ~= 'string' then return nil, 'malformed' end
  return lastDelivered, 'ok'
end
