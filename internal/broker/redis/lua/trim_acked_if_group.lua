
local kt = redis.call('TYPE', KEYS[1])
local kind = kt['ok']
if kind == 'none' then
  return {0, 0}
end
if kind ~= 'stream' then
  return redis.error_reply('retention: source key is not a stream')
end

local groups = redis.pcall('XINFO', 'GROUPS', KEYS[1])
if type(groups) ~= 'table' then
  return redis.error_reply('retention: malformed group reply')
end
if groups.err then
  local msg = tostring(groups.err)
  if string.find(msg, 'no such key', 1, true) ~= nil then
    return {0, 0}
  end
  return redis.error_reply('retention: group lookup failed')
end

local found = false
for _, g in ipairs(groups) do
  if type(g) ~= 'table' then
    return redis.error_reply('retention: malformed group reply')
  end
  for i = 1, #g, 2 do
    if g[i] == 'name' and g[i+1] == ARGV[1] then
      found = true
      break
    end
  end
  if found then break end
end
if not found then
  return {0, 0}
end

if ARGV[4] == '' then
  return redis.error_reply('retention: trim mode is required')
end

local limit = tonumber(ARGV[3]) or 0
if limit > 0 then
  return {1, redis.call('XTRIM', KEYS[1], 'MINID', '~', ARGV[2], 'LIMIT', limit, ARGV[4])}
end
return {1, redis.call('XTRIM', KEYS[1], 'MINID', '~', ARGV[2], ARGV[4])}
