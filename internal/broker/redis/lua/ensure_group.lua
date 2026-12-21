
local streamKind = redis.call('TYPE', KEYS[1])['ok']
if streamKind ~= 'none' and streamKind ~= 'stream' then
  return redis.error_reply('consumer group creation: stream key is not a stream')
end

local groupExists = false
if streamKind == 'stream' then
  local groups = redis.pcall('XINFO', 'GROUPS', KEYS[1])
  if type(groups) ~= 'table' then
    return redis.error_reply('consumer group creation: group lookup failed')
  end
  if groups.err then
    return redis.error_reply(groups.err)
  end
  for _, group in ipairs(groups) do
    for i = 1, #group, 2 do
      if group[i] == 'name' and group[i + 1] == ARGV[1] then
        groupExists = true
        break
      end
    end
    if groupExists then break end
  end
end

if groupExists then
  local token = redis.call('GET', KEYS[2])
  if not token then
    redis.call('SET', KEYS[2], ARGV[2], 'NX')
    token = redis.call('GET', KEYS[2])
  end
  return 'existing:' .. token
end

-- Rotate before creating the group. Lua scripts serialize commands but do not
-- roll back earlier writes when a later command returns a runtime error.
local previousToken = redis.call('GET', KEYS[2])
redis.call('SET', KEYS[2], ARGV[2])
local result = redis.pcall('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0', 'MKSTREAM')
if type(result) == 'table' and result.err then
  if string.find(result.err, 'BUSYGROUP', 1, true) then
    if previousToken then redis.call('SET', KEYS[2], previousToken) end
    local token = redis.call('GET', KEYS[2])
    return 'existing:' .. token
  end
  return redis.error_reply(result.err)
end

return 'created:' .. ARGV[2]
