
local groups = redis.pcall('XINFO', 'GROUPS', KEYS[1])
if type(groups) ~= 'table' then
  return redis.error_reply('group generation: group lookup failed')
end
if groups.err then
  if string.find(groups.err, 'no such key', 1, true) then
    return redis.error_reply('NOGROUP no such stream or consumer group')
  end
  return redis.error_reply(groups.err)
end

local found = false
for _, group in ipairs(groups) do
  for i = 1, #group, 2 do
    if group[i] == 'name' and group[i + 1] == ARGV[1] then
      found = true
      break
    end
  end
  if found then break end
end
if not found then
  return redis.error_reply('NOGROUP no such stream or consumer group')
end

local token = redis.call('GET', KEYS[2])
if not token then
  redis.call('SET', KEYS[2], ARGV[2], 'NX')
  token = redis.call('GET', KEYS[2])
end
return token
