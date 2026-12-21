
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
if redis.call('HEXISTS', KEYS[1], ARGV[3]) == 1 then
  local pending = redis.pcall('XPENDING', KEYS[2], ARGV[1], ARGV[2], ARGV[2], 1)
  if type(pending) ~= 'table' then return redis.error_reply('makeRecoverable: pending lookup failed') end
  if pending.err then
    if string.find(pending.err, 'NOGROUP', 1, true) or string.find(pending.err, 'no such key', 1, true) then
      return 0
    end
    return redis.error_reply('makeRecoverable: pending lookup failed')
  end
  if #pending == 0 or type(pending[1]) ~= 'table' or pending[1][1] ~= ARGV[2] then return 0 end
  redis.call('PERSIST', KEYS[1])
  return 1
end
redis.call('PERSIST', KEYS[1])
return 1
