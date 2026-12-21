
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
local fields = {'value', ARGV[3]}
local traceKeys = {'traceparent', 'tracestate', 'baggage'}
for i = 1, 3 do
  if ARGV[3 + i] ~= nil and ARGV[3 + i] ~= '' then
    fields[#fields + 1] = traceKeys[i]
    fields[#fields + 1] = ARGV[3 + i]
  end
end
local ok, err = pcall(redis.call, 'XADD', KEYS[2], '*', unpack(fields))
if not ok then
  redis.call('DEL', KEYS[1])
  return redis.error_reply(err)
end
return 1
