
if redis.call('HEXISTS', KEYS[1], ARGV[4]) == 1 then return 0 end
local v = redis.call('HGET', KEYS[1], ARGV[1])
if v == 'ok' then return 1 end
if not v then return 0 end
local dl, a, tok = parse_active(v, 'running')
if not dl then dl, a, tok = parse_active(v, 'next_attempt_at') end
if not dl then return 0 end
if a ~= ARGV[2] or tok ~= ARGV[3] then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], 'ok')
redis.call('PERSIST', KEYS[1])
return 1
