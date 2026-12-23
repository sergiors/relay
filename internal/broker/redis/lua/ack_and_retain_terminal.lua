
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
local lastDelivered, groupProblem =
  find_group_last_delivered(groups, ARGV[1])
if groupProblem == 'malformed' then
  return redis.error_reply(MALFORMED_ERR)
end
if groupProblem == 'missing' then
  return redis.error_reply(NOGROUP_ERR)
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

-- Matching eligibility: the caller supplies the runner's current authoritative
-- matching snapshot (ARGV[10] complete flag, ARGV[11] evaluation clock in unix
-- ms, ARGV[12] deployment generation, ARGV[13] coordinated flag,
-- ARGV[14] matched count, then the
-- canonical matched invocation identities).
-- Only a complete snapshot may retire markers for invocations absent from the
-- matched set: complete "ok" markers and elapsed (unprotected) running/retry
-- markers are retired in this same atomic step. Exhausted markers always remain
-- dead-letter obligations, and a matching or still-protected active claim keeps
-- refusing settlement. An incomplete snapshot (flag 0) retires nothing and
-- preserves the previous coverage semantics exactly.
if ARGV[10] ~= '0' and ARGV[10] ~= '1' then
  return redis.error_reply('ackAndRetainTerminal: malformed eligibility flag')
end
local eligibleComplete = ARGV[10] == '1'
local nowMs = ARGV[11]
if type(nowMs) ~= 'string' or not string.match(nowMs, '^[1-9]%d*$') then
  return redis.error_reply('ackAndRetainTerminal: malformed eligibility clock')
end
local snapshotGeneration = ARGV[12]
if not is_canonical_generation(snapshotGeneration) then
  return redis.error_reply('ackAndRetainTerminal: malformed eligibility generation')
end
local coordinatedSnapshot = ARGV[13]
if coordinatedSnapshot ~= '0' and coordinatedSnapshot ~= '1' then
  return redis.error_reply('ackAndRetainTerminal: malformed coordinated flag')
end
local matchedCountArg = ARGV[14]
if type(matchedCountArg) ~= 'string' or
   not (matchedCountArg == '0' or string.match(matchedCountArg, '^[1-9]%d*$')) then
  return redis.error_reply('ackAndRetainTerminal: malformed eligibility count')
end
local matchedCount = tonumber(matchedCountArg)
if matchedCount == nil or #ARGV < 14 + matchedCount then
  return redis.error_reply('ackAndRetainTerminal: malformed eligibility arguments')
end
local eligible = {}
for i = 1, matchedCount do
  local field = ARGV[14 + i]
  if type(field) ~= 'string' or field == '' or
     string.sub(field, 1, 2) == '__' or
     string.match(field, '^[^/]*$') or
     string.match(field, '^/') or string.match(field, '/$') then
    return redis.error_reply('ackAndRetainTerminal: malformed eligibility invocation')
  end
  if eligible[field] ~= nil then
    return redis.error_reply('ackAndRetainTerminal: duplicate eligibility invocation')
  end
  eligible[field] = true
end
local coverageStart = 15 + matchedCount

-- Every invocation marker must carry a canonical admitting generation before
-- settlement, including markers still present in the matched set. One snapshot
-- serves the generation checks, coverage scan, retirement checks, and terminal
-- field reads; this script performs no write until all validation passes.
local hashFields = nil
local hashValues = nil
if kind == 'hash' then
  local all = redis.call('HGETALL', KEYS[1])
  local values = {}
  for i = 1, #all, 2 do
    values[all[i]] = all[i+1]
  end
  hashFields = all
  hashValues = values
  for i = 1, #all, 2 do
    local field = all[i]
    if string.sub(field, 1, 2) ~= '__' then
      if string.match(field, '^[^/]*$') or
         string.match(field, '^/') or string.match(field, '/$') then
        return {5, 0, 0, 'malformed_invocation_field', field}
      end
      local generation = values['__generation:'..field]
      if not is_canonical_generation(generation) then
        return {5, 0, 0, 'malformed_invocation_generation', field}
      end
      if (coordinatedSnapshot == '1' or snapshotGeneration ~= '0') and
         generation == '0' then
        return {5, 0, 0, 'malformed_invocation_generation', field}
      end
      local value = all[i+1]
      if ARGV[9] == '1' and value ~= 'ok' then
        if parse_active_marker(value) then
          return {5, 0, 0, 'unresolved_invocation', field}
        end
        if parse_exhausted(value) then
          return {5, 0, 0, 'uncovered_exhausted_invocation', field}
        end
        return {5, 0, 0, 'malformed_invocation', field}
      end
    end
  end
end

-- A removed marker may be retired only when its admitting deployment generation
-- is no newer than this attested snapshot. Missing or malformed generations are
-- invalid state and fail closed.
local function retirementStatus(field)
  local value = hashValues['__generation:'..field]
  if not is_canonical_generation(value) then return 'malformed' end
  if snapshotGeneration == '0' then
    if value == '0' then return 'ok' end
    return 'newer'
  end
  if value == '0' then return 'malformed' end
  if value == snapshotGeneration or lt_uint(value, snapshotGeneration) then
    return 'ok'
  end
  return 'newer'
end
local coverageArgCount = #ARGV - (coverageStart - 1)
if coverageArgCount < 0 or (coverageArgCount % 2 ~= 0) then
  return redis.error_reply('ackAndRetainTerminal: malformed coverage arguments')
end

-- Complete atomic invocation coverage. A settlement must account for every
-- non-reserved invocation field in the hash: "ok" is terminal complete, a
-- canonical exhausted marker must be covered by a supplied (invocation, attempt)
-- obligation, and any unresolved nonterminal (even with an elapsed deadline),
-- noncanonical, or malformed marker refuses BEFORE any write or ACK. Reserved
-- sibling fields begin with "__" and are never invocation identities.
--
-- When the only unmet obligations are uncovered canonical exhausted markers,
-- status 6 returns their bounded {invocation, attempt} pairs WITHOUT writing or
-- ACKing, so the caller can persist dead letters and revalidate settlement once.
-- Unresolved, noncanonical, or malformed state returns status 5 with no
-- recovery metadata.
local MAX_COVERAGE = 1024
local skipCoverage = ARGV[9] == '1'
local retired = {}
local retiredCount = 0
if not skipCoverage then
  local covered = {}
  local coveredCount = 0
  for i = coverageStart, #ARGV, 2 do
    local field = ARGV[i]
    local attempt = ARGV[i + 1]
    if type(field) ~= 'string' or field == '' or
       string.sub(field, 1, 2) == '__' or
       type(attempt) ~= 'string' or
       not string.match(attempt, '^[1-9]%d*$') or
       string.match(field, '^[^/]*$') or
       string.match(field, '^/') or
       string.match(field, '/$') then
      return redis.error_reply('ackAndRetainTerminal: malformed coverage argument')
    end
    if covered[field] ~= nil then
      return redis.error_reply('ackAndRetainTerminal: duplicate coverage invocation')
    end
    coveredCount = coveredCount + 1
    if coveredCount > MAX_COVERAGE then
      return redis.error_reply('ackAndRetainTerminal: too many coverage obligations')
    end
    covered[field] = attempt
  end

  if kind == 'none' then
    for field, _ in pairs(covered) do
      return {5, 0, 0, 'missing_covered_exhausted', field}
    end
  else
    local observed = {}
    local uncovered = {}
    local uncoveredCount = 0
    for i = 1, #hashFields, 2 do
      local field = hashFields[i]
      local v = hashFields[i+1]
      if string.sub(field, 1, 2) ~= '__' then
        if v == 'ok' then
          -- completed terminal marker; no dead-letter obligation.
          if eligibleComplete and not eligible[field] then
            local status = retirementStatus(field)
            if status == 'malformed' then
              return {5, 0, 0, 'malformed_invocation_generation', field}
            elseif status == 'newer' then
              return {5, 0, 0, 'newer_invocation_generation', field}
            end
            retiredCount = retiredCount + 1
            retired[retiredCount] = field
          end
        else
          local attempt = parse_exhausted(v)
          if attempt then
            if covered[field] == nil then
              uncoveredCount = uncoveredCount + 1
              if uncoveredCount > MAX_COVERAGE then
                return {5, 0, 0, 'too_many_uncovered_exhausted', ''}
              end
              uncovered[#uncovered+1] = field
              uncovered[#uncovered+1] = attempt
            elseif covered[field] ~= tostring(attempt) then
              return {5, 0, 0, 'exhausted_attempt_mismatch', field}
            else
              observed[field] = true
            end
          else
            local dl = parse_active_marker(v)
            if dl then
              -- An ineligible invocation whose claim deadline elapsed is
              -- unprotected (removed-invocation convergence); an eligible one or
              -- a still-protected claim keeps refusing settlement.
              if eligibleComplete and not eligible[field] and not lt_uint(nowMs, dl) then
                local status = retirementStatus(field)
                if status == 'malformed' then
                  return {5, 0, 0, 'malformed_invocation_generation', field}
                elseif status == 'newer' then
                  return {5, 0, 0, 'newer_invocation_generation', field}
                end
                retiredCount = retiredCount + 1
                retired[retiredCount] = field
              else
                return {5, 0, 0, 'unresolved_invocation', field}
              end
            elseif string.match(v, '^running:') or
                   string.match(v, '^next_attempt_at:') then
              return {5, 0, 0, 'noncanonical_nonterminal', field}
            else
              return {5, 0, 0, 'malformed_invocation', field}
            end
          end
        end
      end
    end
    for field, _ in pairs(covered) do
      if not observed[field] then
        return {5, 0, 0, 'missing_covered_exhausted', field}
      end
    end
    if uncoveredCount > 0 then
      local reply = {6, 0, 0}
      for j = 1, #uncovered do
        reply[#reply+1] = uncovered[j]
      end
      return reply
    end
  end
end

local hasHash = kind == 'hash'
local alreadyTerminal = false
if hasHash then
  alreadyTerminal = hashValues[ARGV[3]] ~= nil
end

local removed = 0
local trackReceipt = ARGV[7] == '1'
local hasReceipt = false
if hasHash then
  hasReceipt = hashValues[ARGV[6]] == '1'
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

if hasHash and retiredCount > 0 then
  local i = 1
  while i <= retiredCount do
    local chunk = {}
    local last = math.min(i + 199, retiredCount)
    for j = i, last do
      chunk[#chunk + 1] = retired[j]
      chunk[#chunk + 1] = '__generation:'..retired[j]
    end
    redis.call('HDEL', KEYS[1], unpack(chunk))
    i = last + 1
  end
end

return {0, removed, hasHash and 1 or 0}
