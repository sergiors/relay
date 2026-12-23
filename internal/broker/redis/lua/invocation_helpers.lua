
local function lt_uint(a, b)
  -- Both a, b are canonical non-negative decimal strings (no leading zeros):
  -- fewer digits => smaller; equal length => lexicographic compare. A
  -- non-canonical deadline is rejected by parse_active below, so this stays
  -- exact.
  if #a ~= #b then return #a < #b end
  return a < b
end

local function is_canonical_generation(value)
  -- Deployment generations are canonical non-negative decimal strings: "0"
  -- identifies standalone state, positive values identify a deployment.
  return type(value) == 'string' and
    (value == '0' or string.match(value, '^[1-9]%d*$') ~= nil)
end

local function parse_active(v, prefix)
  -- "prefix:<deadline_ms>:<attempt>:<token>" -> deadline, attempt, token.
  -- The deadline must be canonical ([1-9]%d*): Unix-ms is always positive with
  -- no leading zeros, so a leading-zero value is corrupt and is treated as
  -- eligible rather than compared inexactly.
  local rest = string.match(v, '^'..prefix..':(.*)$')
  if not rest then return nil end
  local dl, a, tok = string.match(rest, '^([1-9]%d*):([1-9]%d*):([0-9a-f]+)$')
  if not dl then return nil end
  return dl, a, tok
end

local function parse_exhausted(v)
  -- "exhausted:<attempt>:<token>" -> attempt, token.
  local body = string.match(v, '^exhausted:(.*)$')
  if not body then return nil end
  local a, tok = string.match(body, '^([1-9]%d*):([0-9a-f]+)$')
  if not a then return nil end
  return a, tok
end

local function parse_active_marker(v)
  -- Either active marker variant ("running" or "next_attempt_at").
  local dl, a, tok = parse_active(v, 'running')
  if not dl then dl, a, tok = parse_active(v, 'next_attempt_at') end
  return dl, a, tok
end
