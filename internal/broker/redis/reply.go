package redis

import "strconv"

// ToInt64 coerces a value returned from a Lua EVAL reply (an int64 by default,
// but possibly a string or float depending on the go-redis decoder) to int64.
// It is defensive: a reply that cannot be represented yields 0, which callers
// treat as a script-protocol violation (caught by length/position checks)
// rather than a valid result.
func ToInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case uint64:
		return int64(n)
	case float64:
		return int64(n)
	case string:
		parsed, err := strconv.ParseInt(n, 10, 64)
		if err != nil {
			return 0
		}
		return parsed
	default:
		return 0
	}
}
