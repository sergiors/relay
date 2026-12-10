package runtime

import (
	"crypto/sha256"
	"encoding/hex"
)

// cacheNamespace derives the app-scoped BuildKit cache namespace. It is a stable
// hash of the app name, so an app's caches survive every source, manifest, and
// image revision while a different app never shares them. The hash also keeps
// the raw app name out of Dockerfile cache ids.
func cacheNamespace(appName string) string {
	sum := sha256.Sum256([]byte(appName))
	return hex.EncodeToString(sum[:])[:16]
}
