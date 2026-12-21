
# use_cached_archive DIGEST MEMBER reuses only a cache entry whose digest
# still verifies. Sources are inspected in plan order before any network
# access, so the primary wins when multiple caches are valid and a verified
# fallback remains usable while the primary is unavailable.
use_cached_archive() {
  digest=$1
  member=$2
  cached=$artifact_cache/$digest.tar.gz
  if [ ! -f "$cached" ]; then
    return 0
  fi
  if ! echo "$digest  $cached" | sha256sum -c - >/dev/null 2>&1; then
    rm -f "$cached"
    return 0
  fi
  if [ -f "$artifact_archive" ]; then
    return 0
  fi
  cp "$cached" "$artifact_archive"
  artifact_sha256=$digest
  artifact_member=$member
}

# try_download_archive URL DIGEST MEMBER makes three bounded attempts
# against one source. A checksum mismatch is fatal at once; a failed download
# only advances the retry loop and then the caller's next source.
try_download_archive() {
  url=$1
  digest=$2
  member=$3
  cached=$artifact_cache/$digest.tar.gz
  temp=$artifact_cache/.$digest.download
  if [ -f "$artifact_archive" ]; then
    return 0
  fi
  attempt=1
  while [ "$attempt" -le 3 ]; do
    rm -f "$temp"
    if busybox timeout -k 2 25 busybox wget -T 20 -O "$temp" "$url"; then
      if ! echo "$digest  $temp" | sha256sum -c -; then
        rm -f "$temp" "$cached" "$artifact_archive" "$artifact_unpack"
        echo 'artifact SHA-256 mismatch' >&2
        exit 1
      fi
      mv "$temp" "$cached"
      cp "$cached" "$artifact_archive"
      artifact_sha256=$digest
      artifact_member=$member
      return 0
    fi
    rm -f "$temp"
    if [ "$attempt" -lt 3 ]; then
      sleep "$attempt"
    fi
    attempt=$((attempt + 1))
  done
  return 0
}

# require_archive MESSAGE fails closed unless a verified archive was selected
# from the cache or downloaded from one of the sources.
require_archive() {
  if [ ! -f "$artifact_archive" ]; then
    echo "$1" >&2
    exit 1
  fi
}
