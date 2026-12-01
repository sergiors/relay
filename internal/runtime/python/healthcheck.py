import json
import math
import sys
from http.client import HTTPConnection


def fail(reason):
    sys.stderr.write("relay healthcheck: " + reason + "\n")
    sys.exit(1)


def parse_headers(raw):
    if raw is None:
        return {}
    entries = json.loads(raw)
    if not isinstance(entries, list):
        raise ValueError("headers")
    headers = {}
    for entry in entries:
        if (
            not isinstance(entry, list)
            or len(entry) != 2
            or not isinstance(entry[0], str)
            or not isinstance(entry[1], str)
        ):
            raise ValueError("headers")
        headers[entry[0]] = entry[1]
    return headers


def main():
    try:
        port = int(sys.argv[1])
        path = sys.argv[2]
        timeout = float(sys.argv[3])
        headers = parse_headers(sys.argv[4] if len(sys.argv) > 4 else None)
        if (
            not 1 <= port <= 65535
            or not path.startswith("/")
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError("arguments")
    except Exception:
        fail("invalid probe arguments")

    conn = None
    try:
        conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
        conn.request("GET", path, headers=headers)
        response = conn.getresponse()
        status = response.status
        while response.read(64 * 1024):
            pass
        if response.length:
            raise RuntimeError("incomplete response body")
    except TimeoutError:
        fail("request timed out")
    except ConnectionRefusedError:
        fail("connection refused")
    except Exception:
        fail("request failed")
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    if not 200 <= status < 400:
        fail("unhealthy status %d" % status)
    sys.exit(0)


main()
