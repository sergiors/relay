const http = require("http");

let finished = false;

function finish(failure) {
  if (finished) {
    return;
  }
  finished = true;
  if (failure) {
    process.stderr.write("relay healthcheck: " + failure + "\n");
    process.exitCode = 1;
  } else {
    process.exitCode = 0;
  }
}

function parseHeaders(raw) {
  const entries = raw === undefined ? [] : JSON.parse(raw);
  if (!Array.isArray(entries)) {
    throw new Error("headers");
  }

  const headers = Object.create(null);
  for (const entry of entries) {
    if (
      !Array.isArray(entry) ||
      entry.length !== 2 ||
      typeof entry[0] !== "string" ||
      typeof entry[1] !== "string"
    ) {
      throw new Error("headers");
    }
    headers[entry[0]] = entry[1];
  }

  return headers;
}

function failureReason(err) {
  return err && err.code === "ECONNREFUSED"
    ? "connection refused"
    : "request failed";
}

let options;
try {
  const port = Number(process.argv[1]);
  const path = process.argv[2];
  const timeout = Number(process.argv[3]);
  if (
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65535 ||
    typeof path !== "string" ||
    !path.startsWith("/") ||
    !Number.isFinite(timeout) ||
    timeout <= 0
  ) {
    throw new Error("arguments");
  }
  const headers = parseHeaders(process.argv[4]);
  options = { host: "127.0.0.1", port, path, timeout, headers, agent: false };
} catch {
  finish("invalid probe arguments");
}

if (options) {
  let req;
  try {
    req = http.get(options, (res) => {
      const status = res.statusCode;
      let ended = false;
      res.on("end", () => {
        ended = true;
        if (status >= 200 && status < 400) {
          finish(null);
        } else {
          finish("unhealthy status " + status);
        }
      });
      res.on("aborted", () => {
        finish("request failed");
        req.destroy();
      });
      res.on("error", () => {
        finish("request failed");
        req.destroy();
      });
      res.on("close", () => {
        if (!ended) {
          finish("request failed");
          req.destroy();
        }
      });
      res.resume();
    });
  } catch {
    finish("request failed");
  }

  if (req) {
    req.on("timeout", () => {
      finish("request timed out");
      req.destroy();
    });

    req.on("error", (err) => {
      finish(failureReason(err));
      req.destroy();
    });
  }
}
