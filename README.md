# bunny-db-probe

A small HTTP service that measures request latency from where it runs (meant
for a bunny.net Magic Container) to a Bunny Database, and to a file cached on
Bunny's CDN as a control. It was written to show an intermittent ~40 ms delay
on warm requests from Magic Containers to Bunny Database.

Each run tries every combination of:

| Field | Values | Default |
|---|---|---|
| `targets` | `db-query`: `POST /v3/pipeline` running `SELECT 1` (answered 200)<br>`db-not-found`: `POST` to a path the database does not have (answered 404 by the database server, nothing runs)<br>`cdn-static`: `GET` of `CONTROL_URL`, a file cached on the CDN (no database) | all three (`cdn-static` only if `CONTROL_URL` is set) |
| `protocols` | `http1.1`, `http2`, `http3` | `["http1.1"]` |
| `tcp_nodelay` | `true`, `false`: TCP_NODELAY on the probe's socket (not used by `http3`) | `[true]` |
| `pauses_ms` | pause between two requests on the same connection, 0-5000 | `[0]` |
| `requests` | requests per combination, 2-200; the first one opens the connection | `20` |

Every combination gets its own client and connection, and runs one request at
a time. A combination stops after 3 failed requests in a row. Only one run
happens at a time; a second one gets `409`.

## Run it

Environment:

| Variable | |
|---|---|
| `DATABASE_URL` | `libsql://...` or `https://...` |
| `DATABASE_AUTH_TOKEN` | the database token |
| `PROBE_TOKEN` | bearer token callers of `/run` must send |
| `CONTROL_URL` | optional: a URL of a file cached on Bunny's CDN |
| `PROBE_MAX_SECONDS` | optional: longest run accepted, estimated before it starts (default 50) |
| `PORT` | optional, default 8080 |

```sh
docker build --build-arg PROBE_COMMIT=$(git rev-parse --short HEAD) -t bunny-db-probe .
docker run --env-file probe.env -p 8080:8080 bunny-db-probe

curl -X POST -H "Authorization: Bearer $PROBE_TOKEN" http://localhost:8080/run \
  -d '{"protocols":["http1.1","http2"],"tcp_nodelay":[true,false],"pauses_ms":[0,1000],"requests":20}'
```

An empty body runs the defaults. Unknown fields or values are refused with
`400`, and so is a run estimated to take longer than `PROBE_MAX_SECONDS`
(split it into several calls). Behind a Magic Containers endpoint, keep it
under 60 s: the CDN answers `504` to a request that takes longer, though the
run goes on and keeps the probe busy until it ends.

## What comes back

```jsonc
{
  "probe": { "version": "0.1.0", "commit": "abc1234", "hostname": "...",
             "egress": "colo=MAD loc=ES", "slow_threshold_ms": 30.0 },
  "started_at": "2026-12-19T10:29:46.657572Z",
  "finished_at": "...",
  "requests_per_combination": 20,
  "dns": { "db-query": { "lookup_ms": 1.2, "addresses": ["..."] }, ... },
  "combinations": [{
    "target": "db-query", "protocol": "http1.1", "tcp_nodelay": true, "pause_ms": 0,
    "stopped": null,
    "summary": {             // over the warm requests: all but the first
      "cold_ms": 102.1, "warm": 19, "errors": 0, "statuses": { "200": 20 },
      "min_ms": 2.1, "median_ms": 3.4, "p90_ms": 44.0, "max_ms": 53.2,
      "slow": 7,             // warm requests over slow_threshold_ms
      "connections_opened": 1
    },
    "requests": [{
      "i": 1, "started_at": "2026-12-19T10:29:46.865733Z",
      "headers_ms": 46.858,  // until the response headers
      "total_ms": 46.925,    // until the whole body
      "status": 200, "http_version": "HTTP/1.1", "new_connection": false,
      "remote_addr": "...:443", "server": "BunnyCDN-ES1-1446",
      "cdn_requestid": "1a0054309b27c41e43ebbcb4cb2e3765",
      "cdn_cache": null, "server_timing": "...", "error": null
    }, ...]
  }]
}
```

Timestamps are UTC with microseconds. `cdn_requestid` and `server` identify a
request in Bunny's logs. `egress` comes from one request to Cloudflare's
`/cdn-cgi/trace`, to show where the container's traffic leaves from.

The database URL and tokens are never put in a response or a log.

## HTTP/3

`http3` is built with reqwest's experimental HTTP/3 support (the
`reqwest_unstable` flag in `.cargo/config.toml`). It works against servers
that speak HTTP/3 (tested with cloudflare-quic.com and google.com). On
2026-12-19 Bunny's edges did not answer QUIC and sent no `alt-svc` header, so
`http3` against Bunny reports `operation timed out`.

## Licence

MIT
