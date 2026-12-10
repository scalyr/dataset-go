# Dummy Server

A fake DataSet `addEvents` API, for load tests. It is the Go port of
[`dummy-server`](https://github.com/scalyr/opentelemetry-exporter-dataset/tree/main/dummy-server)
and uses the same handler (`internal/dummyserver`) as the library's benchmarks.

```bash
go run .                                    # 127.0.0.1:8000, answers every request with success
go run . --addr :8000                       # listen on all interfaces (/params has no authentication)
go run . --status 429 --retry-after 30s     # answers with an error
go run . --decode=false                     # only drains bodies, for the highest throughput
```

| Endpoint | |
| --- | --- |
| `POST /addEvents`, `POST /api/addEvents` | The fake API. Answers `{"status":"success","bytesCharged":N}`. With `--decode` (the default) it answers 400 when the body is not valid JSON, or not valid gzip when sent with `Content-Encoding: gzip`, and 413 when it decodes to more than 64 MiB. With `--decode=false` it accepts any body. |
| `GET /stats` | Counters: `requests`, `failures`, `events`, `bytesCompressed`, `bytesRaw`. `events` and `bytesRaw` are counted only with `--decode`, and only for accepted requests (an HTTP status up to 201 and a body status not starting with `error`), so a request the client retries is counted once. `failures` counts rejected bodies and the error answers asked for with `--status`, `http_code` or an `api_status` starting with `error` (the client retries `error/server*` and drops `error/client*`; any other status counts as accepted, as the client treats it). |
| `GET /params?http_code=&api_status=&api_message=&delay_ms=&retry_after_s=&decode=` | Changes the answer at runtime, for example to simulate an outage: `curl 'localhost:8000/params?http_code=530'`. `http_code` is 0 or 100..999 (0..201 answer 200), `delay_ms` at most one hour, `retry_after_s` at most one day. Answers the old and new settings, where `delay` and `retryAfter` are in nanoseconds. |

Unlike the Python version it does not accept the Scalyr agent's deflate payloads,
and its counters are not split by User-Agent.
