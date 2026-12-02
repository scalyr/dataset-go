# Dummy Server

A fake DataSet `addEvents` API, for load tests. It is the Go port of
[`dummy-server`](https://github.com/scalyr/opentelemetry-exporter-dataset/tree/main/dummy-server)
and uses the same handler (`internal/dummyserver`) as the library's benchmarks.

```bash
go run . --addr :8000                       # answers every request with success
go run . --status 429 --retry-after 30s     # answers with an error
go run . --decode=false                     # only drains bodies, for the highest throughput
```

| Endpoint | |
| --- | --- |
| `POST /addEvents`, `POST /api/addEvents` | The fake API. Answers `{"status":"success","bytesCharged":N}`, or 400 for a body that is not gzip/JSON. |
| `GET /stats` | Counters: `requests`, `failures`, `events`, `bytesCompressed`, `bytesRaw`. |
| `GET /params?http_code=&api_status=&api_message=&delay_ms=&retry_after_s=&decode=` | Changes the answer at runtime, for example to simulate an outage: `curl 'localhost:8000/params?http_code=530'`. Answers the old and new settings. |

Unlike the Python version it does not accept the Scalyr agent's deflate payloads,
and its counters are not split by User-Agent.
