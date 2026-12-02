# Logs Generator

Writes deterministic synthetic logs to stdout, for load tests. It is the Go
port of
[`logs-generator`](https://github.com/scalyr/opentelemetry-exporter-dataset/tree/main/logs-generator)
and uses the same generator (`internal/eventgen`) as the library's benchmarks.

```bash
go run . --lines 200000 --line-length-mu 150 --line-length-sigma 20 --seed 42 > logs.txt
go run . --format json --lines 1000 --attrs 8 --attr-len 100 --keys 10 > bundles.jsonl
go run . --help
```

The flags `--lines`, `--line-length-mu`, `--line-length-sigma` and `--seed` match
the Python version, and `text` output keeps its `<length> <message>` line format.
The difference is the message: it is made of words rather than one repeated
letter, so it compresses like real logs. The same flags always give the same output.

`--format json` writes one `add_events.EventBundle` per line. Only in that
format, `--attrs` and `--attr-len` add attributes, and `--keys N` adds a `key`
attribute with `N` distinct values, for `group_by: [key]`. The text format
ignores these three flags.
