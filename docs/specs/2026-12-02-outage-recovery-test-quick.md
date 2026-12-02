# Outage recovery test — Quick

Jira: N/A
Date: 2026-12-02
Status: Quick
Tier: quick

## Problem

The retry unit tests use one event and a mock server. Nothing checks, at volume, that a server outage
followed by recovery loses no events and that `AddEvents` reports the outage to the caller. The
reliability test in `scalyr/opentelemetry-exporter-dataset` checks exactly this, with Docker and Python.

## Approach

One `long_running` test file in `pkg/client`, running the real client against an `httptest` server that
switches between 530 and success. It records the unique messages the server accepted.

## Acceptance Criteria

- When the server answers 530 for a while and then 200, and the caller re-sends every batch `AddEvents` rejects, the server shall have accepted each of the N events exactly once.
- While the server answers 530, `AddEvents` shall return an error for at least one batch.
- When the outage ends, `Shutdown` shall return nil and the statistics shall show 0 dropped and 0 broken buffers.
- If the server answers 530 for longer than `RetryMaxElapsedTime`, then `Shutdown` shall return an error, `Buffers.Dropped` shall be above 0 and the server shall have accepted 0 events.

## Tasks

- [ ] Task 1: Outage then recovery delivers everything — **Files**: pkg/client/outage_recovery_long_running_test.go — **Verify**: `go test -race -tags long_running -run TestOutage ./pkg/client`
- [ ] Task 2: Outage longer than the retry budget drops and reports — same file — same command

## Out of Scope

Production code, a real-collector end-to-end job, benchmark history.
