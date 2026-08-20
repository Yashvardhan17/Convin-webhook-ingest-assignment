# Solution

## What was broken

Webhook ingestion used a check-then-insert sequence. Two concurrent deliveries
with the same `event_id` could both pass the check, insert an event, and increase
the account totals. The event insert, call update, and statistics update were
also separate operations, so a failure in the middle could leave partial data
that a retry would apply again.

I added a unique constraint on `events.event_id` and created
`Store.ProcessEvent`, which performs all three changes in one Postgres
transaction. `INSERT ... ON CONFLICT DO NOTHING RETURNING 1` decides atomically
whether the event is new. Only a new event updates the call, durable totals, and
in-memory cache; duplicates return success without being counted again.

The statistics cache wrote to a Go map without a write lock, so concurrent
webhooks could lose updates or crash the service. I added the missing mutex lock.
The cache also started empty after a deployment, so `Store.AllAccountStats`,
`Cache.Restore`, and `Service.RestoreStats` now rebuild it from Postgres during
startup.

Recording work inherited the HTTP request context, which is cancelled after the
response is returned. Its errors were also discarded. Recording tasks now use a
service-owned context, log failures with event and call IDs, and are tracked by
`Service.Shutdown` so graceful deployment waits for accepted work to finish.

## Deduplication choice

I chose Postgres instead of Redis because the event, call, and account totals
already live in Postgres and must change together. A unique constraint remains
correct across concurrent requests, multiple service instances, restarts, and
crashes. Redis `SET NX` could detect a duplicate, but a failure between updating
Redis and Postgres could make the two systems disagree. One Postgres transaction
is smaller and easier to reason about.

## Handling 10,000 webhooks per second

I would keep the Postgres event ID as the idempotency boundary, but make the HTTP
path append-only: validate the event, store it with a durable outbox job, and
return quickly. A pool of workers would process jobs with bounded concurrency,
retries, backoff, and a dead-letter queue. I would batch statistics updates to
avoid hot account rows, partition large event tables by time, tune the connection
pool using load tests, apply backpressure, and monitor queue delay, duplicate
rate, failures, and end-to-end latency. Durable jobs would also protect recording
work from sudden process crashes, which the current graceful-shutdown solution
cannot handle.

## AI usage

I used AI to help inspect unfamiliar code, form debugging hypotheses, review
tests, and improve this write-up. I verified the suggestions against the code
and kept only changes I could test and explain.
