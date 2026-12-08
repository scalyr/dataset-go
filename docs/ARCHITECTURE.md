# Architecture

This library is under development, and it's primarily designed to fulfil needs of the
open telemetry exporter and therefore some functionality that would be useful in other
scenarios is not implemented.

## Idea

Design is heavily influenced by peculiarities of the upstream and downstream systems
about which I know very little.

### Downstream

The downstream system is DataSet REST API and its API call [addEvents](https://app.scalyr.com/help/api#addEvents).
It has the following properties:

* `D1` - DataSet does not support parallel requesting per session. Only one request for each session could be made at one time
* `D2` - when a new DataSet version is deployed, there could be a short window of unavailability of a particular queue server when it's being restarted in a rolling manner. During the restart / unavailability, sessions which are mapped to a particular queue server may be temporary unavailable and those requests need to be retried. Per queue server unavailability should not last more than a couple of minutes (in real life it's < 120 seconds)
* `D3` - maximum payload size for the API is 6MB before compression
* `D4` - the API accepts at most 50K sessions per five minutes per account ([addEvents](https://app.scalyr.com/help/api#addEvents))

### Upstream

The upstream system is [open telemetry collector](https://opentelemetry.io/docs/collector/),
where the datasetexporter is one of many exporters that could be used
(on the right side of the image). It has the following properties:

* `U1` - incoming data (logs, traces & metrics) are passed (collector/exporter contract) in batches
* `U2` - each batch could be either accepted or rejected, if it's accepted it cannot be returned, if it's rejected, it may be retried
  * `U2.1` - collector has data persistence (file system) feature in case exporter rejects batch, in order to be able to resend batch later
* `U3` - collector/exporter API function for accepting batches can be called in parallel (with different batches)

### Consequences

As a consequence of the upstream and downstream system following has to happen (codes
between brackets points to the previous points):

* `C1` - incoming batch of EventsBundles has to be divided into multiple sessions, in order to increase throughput (`D1`)
* `C2` - data from multiple input batches should be combined while sending to DataSet, in order to achieve maximum throughput (use maximal batch size) (`D1`, `U1`)
  * `C2.1` - user has to be able to define the grouping mechanism via specifying fields in config.
    * If more fields are specified, keys are constructed using all of them and events distributed to session with more granularity.
* `C3` - input and output (DataSet events) has to be decoupled (`D1`, `C1`, `C2`)
* `C4` - if the downstream returns error, exporter cannot return data that has already accepted, exporter has to handle retries by itself (`U2`, `U3`)
* `C5` - if the downstream returns error, exporter can rely on exporter retry mechanism (`U2.1`) and reject further incoming batches

## Implementation

* `I1` - to decouple upstream from downstream we use pub/sub pattern (`C3`)
* `I2` - there are two levels of pub/sub patterns, in order to optimize DataSet ingestion efficiency (via grouping events based on keys)
  * `I2.1` - publisher 1 - each event from incoming batch is published into EventBundlePerKeyTopic (`I1`, `C2`) using key
    * keys are constructed based on values of user defined fields (`C2.1`). This results into grouping events to sessions based on defined fields.
    * the fields are moved from the event into the session info, and a session is sent with the session info of its first event. So two events with different values of the fields must never share a key: the key is the md5 of the values in `GroupBy` order, each with its type and length in front, and a missing field differs from an empty one (`extractKeyAndUpdateInfo`)
    * the session info is sent with every request of the session and is not trimmed with the events. A session info larger than `buffer.MaxSessionInfoSize` (half of `D3`) is replaced with a trimmed copy when the session's first buffer is created (again when a purged session is reopened), and counted (`SessionInfoTrimmed`). Values of the same length are trimmed in key order, so the same session info is always trimmed the same way. The key is built from the full values, so values that differ only after the cut still get separate sessions
  * `I2.2` - subscriber 1 / publisher 2 - each session batcher reads individual EventBundles from its own (based on key) EventBundlePerKeyTopic and combines them into batches, batches are published into the corresponding BufferPerSessionTopic (`C2`). Note key defines session (client.id + key)
  * `I2.3` - publisher 2 - output batch is published even if it's not full once it is `MaxLifetime` old. The age is measured from the first event of the batch, so a session whose events come more often than `MaxLifetime` still sends a batch every `MaxLifetime`, not only when it is full. An empty batch is never sent
  * `I2.4` - subscriber 2 - each session sender reads individual Buffers (batched events) from the BufferPerSessionTopic and sends them into DataSet API server (`D1`)
    * buffers of different sessions are sent in parallel, at most `MaxParallelOutgoing` (default 4; each request in flight holds a payload of up to `D3` and its gzip output) at a time, each on its own goroutine (`mainLoop`). A buffer is taken from the topic only when a slot is free, so with `MaxParallelOutgoing` 1 the buffers are sent one after the other
    * a session has at most one buffer in flight (`D1`). Its next full buffer waits until the previous one has been sent or dropped, and so does the session, which takes no events meanwhile. A buffer whose `MaxLifetime` passes while the previous one is in flight is not published, but keeps filling until a later tick or until it is full. The one-at-a-time rule is kept per session key (`sendGate`), not per session goroutine: a purged session can still have a buffer in flight, or send one it drained during the purge, after its goroutine has returned, and a session reopened for the same key waits for that buffer before it sends
* `I3` - each session has its own go routine (`I2.1`)
* `I4` - each session has with it associated several entries in support data structures, it's not associated with any network connection
* `I5` - the number of open sessions is capped (`MaxSessions`, default 50K, `D4`). The senders choose the values of the grouping fields (`C2.1`), and each session costs a goroutine and a buffer (`I3`, `I4`). Events that would open a session above the cap are dropped and counted (`EventsDropped`). Existing sessions are not affected, but while the cap is reached, events for new values are dropped too, until idle sessions are purged (`PurgeOlderThan`)

```mermaid
graph TB
subgraph "DataSet API servers"
    DataSetApi["/api/addEvents REST endpoint"]
end
subgraph Collector[OpenTelemetry collector]
  collector[Processing data]
  collector --"consume traces"--> convTraces[Converts OTel structure into events]
  collector --"consume logs"--> convLogs[Converts OTel structure into events]

  subgraph DataSetExporter
    EventsBatchDecomposer[EventsBatchDecomposer<br/>- constructs key based on group_by config<br/>- publishes events into EventBundlePerKeyTopic using key]
    convLogs --DataSetClient.AddEvents--> EventsBatchDecomposer --propagates errors so that new data are rejected--> convLogs
    convTraces --DataSetClient.AddEvents--> EventsBatchDecomposer --propagates errors so that new data are rejected--> convTraces

    subgraph "DataSet Go - Library"
      PubSubEvents>EventBundlePerKeyTopic Pub/Sub]
      SessionBatcher[SessionBatcher<br/>- consumes eventBundles<br/>- maps and store them in buffers in memory<br/>]
      PubSubBuffers>BufferPerSessionTopic Pub/Sub]
      SessionSender[SessionSender<br/>- consumes buffers<br/>- calls DataSet API<br/>- retries in case of error]
      BufferSweeper[BufferSweeper<br/>- publishes old buffers]

      EventsBatchDecomposer --> PubSubEvents
      PubSubEvents --"DataSetClient.ListenAndSendBundlesForKey"--> SessionBatcher
      SessionBatcher --"publish full batch"--> PubSubBuffers
      SessionBatcher --> BufferSweeper
      BufferSweeper --"publish incomplete batch on timeout"--> PubSubBuffers
      PubSubBuffers --"DataSetClient.SendAddEventsBuffer"--> SessionSender
      SessionSender --"propagates errors"--> EventsBatchDecomposer
      SessionSender -."HTTP POST addEvents".-> DataSetApi
    end
  end
end
```

### Error Propagation

Error state is shared among all sessions. It works in the following way:

* the API call failed when it returned an error, a status that is not 200, or a 200 whose body has an `error...` status. An `error/server/...` status in a 200 (busy, backoff) is retried and starts the error mode as a 5xx does (`LastHttpStatus` is `HttpErrorServerStatusInBody`, 602); any other error status in a 200 is a problem with the request, so the buffer is dropped without a retry, as for a 400
* when error is returned from the API call then:
  * system enters error mode
  * internal retry mechanism is triggered
* when the system is in error mode, then:
  * new incoming batches are rejected so that external retry mechanism is triggered
  * internal retry are still happening
  * a `Retry-After` the server sends to one session holds for all of them: buffers not sent yet wait for it, and so does a sender that is already retrying, if it is later than its own backoff. Without `Retry-After`, each sender in flight (`I2.4`) backs off on its own
* error state recovery:
  * some of the internal retries succeeds, see (`KI1`)
  * NOT YET IMPLEMENTED: system recovers from error state after predefined (refer to config) timeout - https://sentinelone.atlassian.net/browse/DSET-4080

### Internal Batching

This section describes how internal batching works for data belonging to the single session:

* structure that is used for internal batching is call `Buffer`
* `Buffer` has maximum allowed size (`D3`)
* events are added into the `Buffer` until it's full (`I2.2`)
* if the buffer is not full and `max_lifetime` has passed since its first event then it's published as well (`I2.3`), unless the previous buffer of the session is still in flight (`I2.4`)
* if the event is larger than remaining space in current `Buffer`, then the current `Buffer` is published and event is added into the new `Buffer`
* if the event is larger than the maximum allowed size, then attribute values are trimmed - from the longest to the shortest

### Known issues

* `KI1` - Possible memory issues on error state recovery race condition
  * exporter implements rejection mechanism (`C5`) to prevent memory issues
  * exporter may face race condition on lastHttpStatus in following situation
    * Incoming batch events are distributed into SessionA and SessionB
    * SessionA request to DataSet fails -> exporter enter an error mode by setting lastHttpStatus. This prevents accepting further incoming batches.
    * No matter of current lastHttpStatus SessionB sends batch to DataSet and fails as well. Buffers of different sessions are sent in parallel (`I2.4`), so this is the common case during an outage.
    * Later on SessionA retries sending previously failed batch and succeeds and sets lastHttpStatus. This enables accepting further incoming batches no matter of SessionB retries.
    * Collector can pass events (handled by SessionB) which are stored in memory until SessionB retry succeeds. This may result into memory issues.
