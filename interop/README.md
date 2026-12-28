# Cross-language interoperability

A protocol is what makes a Kotlin service and a Rust service interchangeable. The conformance runner
proves each library alone against the protocol; this harness proves the libraries **against each other**:
one conformance service per official library (Kotlin, Rust, Go, Python), all registered on one real Snodra
Server as the service `conformance-interop` (instance id = the language), and a driver that makes every
service send to every other through the hub.

```sh
interop/run.sh                                  # LANGUAGES=go,rust,kotlin,python
SNODRA_HUB_PORT=17000 interop/run.sh            # macOS: the AirPlay Receiver holds port 7000
interop/run.sh --profile stores                 # the brokers and stores, Go, Python and TypeScript
```

It needs Docker with compose (it builds four images and starts the hub image
`snodra/snodra-server:${SNODRA_SERVER_VERSION:-0.8.0}`) and a Rust toolchain for the driver. It prints one
line per exchange and stops everything it started.

Every exchange runs through the hub and must pass. With the four official services the last line reads:

```text
interop: 4 languages, 36 exchanges passed through the hub, trace <id>
```

**Read the summary line, not only the exit code**, when a service answers its own types in-process (see "Sends
to the sender's own types"): its required exchanges are then **not exercised**, the line names them, and the
exit code is still 0. `INTEROP_STRICT=1 interop/run.sh` (the driver's `--strict`) turns any not-exercised
exchange into a failure with a non-zero exit. Two runs on one host need different
`SNODRA_HUB_PORT` values (the compose project name is unique per run, `INTEROP_PROJECT` overrides it).

## What runs

| Image | Built from |
|---|---|
| `images/rust` | `reference-service` of this repository, on the `snodra-messaging` release pinned in `Cargo.lock` |
| `images/kotlin` | `examples/conformance-service` of [snodra-messaging](https://github.com/snodra/snodra-messaging) at the ref `KOTLIN_REF` (default `main`) |
| `images/go` | `examples/conformance-service` of [snodra-messaging-go](https://github.com/snodra/snodra-messaging-go) at the ref `GO_REF` (default `main`) |
| `images/python` | `examples/conformance-service` of [snodra-messaging-python](https://github.com/snodra/snodra-messaging-python) at the ref `PYTHON_REF` (default `main`) |

The hub runs with its schema catalogue on, so every service declares the shared schemas of
[`contract/overrides/`](../contract/overrides/) (see [the conformance contract](../docs/contract.md#shared-schemas)): that is
what lets four languages serve one type under one service name. The Go, Kotlin and Python images build `main` of their
library until the next release of each (the examples that declare the shared schemas are on `main` and no release carries
them yet); `GO_REF`, `KOTLIN_REF` and `PYTHON_REF` pin a tag or a
commit (a full SHA: a git build context takes no short one). The stores profile builds `main` of Go, Python and TypeScript too, for the same reason: the three probes declare the shared schemas of
[`stores/schemas/`](stores/schemas/README.md). The Rust reference service builds on the `snodra-messaging`
release this repository pins.

`GO_SRC`, `KOTLIN_SRC` and `PYTHON_SRC` name a local checkout instead of a ref
(`GO_SRC=~/src/snodra-messaging-go interop/run.sh`).

## What is asserted

1. The hub's topology shows one instance of `conformance-interop` per language.
2. For each instance, a routing key whose keyed `conformance.Echo` answers that instance
   (`key-0` .. `key-499`). The protocol promises that the same key for the same type reaches the same
   instance while membership is stable; the driver also relies on that key reaching the same instance for
   the other command types (`Send`, `Emit`, `Relay`), which holds on the pinned hub but is not asserted.
3. Every ordered pair (X, Y), X != Y: X, reached by its key, sends a keyed `conformance.Echo` to Y through
   its library (`conformance.Send`). The payload round-trips unchanged and the answer names Y, carries the
   correlation id, the JWT-shaped `authorization` and a `traceparent` of the run's trace that the driver set
   on the `Send` (one trace id for the whole run, a fresh parent id per call): identity and trace cross from
   one language to another.
4. From every X: a scatter-gather on `conformance.EchoQuery` answers a part from every language, each in the run's
   trace; a unary `conformance.EchoQuery` round-trips its payload in the run's trace (the hub picks the serving
   instance; not exercised for a sender that answers it in-process).
5. From every X: a streaming `conformance.Stream` of 5 items arrives complete and in order. The hub picks the
   serving instance and it is not observable, so which language served is not asserted.
6. From every X: a `conformance.Watch` subscription (initial result plus one update per language). The hub
   subscribes **every** instance, so a keyed `conformance.Emit` on each language reaches it: the initial result
   names one instance, and the updates are exactly one from each language. The emitting language of an
   update is inferred from the routing (each emit is keyed to that language's instance and carries its
   name), not proven in the update itself: the update payload has no instance field. The driver emits only
   once every instance reports serving the subscription (`conformance.View`).
7. From every X: `conformance.Relay` (keyed to X) sends to the driver's own `conformance.runner.Probe` from
   inside the handler; the probe saw the same payload, correlation id, `authorization` and a `traceparent`
   of the run's trace. The token is a signed compact JWT that no service can verify: without a JWKS a
   service only carries it on, and every library answers `UNAUTHENTICATED` for a `Bearer` value that is
   not one, even for a handler that needs no caller.
8. The hub's schema catalogue (`Catalog.List`, on by default in the hub image; the driver fails when it is off). Every
   language declares the shared schemas of [`contract/overrides/`](../contract/overrides/), so each of the ten types
   all four serve (`Echo`, `EchoQuery`, `Emit`, `Outcome`, `Relay`, `Send`, `SharedQuery`, `Stream`, `View`, `Watch`) is
   **one live contract** at version 1, served by `conformance-interop` and by the four instances; `conformance.Versioned` is
   one contract at (payload 2, response 3) served by all four. Then the driver, as a raw peer of another service
   (`conformance-interop-raw`), declares `conformance.SharedQuery` with the live schema: it is accepted and the contract
   shows two services and five instances. A third raw peer declares the same type and version with a different schema:
   the hub refuses it with `FAILED_PRECONDITION` ("already has a live definition with a different schema"). The
   cross-language case needs no example type in the libraries: the second service is the driver's raw hub client.

## The stores profile

`interop/run.sh --profile stores` proves the shared **brokers and stores** instead of the hub's routing.
It has three levels:

- **Level 4 (the default)** runs every scenario over Go, Python and TypeScript
  (`LANGUAGES=go,python,typescript`), and then drives the hub's **processor control plane** and the
  cross-language **sagas** against the three services. Every Go/Python pairing of the control and
  saga scenarios is kept, and TypeScript is added to each role (see "TypeScript at level 4" below).
  TypeScript claims level 4 as of 0.4.0, and this level-4 run is part of the evidence for that
  claim.
- **Level 3 (`--stores-level 3`)** runs scenarios 1 to 4 and then the thirteen control scenarios
  (5 to 16 below) over Go, Python and TypeScript (`LANGUAGES=go,python,typescript`), with TypeScript
  in the cross-language pairs. A level-3 library has processor status, the control plane and dead
  letters but no sagas, so only the five saga scenarios are skipped.
- **Level 2 (`--stores-level 2`)** runs the profile's eight level-2 scenarios over Go, Python and
  TypeScript (`LANGUAGES=go,python,typescript`). A level-2 library has no processor status, no
  control plane, no dead letters and no sagas, so scenarios 5 to 21 below are skipped; the TypeScript
  probe joins the shared brokers and stores, and its `State` reply reports the level-3 fields as zero.

The Kotlin and Rust store-interop services do not exist yet (see "Known limits"). The hub runs with
its schema catalogue on, so every probe declares the shared schemas of
[`stores/schemas/`](stores/schemas/README.md) (see there for why). The Go and Python probes build
`main` of each library until the next release of each, which carries the level-4 probe with its saga
commands and those schemas; the TypeScript probe builds `main` of `snodra-messaging-ts`, which carries
the same level-3 commands and the level-4 saga commands.

```sh
unset DOCKER_HOST                          # Docker Desktop; on Rancher Desktop set unix://$HOME/.rd/docker.sock
SNODRA_HUB_PORT=17000 INTEROP_STRICT=1 LANGUAGES=go,python,typescript \
  interop/run.sh --profile stores
SNODRA_HUB_PORT=17000 INTEROP_STRICT=1 LANGUAGES=go,python,typescript \
  interop/run.sh --profile stores --stores-level 3
SNODRA_HUB_PORT=17000 INTEROP_STRICT=1 LANGUAGES=go,python,typescript \
  interop/run.sh --profile stores --stores-level 2
```

`GO_SRC`, `PYTHON_SRC` and `TS_SRC` run a local checkout instead of `main`, for example
`GO_SRC=~/src/snodra-messaging-go PYTHON_SRC=~/src/snodra-messaging-python TS_SRC=~/src/snodra-messaging-ts
interop/run.sh --profile stores --stores-level 3`.

The profile starts one Kafka KRaft broker, RabbitMQ with the stream plugin, PostgreSQL, MySQL and a
single-node MongoDB replica set. The broker and database images are pinned by digest, and the probe
images pin their base images by multi-architecture index digest. Kafka's pin is the one exception:
`apache/kafka@sha256:76af3d01…` is a `linux/amd64` image manifest, not an index (the same pin the
add-ons' own tests use), so the stores profile needs an amd64 Docker engine or emulation on an arm64
host. RabbitMQ, PostgreSQL, MySQL and MongoDB are multi-architecture index digests.
`SNODRA_KAFKA_TEST_FLAVOUR=redpanda` runs Redpanda (`redpandadata/redpanda:v26.3.2@sha256:ba4172f2…`, one node,
no topic auto-creation, no initial rebalance delay; `compose.redpanda.yaml`) as the broker instead (default `apache`),
and `SNODRA_KAFKA_TEST_IMAGE` overrides the flavour's image. Before the driver, `stores/kafka-check.sh` proves on
either broker that a record round-trips through a consumer group and that an offset commit from outside the group is
refused while it has a member (`UNKNOWN_MEMBER_ID`); it runs `rpk` from the pinned Redpanda image on either flavour, so
an Apache run pulls that image too, and a failed check stops the run before the driver. The images are named once,
in `scripts/kafka-flavour.sh`, and `run.sh` passes them to compose. The `kafka-compat` workflow runs this profile on
both flavours on every push to `main` and weekly; the results:
<https://snodra.damoreira.com/docs/add-ons/kafka-compatible-brokers/>.
The profile creates one topic per Kafka family, one RabbitMQ super stream and its dead-letter super
stream, and runs one `store-interop` process per language, each with one instance per store family
(`<language>-<family>`, registered as the service `store-interop`). Every topic and super stream has one
partition per language (`INTEROP_PARTITIONS`, three at every level), so every language owns one and
consumes what the others publish. The TypeScript image's one-shot topology mode replaces the Python
init container at every level (`compose.level2.yaml`), because that init creates two partitions.

The hub's gRPC port is `SNODRA_HUB_PORT` (7000 by default) and its dashboard HTTP API is
`SNODRA_HUB_HTTP_PORT` (one above it by default), both published on `127.0.0.1`. The driver uses the
HTTP API for the control scenarios; `run.sh` sets `INTEROP_HUB_WRITE_TOKEN` for both the hub
(`SNODRA_SERVER_DASHBOARD_WRITE_TOKEN`) and the driver.

The driver asserts, and prints one `ok` line per scenario; every one is required. Scenarios 1 to 4
run at every level over every language of the run; 5 to 16 also run at level 3 (as a 21-scenario
run); 5 to 21 run at level 4, with the pairings below and the TypeScript ones of "TypeScript at
level 4" (a 39-scenario run):

1. **A shared Kafka consumer group.** The `kafka` family appends events to the outbox from every
   language; the group `store-interop.interop-kafka` delivers every event exactly once, each
   language handles events the others published, every partition is read, and the outbox drains.
2. **A shared RabbitMQ Streams consumer name.** The same over the super stream: every language joins
   `store-interop.interop-rabbitmq` with `single-active-consumer`, one instance active per partition,
   and every event is delivered once.
3. **The outbox across languages on PostgreSQL, MySQL and MongoDB.** For each shared store, every
   language appends events to the one outbox; the relays publish them; each language consumes events
   the others appended; the marker of every event is visible in the shared store to every language;
   the outbox drains.
4. **A processed marker skips the duplicate in the other language.** One event id is published on
   partition 0 (handled by the language that owns it) and again on partition 1: the other language's
   consumer finds the marker and records a duplicate delivery, one handled delivery in all.
5. **The status view.** `GET /api/v1/processors` reports every family's processor with one instance per language,
   its subscription and source, its event store (`kafka` or `rabbitmq-streams`), its capabilities and
   its dead-letter mode (`collection`, or `event-store` on RabbitMQ).
6. **Pause and resume through the hub.** `POST …/pause` acknowledges both instances; the status turns
   `PAUSED`; events published while paused are not handled; `POST …/resume` acknowledges both and the
   paused events are delivered. The hub's report, not a probe's guess, is asserted.
7. **A pause Go persists, obeyed by Python.** Go writes `paused = true` (by `go`) into MySQL's shared
   control store; Python's state reads `pausedBy: go` on its own poll, its status becomes `PAUSED`,
   and an event published meanwhile is not handled. The hub's resume releases both.
8. **A pause Python persists, obeyed by Go.** The reverse on MongoDB: Python writes `paused = true`
   (by `python`), Go's state reads `pausedBy: python`, its status becomes `PAUSED` and it handles
   nothing until the hub's resume.
9. **Reset and replay.** The processor is paused, then `POST …/reset {"to":"earliest"}` is called and
   the hub executes it on the instance whose status report is the freshest: the report names it as
   `executedBy`, every instance prepares and finishes, the ranges, deleted markers and the reset
   handler are counted, the status reports `replaying` with each range's `replayUntil`, the executor's
   committed positions moved to each range's `from`, and after `POST …/resume` the replay closes while
   the normal handler runs again on the executor and the opt-out handler (`@DisallowReplay`,
   `replay=False`) runs again on no instance.
10. **Each language executes a reset.** At level 4 the hub picks every executor freely and the
    driver proves each language's execute path by coverage: it resets the PostgreSQL, MySQL and
    MongoDB processors in turn, verifying each reset as in 9, until each of Go, Python and TypeScript
    has executed one, and fails after 40 resets naming the language that executed none and the
    executors seen. The timing rule makes the hub's choice follow the reporting rates: before each
    reset the driver waits until every instance reports `PAUSED` in its own status (the hub's
    aggregate is `PAUSED` as soon as one does, and a reset sent then always lands on that instance),
    then waits a uniformly random 0–5 s, one full period of the slowest status train, so the request
    lands at a moment independent of every train. The run prints one line per language, naming the
    reset it executed and how many resets the coverage took, so the scenario count does not depend
    on that number. Coverage takes three resets at best and 40 at most, about 20 s each. The
    trains' phases are fixed per run and move each language's share; 40 keeps the chance that some
    language executes none under 0.1 % even when Go's share is 0.16, its 5th percentile over
    simulated phase sets.
11. **A dead letter parked by Go, retried by Python.** Go's handler rejects an event on its PostgreSQL
    partition; both languages list the `HANDLER_FAILED` letter in the shared store; both instances
    are allowed the id, the hub's retry goes to the freshest instance, and the response names the
    Python instance, `Retried`; the letter is gone, the marker is visible to both, the retried
    instance recorded the delivery, and the parking instance still has the marker.
12. **A dead letter parked by Python, retried by Go.** The reverse on MongoDB: Python parks, Go
    retries, and the same assertions hold with the languages swapped.
13. **Retry on the parking language.** Two scenarios: MySQL (Go parks and Go retries) and MongoDB
    (Python parks and Python retries), so the hub's retry is proved on each language by itself as
    well as across.
14. **`retry-all` and discard.** Two failing letters on MongoDB are retried in one call: the hub
    reports `failed: 2`, both stay, and `DELETE` removes each; the store's real count is zero
    afterwards.
15. **The event-store dead-letter mode end to end.** The RabbitMQ processor runs in mode
    `event-store`; a record no handler takes is published to `<source>.dlt`, the probe's subscription
    receives it with its key and payload and the six `snodra-dlt-*` headers, and the hub's
    dead-letter call answers `400 INVALID` because there is no collection to list.
16. **A capability the hub refuses.** The RabbitMQ broker has no management API, so the event store
    declares no replay: `POST …/reset` answers `409 UNSUPPORTED` naming
    `rabbitmq-streams`, with no instance asked and no operation executed.

At level 3 the thirteen control scenarios keep their assertions but pair the languages differently
(and scenarios 9 and 10 are two resets the hub may execute on any instance, sent right after the
aggregate turns `PAUSED`):
Go writes the pause into MySQL's control store and TypeScript obeys it, TypeScript writes it into
MongoDB's and Python obeys (7, 8); the resets run on PostgreSQL and MySQL (9, 10); the dead letters are parked by Go and
retried by TypeScript on PostgreSQL, parked by TypeScript and retried by Python on MongoDB, and
parked and retried by TypeScript (MySQL) and Python (MongoDB) each by itself (11 to 13); `retry-all`
uses MongoDB and the event-store scenarios RabbitMQ (14 to 16). Scenarios 17 to 21 are level 4's,
because a level-3 library has no sagas.

### TypeScript at level 4

Every Go/Python scenario above runs at level 4 as written, and TypeScript is added to each role:

- **Pause (7, 8):** two more cross pauses, Go writing into MySQL's control store and TypeScript
  obeying, and TypeScript writing into MongoDB's and Python obeying (four in all).
- **Reset (9, 10):** the coverage of 10 over the three languages (three lines, one per language).
- **Dead letters (11 to 13):** parked by Go and retried by TypeScript on PostgreSQL, parked by
  TypeScript and retried by Python on MongoDB, and parked and retried by TypeScript on MySQL (seven
  in all).
- **Continuation (17, 18):** TypeScript starts a saga on PostgreSQL that Go continues, and Python
  starts one on MongoDB that TypeScript continues.
- **Dispatch lease (19):** the Go-recorded lease of 19 picks its refused probe as before (the first
  language other than the holder, in sorted order); two more prove TypeScript on each side: fresh
  sagas until TypeScript's relay holds the lease on MongoDB, and until a relay other than
  TypeScript's holds it on PostgreSQL while TypeScript's probe sees the pending entry and is refused.
- **Deadline (20):** a deadline TypeScript schedules on MongoDB fires in another language, and one
  Python schedules on PostgreSQL is retried, each time with a fresh random due time within the
  scheduler period (at most 60), until TypeScript fires it.
- **Notice (21):** on MongoDB, a saga Python starts and Go records a failing command in, retried on
  fresh sagas until TypeScript delivers the local notice. Every notice scenario sums the ordinary
  and published counts over every language: exactly one ordinary delivery, in the language the state
  names, and no publication.

Every retry over fresh sagas or due times is bounded and fails naming the role it could not observe.

17. **Go starts a saga, Python continues it exactly once.** On PostgreSQL, the start event is
    published on Go's partition and the advanced event on Python's; the final state records
    `startedBy: go`, `advancedBy: python`, `advances: 1`, version 1 and exactly one live instance.
18. **Python starts a saga, Go continues it exactly once.** The reverse on MongoDB, with the state
    read back by the other language and the same version/live assertions.
19. **The dispatch lease is exclusive across languages.** The advanced handler records a slow
    command; its handler tells the driver which language's instance runs it and keeps the send in
    flight until the driver answers. The other language's probe `ClaimLease` on the shared store is
    refused while the entry is pending. After the driver answers, the entry is sent and the lease is
    free; the probe claims it, then releases it through a witness claim. The slow handler ran once.
20. **A deadline scheduled by one language fires in the other.** The start handler schedules
    `saga-timeout`; the shared scheduler claims it, and the state names the language that fired it.
    The scenario shifts the deadline's due time across a full scheduler period, bounded, so the
    other language's poll is earlier for one offset; it asserts `startedBy` and
    `deadlineScheduledBy` in the final state and that `deadlineFiredBy` is a known language.
21. **A command given up in one language produces its notice in the other.** Python records a
    command whose handler returns `INVALID_REQUEST`; the relay that sends it may be either language,
    and the scenario retries fresh sagas until the notice lands in the other. The saga's state
    (`notices: 1`) and its ordinary `SagaCommandFailed` handler record it once, and a raw probe
    subscription to the family source counts every published `snodra.SagaCommandFailed` for the
    saga: the total is zero.

Names carry a run token generated by `run.sh`: the sources are
`snodra.interop.<run>.<family>`, the shared databases `snodra_interop_<run>`, and every topic and
super stream has one partition per language. `INTEROP_RUN` overrides the token. The last line reads:

```text
stores: level 4, 3 languages, 39 scenarios passed across kafka,rabbitmq,postgres,mysql,mongo, run <token>
stores: level 3, 3 languages, 21 scenarios passed across kafka,rabbitmq,postgres,mysql,mongo, run <token>
stores: level 2, 3 languages, 8 scenarios passed across kafka,rabbitmq,postgres,mysql,mongo, run <token>
```

`INTEROP_STRICT=1` is accepted for the harness's contract; every stores scenario is required, so it
changes nothing there.

The probe processes run one App per family on the library's public API, with the real outbox, relay,
event consumer, event store and message store add-ons. The TypeScript probe adds the status, control,
poison and allow commands and the reset handler, which the level-3 control scenarios drive across
languages (level 2 only reads its `State`). The Go, Python and TypeScript probes also register the same
saga type (`interop-saga`) and state fields, a start/advanced handler, `saga-timeout`, the local
`SagaCommandFailed` handler and the ordinary notice handler; the driver's `orders.interop.Saga*`
commands publish the events, read the shared saga state/dispatch/lease and the local notice ledger;
the TypeScript probe serves the same saga commands.
A raw probe subscription to each family source records a published `snodra.SagaCommandFailed` (the
notice is local, so it stays empty) and, on RabbitMQ, a second subscription reads the dead-letter
source. `images/store-go`, `images/store-python` and `images/store-typescript` build them from
`GO_REF` / `PYTHON_REF` / `TS_REF` (`main` until the next release of each library; a tag or a full
commit SHA also works), or from `GO_SRC` / `PYTHON_SRC` / `TS_SRC`, which override the refs. The
Python probe reports its status every 4 s (the Go one keeps the 5 s default and the TypeScript one
reports every 3 s), so the three report phases drift: the driver can wait for any language to be the
freshest instance the hub picks for a dead-letter call, and a reset sent at a random moment lands on
each language in proportion to its reporting rate. Before a dead-letter call the driver waits, for
at most 75 s (the trains line up every 60 s), until the target's report leads every other by 1.5 s
and no other instance is due to report within 300 ms, predicting each next report from its
language's period, so no report arrives between the check and the hub's pick. `run.sh` stops every
container and anonymous volume it started; the topics, streams and databases live only in those
containers, so a finished run leaves nothing behind.

## Known limits

- **Kotlin and Rust in the stores profile.** Their store-interop services do not exist yet: every
  level supports `LANGUAGES=go,python,typescript`, and the profile refuses any other language set
  instead of skipping scenarios. The follow-up is one probe per language
  (the same commands, `interop-<family>` processor and subscription, an `images/store-<lang>` image),
  `KOTLIN_REF`/`RUST_REF` and their `_SRC` variants, and a language list in `languages_for()` for the
  level they prove. The partition count follows the language list, and the level-4 scenarios keep
  their pairings, with each new language added to the roles as TypeScript was. The saga records on
  SQL and MongoDB use the same layouts those libraries implement.
- **A level-2 or level-3 language in a level-4 run.** The level-4 scenarios are cross-language (the hub
  pauses and resets every instance of a processor, and a saga continues across languages), so they run
  only in the level-4 language set. A level-2 library joins through `--stores-level 2`, where the eight
  level-2 scenarios prove it shares the brokers and the stores; a level-3 library joins through
  `--stores-level 3`, which adds the thirteen control scenarios with the level-3 pairs.

- **The event-store dead-letter mode is proved on RabbitMQ.** The `rabbitmq` family publishes to its
  `.dlt` super stream and the probe subscribes there; the Kafka families stay in `collection` mode, so
  the Kafka `.dlt` topic is not created by this profile.

- **A pause in a non-shared store is per instance.** On the `kafka` and `rabbitmq` families the
  message store is in memory, so a pause one language writes is not visible to the other; the
  cross-language pause scenario uses MySQL, whose control document both languages share.

- **Sends to the sender's own types.** Every official library answers a command, and a point query of a
  type that is not shared, in-process when its own instance handles the type: the hub is not used and the
  routing key is ignored. Every service here handles `Echo` and `EchoQuery`, so such a send reaches another
  language only when the service turns on its library's "always route through the hub" setting. The Rust,
  Go and Python services turn it on themselves; the Kotlin service keeps the default, and `compose.yaml`
  turns it on through its environment (`SNODRA_MESSAGING_HUB_ALWAYSROUTETHROUGHHUB=true`). A service that
  cannot be told to route through the hub is named in `LOCAL_SENDERS` (comma-separated, empty by default): its
  keyed `Echo` to another language and its unary `EchoQuery` are then reported as not exercised, never as
  passed, and `INTEROP_STRICT=1` fails on them.
- **Streaming.** The serving instance of a stream is chosen by the hub (routing keys are ignored for
  queries); the harness checks the items, not who produced them.
- **Outcome.** `conformance.Outcome` is a query, so the hub may route it to an instance that does not own the
  operation (`unknownOp`): the driver asks again.

## Another language

Add `images/<lang>/Dockerfile`, a service with that name in `compose.yaml` (`CONFORMANCE_INSTANCE_ID` = the
name) and put the name in `LANGUAGES`, for example `LANGUAGES=go,rust,kotlin,python,java interop/run.sh`. The
driver derives every pair from the list. An image provides an entrypoint that starts the library's
**conformance service** with no arguments (see [the conformance contract](../../../docs/contract.md)) and
stops on SIGTERM within 5 s; `compose.yaml` sets the contract's environment, and the service serves every
`conformance.*` type the matrix uses (`Echo`, `EchoQuery`, `Stream`, `Watch`, `Emit`, `Relay`, `Send` and
`Outcome`).

For the stores profile, the counterpart is one `examples/store-interop` probe per language, an
`images/store-<lang>` image, and one instance `<language>-<family>` per store family on the service
`store-interop`; the probe serves `orders.interop.Who`, `Publish`, `PublishRaw` and `State` (and, at
level 3 and above, the control, poison and saga commands) and runs the `orders.OrderPlaced` event
consumer in the processor `interop-<family>`. Kotlin and Rust have no such probe yet; adding them is
the follow-up named above. The driver's partition count is the number of languages of the run, and the
harness creates that many partitions in `kafka-init` and the RabbitMQ topology; a new language also
needs its `_REF`/`_SRC` pair in `compose.yaml` (or `compose.level2.yaml`).

A level-4 run takes longer than the others: the reset coverage takes three to 40 resets of about
20 s each, and the saga roles retry over fresh sagas until each language has taken its role.
