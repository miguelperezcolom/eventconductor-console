# EventConductor console

One place to search and operate the processes of several [EventConductor](https://eventconductor.mateu.io) installations,
with shards or without. Whoever starts a process chooses its installation; an operator does not need to know which one it was.

```mermaid
flowchart LR
  A[bookings, shard 1] -->|changes| K[Console]
  B[bookings, shard 2] -->|changes| K
  C[billing] -->|changes| K
  K <--> D[(PostgreSQL)]
  P[Person] --> G[Gateway of Modux Access] -->|token| K
  K -->|detail and operations, with the person's token| A
  K --> B
  K --> C
```

- **The list** is a table of its own, filled with the changes that each installation publishes in Kafka. Searching does not touch
  the installations, and an installation that is down is still listed.
- **The detail and the operations** (cancel, pause, resume, retry, restart) go to the installation, and the shard, that has the process.
  It decides with the state it has at that moment, and its refusal is shown with its reason.
- **It is not in the way of the processes.** With the console down, every installation goes on working.

## Who may do what

People and permissions come from [Modux Access](https://github.com/miguelperezcolom/modux-access). A permission (`view`, `cancel`,
`pause`, `resume`, `retry`, `restart`) is granted for one installation, `ec:bookings`, or for all, `*`. To operate, `view` is needed too.

The console and the installations accept the same token, so they share an audience. Each installation must check the
permission for its own name as well; [the one of the demo](demo/ec/src/main/java/demo/EcApp.java) shows how. The ready-made images of
EventConductor know roles but not these permissions, so for now that needs an application of your own.

The console notes who asked for each operation, when, and what the installation answered. An operation that cannot be noted is not sent.

In Modux Access:

1. Publish the [catalog of permissions](src/main/resources/permissions.json) as `processes` (`PUT /v1/catalogs/processes`), so that they can be granted.
2. Give the console a host of its own in the gateway, and its route this audience and these permissions. In a gateway made with the
   [permissions library](https://github.com/miguelperezcolom/modux-access/tree/main/permissions) for servlets:

```yaml
modux.permissions.gateway.routes:
  - path: /**
    audience: eventconductor
    contexts: [processes]
```

The tests and the demo use tokens written by the class that the gateway uses, not a whole Modux Access with its sign-in.

## Try it

With Java 21, Maven and Docker: `demo/demo.sh up`. It starts two real installations, one with two shards, and the console:
<http://localhost:8101> as Ana, who only has `bookings`, and <http://localhost:8102> as an operator of everything. `demo/demo.sh down` removes it.

## Configure it

```yaml
console:
  installations:
    bookings:                                # its name: letters, digits, - and _; also its scope, ec:bookings
      brokers: kafka-bookings:9092
      topic: process-index                   # the default
      shards:                                # the REST API of each shard, by its id
        s1: https://bookings-s1.internal
        s2: https://bookings-s2.internal
    billing:                                 # without shards
      brokers: kafka-billing:9092
      topic: outbox
      url: https://billing.internal
  access:
    jwk-set-uri: https://gateway.internal/.well-known/jwks.json
    issuer: gateway
    audience: eventconductor                 # the default
```

The database, PostgreSQL, with `DB_URL`, `DB_USERNAME` and `DB_PASSWORD`. `kafka:` inside an installation takes any property of
the Kafka client, its security for instance.

In each installation, in Kafka mode:

- With shards: `workflow.projection.enabled=true` and `workflow.projection.mode=remote`, which it already has if it uses
  [the fleet-wide index](https://eventconductor.mateu.io/guides/process-index/). The console reads the same topic with a consumer group of its own.
- Without shards: `workflow.projection.enabled=true`, and the topic is its `outbox`. The console cannot read it if
  the installation encrypts it.

The clocks of an installation write its dates, which are shown as they come: keep all of them in one time zone.

### What it does not have yet

- Processes that ended before the console was started are listed only if the topic still has them. `process-index` is
  compacted and keeps the last change of every process; `outbox` only keeps what its retention says.
- Rows are never removed. The table can be emptied and filled again from the topics with a new `group`; the `operation` table cannot, so back it up.
- It operates processes one by one.

## Develop

`mvn verify` runs the tests with a real PostgreSQL and Kafka in Docker.

MIT licence.
