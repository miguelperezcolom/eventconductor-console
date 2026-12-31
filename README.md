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
permission for its own name as well:

- The orchestrator image does it from EventConductor 2.64.0, with
  [`workflow.modux-access.*`](https://eventconductor.mateu.io/reference/configuration/#people-and-permissions-from-modux-access):
  its name, and the same keys, issuer and audience that the console has.
- An application of your own does it as [the one of the demo](demo/ec/src/main/java/demo/EcApp.java).

The console notes who asked for each operation, with their name and their identifier in the identity provider, when, and what the installation answered. An operation that cannot be noted is not sent.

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

3. Give that gateway a client of its own in Keycloak (public, with PKCE), whose redirect is `https://<console>/login/oauth2/code/modux`,
   and an issuer of its own (`MODUX_PERMISSIONS_ISSUER`): the one that the console and the installations trust.

The demo has no sign-in: it uses tokens written by the class that the gateway uses.

## Try it

With Java 21, Maven and Docker: `demo/demo.sh up`. It starts two real installations, one with two shards, and the console:
<http://localhost:8101> as Ana, who only has `bookings`, and <http://localhost:8102> as an operator of everything. `demo/demo.sh down` removes it.

## Install it

The image, for amd64 and arm64, reads its settings from `/opt/app/config/application.yaml`:

```bash
docker run -p 8096:8096 -v "$PWD/config:/opt/app/config:ro" \
  -e DB_URL=jdbc:postgresql://db.internal:5432/console -e DB_USERNAME=console -e DB_PASSWORD \
  ghcr.io/miguelperezcolom/eventconductor-console:0.1.0
```

Or with Java 21, the jar of the [release](https://github.com/miguelperezcolom/eventconductor-console/releases), with `config/application.yaml` in the folder
where it is started. It creates its tables. `/actuator/health` says whether it is up. People do not reach it directly, but through the gateway.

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
    jwk-set-uri: https://gateway.internal/.well-known/permissions/jwks.json
    issuer: gateway
    audience: eventconductor                 # the default
  keep-ended-for: 90d                        # optional: how long a process that ended stays in the list; without it, for ever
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
- It operates at most 200 processes at once, the ones selected in the list; not all the ones that a search finds.

With `keep-ended-for`, the completed, cancelled and compensated processes leave the list, not their installation; the ones in error stay.
Their operations are still in the table, and in `/api/installations/<name>/processes/<id>/operations`.
The list can be emptied and filled again from the topics with a new `group`. The `operation` table cannot, so back it up.

## Develop

`mvn verify` runs the tests with a real PostgreSQL and Kafka in Docker.

MIT licence.
