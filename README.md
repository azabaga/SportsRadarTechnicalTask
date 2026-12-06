# Offer service

This Java 21 service loads a filesystem seed, applies ordered Kafka updates to an in-memory offer and serves active upcoming events over HTTP.

Project tasks are tracked in the [STI Jira project](https://azabaga.atlassian.net/jira/software/projects/STI/boards/2?filter=&groupBy=none).

## Start the complete service

From the repository root, with Docker Engine and Docker Compose installed, run:

```sh
docker compose up -d --build --wait
curl -fsS http://localhost:8080/health/ready
curl -fsS http://localhost:8080/offer
```

Open [Redpanda Console](http://localhost:8081) and select **Topics**, then **market** or **event**, then **Messages** to inspect records and event keys. Open [Swagger UI](http://localhost:8080/swagger-ui.html) to explore the endpoints and run requests. The [OpenAPI YAML](http://localhost:8080/openapi.yml) is also available. The first build needs internet access to pull images and Maven dependencies. Compose runs the Java build and unit tests in the builder image.

`docker compose ps` shows service status. Use `docker compose logs -f app` to follow replay boundaries, partition assignment, cleanup counts and rejected records. `GET /health/live` checks the HTTP process. With Kafka enabled, `GET /health/ready` returns 200 after startup replay when both topic listeners are running with assignments, or 503 while waiting or after a listener stops. It does not measure consumer lag. Host ports bind to loopback. Override `OFFER_PORT`, `KAFKA_PORT` and `CONSOLE_PORT` if occupied.

`docker compose down` stops the stack and retains Kafka data. The next `docker compose up -d --wait` rebuilds the offer from the seed and retained records.

## Local setup without Docker

This guide starts the same three components as `compose.yaml`: the Apache Kafka broker, Offer Service, and Redpanda Console. The Python demo script is excluded because it uses Docker Compose.

These instructions target Linux and Bash. Examples use the local user `ozman`; adjust `/home/ozman` and the project path on another machine.

### 1. Prerequisites and downloads

You need Java 21 JDK and available ports `8080`, `8081`, `9092`, and `9093`. Python is not required.

Check your Java version and CPU architecture:

```bash
java -version
uname -m
```

Download and extract:

- **Apache Kafka 4.2.2**: the binary distribution `kafka_2.13-4.2.2.tgz` from the [official quickstart and download links](https://kafka.apache.org/42/getting-started/quickstart/).
- **Redpanda Console 3.13.1**: open **Assets** on the [GitHub release page](https://github.com/redpanda-data/console/releases/tag/v3.13.1). For `x86_64`, select `redpanda_console_3.13.1_linux_amd64.tar.gz`. For ARM, select the matching Linux ARM package from Assets.

Download the binary packages, not `Source code`.

Example extraction commands, assuming the archives are in `~/Downloads`:

```bash
mkdir -p ~/tools/kafka ~/tools/redpanda/redpanda_console_3.13.1_linux_amd64

tar -xzf ~/Downloads/kafka_2.13-4.2.2.tgz -C ~/tools/kafka

tar -xzf ~/Downloads/redpanda_console_3.13.1_linux_amd64.tar.gz \
  -C ~/tools/redpanda/redpanda_console_3.13.1_linux_amd64
```

Expected paths after extraction:

```text
/home/ozman/tools/kafka/kafka_2.13-4.2.2/bin/
/home/ozman/tools/kafka/kafka_2.13-4.2.2/config/server.properties
/home/ozman/tools/redpanda/redpanda_console_3.13.1_linux_amd64/redpanda-console
```

Redpanda Console is a single executable file containing the application.

### 2. Configure Kafka — once

Open:

```text
/home/ozman/tools/kafka/kafka_2.13-4.2.2/config/server.properties
```

You can create a backup before editing:

```bash
cp ~/tools/kafka/kafka_2.13-4.2.2/config/server.properties \
   ~/tools/kafka/kafka_2.13-4.2.2/config/server.properties.before-local-offer.bak
```

Replace the existing values for the following keys. Add any missing keys, and avoid duplicate active entries for the same key.

```properties
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093

log.dirs=/home/ozman/tools/kafka/data
log.retention.hours=-1
log.retention.bytes=-1
log.cleanup.policy=delete

auto.create.topics.enable=false
offsets.topic.replication.factor=1
```

Keep the other settings supplied with Kafka, including:

```properties
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=localhost:9093
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
```

Kafka runs in KRaft mode, so ZooKeeper is not required. `log.dirs` uses a persistent location instead of a temporary `/tmp` directory. Retention values of `-1` disable automatic deletion based on age or total size. The application replays history on restart, so preserve both the initial JSON data and Kafka history. Disk usage therefore grows as messages accumulate.

### 3. Initialize Kafka storage — first time only

For a new data directory, run:

```bash
cd ~/tools/kafka/kafka_2.13-4.2.2

KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"

bin/kafka-storage.sh format --standalone \
  -t "$KAFKA_CLUSTER_ID" \
  -c config/server.properties
```

Do not repeat this step on every startup. For an already initialized storage directory, proceed directly to starting the broker. Do not delete the data directory to restart the service: doing so loses its history.

### 4. Start the components from terminals

Use three terminals and keep the processes running.

#### Terminal 1 — Kafka

```bash
cd ~/tools/kafka/kafka_2.13-4.2.2
bin/kafka-server-start.sh config/server.properties
```

Wait for the broker to finish starting. From another terminal, check connectivity:

```bash
~/tools/kafka/kafka_2.13-4.2.2/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

An empty list is expected on a fresh broker.

#### Terminal 2 — Offer Service with the Kafka profile

Stop any previous application instance using port `8080`, then run:

```bash
cd /home/ozman/dev/SportsRadarTechnicalTask

./mvnw spring-boot:run \
  -Dspring-boot.run.profiles=kafka \
  -Dspring-boot.run.arguments=--offer.cleanup-interval-ms=5000
```

The `kafka` profile enables Kafka integration. Without it, the application uses only the initial JSON files. The default broker address is `localhost:9092`. The five-second cleanup interval matches the Compose configuration; without this argument, the project default is 30 seconds.

The application creates the following topics:

- `market`: one partition;
- `event`: two partitions.

An existing `market` topic must have exactly one partition, and an existing `event` topic must have at least two. Do not change the partition count of an existing event topic: update ordering depends on partitioning by event ID.

#### Terminal 3 — Redpanda Console

Make the file executable once:

```bash
cd ~/tools/redpanda/redpanda_console_3.13.1_linux_amd64
chmod +x redpanda-console
```

Start Console:

```bash
KAFKA_BROKERS=localhost:9092 \
SERVER_LISTENADDRESS=127.0.0.1 \
SERVER_LISTENPORT=8081 \
./redpanda-console
```

These environment variables configure the broker and Console HTTP address; a separate YAML file is not required. See the [Console configuration documentation](https://docs.redpanda.com/streaming/current/console/config/configure-console/).

### 5. Verify the setup

```bash
curl -i http://localhost:8080/health/ready
curl -fsS 'http://localhost:8080/offer?from=2032-05-01&to=2032-05-01'
```

Readiness should return HTTP `200` and `{"status":"UP"}` after successful startup and partition assignment to the listeners.

| URL | Purpose |
| --- | --- |
| http://localhost:8080/offer | Current sports offer |
| http://localhost:8080/swagger-ui.html | Swagger UI |
| http://localhost:8080/openapi.yml | OpenAPI specification (YAML) |
| http://localhost:8080/health/live | HTTP process liveness |
| http://localhost:8080/health/ready | Application and Kafka listener readiness |
| http://localhost:8081 | Redpanda Console |

Open **Topics** in Console. `market` and `event` may be empty: the initial JSON data is loaded directly into application memory rather than published to Kafka.

With **Show internal topics** enabled, you will also see `__consumer_offsets`. Kafka uses it to store committed consumer group positions. Its default 50 partitions, plus two for `event` and one for `market`, produce a total of 53 partitions. This is expected.

### 6. Publish a test update manually

You can publish the same update through either the Kafka CLI or Redpanda Console. Choose one method.

#### Option A — Kafka CLI

With all three components running, start a producer in another terminal:

```bash
cd ~/tools/kafka/kafka_2.13-4.2.2

bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic event \
  --property parse.key=true \
  --property 'key.separator=|'
```

Paste the entire line below and press Enter:

```text
1|{"id":"1","name":"Real Barcelona","startsAt":"2032-05-01T20:00:00","status":1,"markets":[{"id":"1-1","marketId":"3way","status":1,"outcomes":[{"id":"1-1-1","outcomeId":"3way-1","status":1,"odds":1.9}]}]}
```

The `1` before `|` is the Kafka key and must match the event ID in the JSON. Stop the producer with `Ctrl+C`.

Request `/offer` again. Once the update is processed, the odds should be `1.9`, provided the event start time has not passed. In Console, open `event` → **Messages** to inspect the record.

#### Option B — Redpanda Console

1. Open http://localhost:8081 and select **Topics** → **event**.
2. Open **Messages** and select **Produce record** 
3. Set the key format to **Text/String** and enter `1` as the key. If you choose JSON encoding for the key instead, enter the JSON string `"1"`.
4. Set the value format to **JSON** or **Text/String**, then paste the object below as the value.
5. Leave the partition on automatic selection so the key determines the partition, then submit the record.

```json
{
  "id": "1",
  "name": "Real Barcelona",
  "startsAt": "2032-05-01T20:00:00",
  "status": 1,
  "markets": [
    {
      "id": "1-1",
      "marketId": "3way",
      "status": 1,
      "outcomes": [
        {
          "id": "1-1-1",
          "outcomeId": "3way-1",
          "status": 1,
          "odds": 1.9
        }
      ]
    }
  ]
}
```

The serialized key must be the plain string `1`, matching the event ID. A missing or mismatched key causes the record to be logged and skipped without changing the offer. Startup replay also skips it.

Refresh **Messages** to inspect the published record, then request http://localhost:8080/offer. Once consumed, the visible outcome should have odds of `1.9`, provided the event start time has not passed.

### 7. IntelliJ Run configurations

Once the terminal commands work, configure them under **Run → Edit Configurations → +**.

#### Kafka — Shell Script

Select **Script file** / **Script path**:

| Field | Value |
| --- | --- |
| Name | `Kafka` |
| Script path | `/home/ozman/tools/kafka/kafka_2.13-4.2.2/bin/kafka-server-start.sh` |
| Script options | `/home/ozman/tools/kafka/kafka_2.13-4.2.2/config/server.properties` |
| Working directory | `/home/ozman/tools/kafka/kafka_2.13-4.2.2` |

#### Offer Service — Maven

| Field | Value |
| --- | --- |
| Name | `Offer Service Kafka` |
| Working directory | `/home/ozman/dev/SportsRadarTechnicalTask` |
| Run / Command line | `spring-boot:run -Dspring-boot.run.profiles=kafka -Dspring-boot.run.arguments=--offer.cleanup-interval-ms=5000` |
| JRE | Java 21 |

#### Redpanda Console — Shell Script

Name the configuration `Redpanda Console`, select **Script text**, and enter:

```bash
KAFKA_BROKERS=localhost:9092 \
SERVER_LISTENADDRESS=127.0.0.1 \
SERVER_LISTENPORT=8081 \
/home/ozman/tools/redpanda/redpanda_console_3.13.1_linux_amd64/redpanda-console
```

If **Shell Script** is unavailable in your IDE, use its terminal tabs instead.

Start `Kafka` first and wait until it is ready, then start `Offer Service Kafka` and `Redpanda Console`. A Compound configuration can start multiple processes, but it does not automatically wait for broker readiness.

### 8. Subsequent startups and shutdown

For subsequent startups, repeat only the three startup commands in section 4. Downloads, configuration changes, `chmod`, and storage formatting are not repeated.

Stop the application and Console with `Ctrl+C` in their terminals, then stop the Kafka broker. In IntelliJ, use **Stop** for the corresponding configurations. Data remains in `/home/ozman/tools/kafka/data`, and the application replays it on its next startup.

### 9. Troubleshooting

| Problem | What to check |
| --- | --- |
| Console shows `topic_count:0` | Start the application with the `kafka` profile, then refresh Topics. |
| Topics exist but contain no messages | Initial JSON data is not published to Kafka; send the update from section 6. |
| `Connection refused` on `localhost:9092` | Check that the Kafka broker is running and inspect its log for errors. |
| Port `8080` is already in use | Stop the previous Spring Boot instance. |
| `Permission denied` when starting Console | Run `chmod +x redpanda-console`. |
| `No such file or directory` | Use `ls` to check the executable name and location. |
| Startup replay fails or readiness returns `503` | Inspect the application log. Invalid JSON, invalid domain data and mismatched keys are logged and skipped. Inspect the logs for broker connectivity, incomplete history, deserialization or unexpected processing failures. |

## Reviewer demo

On a freshly started stack with empty topics, run the following from the project root with Python 3:

```sh
python3 scripts/demo.py
```

The demo prints the filtered Appendix 1 offer and publishes both Appendix 2 fixtures. It adds a second market to event 3, deactivates and reactivates its definition and outcome, and checks the resulting HTTP responses. It compares the offer across an app restart, then publishes a short-lived event and waits for both HTTP expiry and scheduled removal. The fixed appendix examples require the current clock to be before June 2, 2030 at 20:00 UTC. The demo writes to the selected Compose project. To repeat against a fresh dedicated environment, select an unused Compose project name and unused host ports:

```sh
export COMPOSE_PROJECT_NAME=offer-demo2 OFFER_PORT=18080 KAFKA_PORT=19092 CONSOLE_PORT=18081
docker compose up -d --build --wait
python3 scripts/demo.py
docker compose down
```

## HTTP API

`GET /offer` returns the visible events for the current time. Optional `from` and `to` parameters accept UTC calendar dates in `YYYY-MM-DD` format. The dates are inclusive from midnight at the start of `from` through the last nanosecond of `to`. Either bound can be used on its own. Invalid dates and reversed ranges return HTTP 400 with a problem detail. An offer with no matches returns HTTP 200 with three empty arrays.

Every request uses one current instant. The PDF excludes an event once the current time is later than `startsAt`, so an event remains eligible at its exact start instant. Cleanup uses that same strict comparison and removes both active and inactive events once their start is in the past.

An event, its event market, the referenced market, its event market outcome, and the referenced outcome within that market must all be active. A missing reference hides the affected item and stays in the source state until it can be resolved or the event is cleaned up. Event markets without visible outcomes and events without visible markets are omitted.

```sh
curl -fsS 'http://localhost:8080/offer?from=2032-05-01&to=2032-05-01'
```

With the supplied Appendix 1 data, this request returns the following response through `2032-05-01T20:00:00Z` inclusive. After that instant it returns three empty arrays.

```json
{
  "events": [
    {
      "id": "1",
      "name": "Real Barcelona",
      "startsAt": "2032-05-01T20:00:00Z",
      "markets": [
        {
          "id": "1-1",
          "marketId": "3way",
          "outcomes": [{"id": "1-1-1", "outcomeId": "3way-1", "odds": 1.5513}]
        }
      ]
    }
  ],
  "markets": [{"id": "3way", "name": "3 way", "outcomeIds": ["3way-1"]}],
  "marketOutcomes": [{"marketId": "3way", "id": "3way-1", "name": "1"}]
}
```

An event market's `marketId` refers to `markets[].id`. Resolve an `outcomeId` using that `marketId` and `marketOutcomes[].id`. Each definition appears once, only if a visible event instance uses it after date filtering. Events are sorted by start time then ID, event markets and their outcomes by instance ID, market definitions by ID, and outcome definitions by market ID then outcome ID. Statuses are omitted from the response because every returned item is active.

## State and update behavior

- `OfferApplication` uses `FilesystemOfferLoader` to load and validate both files before creating the store. The JSON decoder handles the assignment's numeric statuses and timestamp format. The domain records contain immutable lists and reference market definitions by ID.
- `InMemoryOfferStore` serializes updates, cleanup and the capture of both collections with one lock. Each request takes a shallow immutable snapshot and projects it outside the lock. Separate market and event updates are individually atomic.
- `OfferController` validates the query. `OfferService` filters events, resolves only active references, and collects the definitions actually used. `OfferCleanup` applies the same clock rule to remove records from the store.
- `updateMarket` replaces the full definition. `updateEvent` uses the incoming event metadata and merges market instances by ID. Each supplied instance replaces its full outcome list, and absent instances remain.
- An alternative seed provider supplies the two domain lists at the store's construction point. Another stream adapter can call the same two update methods. Neither change requires edits to merge or projection rules.

## Kafka updates

Compose starts an unauthenticated Apache Kafka broker. The service creates missing topics with replication factor one, one `market` partition and two `event` partitions. An existing `market` topic must have exactly one partition and an existing `event` topic must have at least two. Incompatible counts fail startup. Resizing a populated event topic can send later records for the same key to a different partition. To develop with the Java process on your host, start only the broker and UI in Compose:

```sh
docker compose up -d --wait kafka console
./mvnw spring-boot:run -Dspring-boot.run.profiles=kafka
```

The Kafka profile defaults to `offer.kafka.bootstrap-servers=localhost:9092` and `offer.kafka.group-id=offer-service`. Without the profile, the service reads just the JSON seed.

Each Kafka value is one UTF-8 JSON object in the Appendix 2 format. The `market` topic expects the full definition, including the full outcome list. The `event` topic expects event metadata and a list of event market instances. An event record's string key must match its JSON `id`. Updates merge using each event market instance's `id` (for example `1-1`), while `marketId` continues to reference the shared definition (for example `3way`).

To see an event update on the API, publish the following record. The text before the first pipe is the Kafka key.

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic event \
  --reader-property parse.key=true --reader-property 'key.separator=|' <<'EOF'
1|{"id":"1","name":"Real Barcelona","startsAt":"2032-05-01T20:00:00","status":1,"markets":[{"id":"1-1","marketId":"3way","status":1,"outcomes":[{"id":"1-1-1","outcomeId":"3way-1","status":1,"odds":1.9}]}]}
EOF
curl -fsS 'http://localhost:8080/offer'
```

Once consumed, the response shows odds of `1.9` for the updated outcome.

### Ordering, offsets and failures

- **Ordering.** Each partition is consumed in offset order. The single market partition orders all market updates. Producers should use the event ID as the key with Kafka's standard partitioner and leave the partition unspecified. Updates for the same event then share a partition while the partition count is fixed. Different event partitions and the two topics progress independently. The HTTP API may observe a market or event update arriving before its counterpart, and applies the existing reference visibility rules.
- **Offsets.** Auto-commit is disabled. The consumer commits offsets synchronously, one record at a time after the listener has applied the update to the in-memory store. A successful update can be delivered again if its offset was not committed. On startup, listeners explicitly seek to the replay boundaries regardless of previously committed offsets.
- **Failures.** Invalid JSON, invalid domain data, null values, and missing or mismatched event keys are logged with topic, partition, offset and reason, then skipped in both live processing and startup replay. Live processing commits the skipped record and continues. Replay returns its captured boundaries without committing offsets. Invalid records remain in Kafka and are logged again on restart. Unexpected store failures still stop the affected listener. Invalid UTF-8 bytes fail deserialization before record validation and are not covered by this skip policy.


### Recovery contract

Run one app instance per consumer group. At every startup, JSON supplies the baseline. Before HTTP or scheduled cleanup starts, a manually assigned Kafka consumer captures the exclusive end offset of every partition and replays from zero up to those offsets through the same validation and update methods as live listeners. Replay uses a consumer without a group ID and never commits offsets. After successful replay, each live listener seeks to the captured boundary on its first assignment of each partition. Subsequent reassignments use normal consumer positions rather than repeating the startup seek. Live listeners consume messages at or beyond the boundaries, including records produced during startup. Invalid historical records are logged and skipped using the same validation policy as live records. The replay logs the boundary offsets.

Keep the seed unchanged, the event partition count fixed, and all input history intact. The Compose broker uses a named volume, unlimited time/size retention and Kafka's delete policy. Event deltas require full history, so compaction would invalidate recovery. Startup rejects a truncated partition with a nonzero beginning offset. Replacing a topic or deleting the volume destroys history. Disk usage and restart time grow with history. Use a new event ID when reviving a fixture after cleanup. A live delta for a removed ID starts a fresh event in memory. Replay can recover markets from that ID’s earlier history because the removal itself never entered the log.

### Test with a real broker

The integration suite writes deliberately invalid market and event records. It requires an explicit broker address and checks that the `market` and `event` topics are absent before running. Use a fresh dedicated broker. With Java 21 on the host:

```sh
KAFKA_PORT=19093 docker compose -p offer-it up -d --wait kafka
./mvnw -Pkafka-it -Dkafka.it.bootstrap-servers=localhost:19093 clean verify
KAFKA_PORT=19093 docker compose -p offer-it down --volumes
```

The last command deletes only this dedicated test project's volumes so the next run starts with empty topics. The suite covers filesystem validation, HTTP filtering, cleanup, stream merge and replacement, recovery with an existing consumer group, and invalid-record skipping and committed offsets.

API documentation is maintained in `src/main/resources/static/openapi.yml`, served at `/openapi.yml`. Swagger UI is available at `/swagger-ui.html` and reads this YAML specification. Update the YAML when changing endpoints or response models. Swagger UI assets are packaged locally using a WebJar, so no external CDN is required. The specification is not generated from Java annotations.
