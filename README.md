# cs2-gsi-bridge

Receives HTTP POST payloads from CS2 Game State Integration (GSI), filters them to actionable live-round events, and publishes them to a Kafka topic for downstream processing.

```
CS2 game client
    │  HTTP POST (GSI JSON)
    ▼
cs2-gsi-bridge                ← this app
    │  Kafka message (raw JSON, key = provider.steamid)
    ▼
Kafka topic: cs2.gsi.events
```

The bridge is deliberately stateless and thin — it does no feature computation. All domain logic lives in the downstream consumer.

---

## Requirements

| Dependency | Version |
|---|---|
| Java | 17+ |
| Maven | 3.8+ |
| Kafka (or Redpanda) | any recent version |

---

## Build

```bash
mvn package -q
```

This produces a self-contained fat jar at `target/cs2-gsi-bridge-0.0.1-SNAPSHOT.jar`.

---

## Configuration

Create or edit `config/bridge-config.yaml` in the working directory where you run the jar:

```yaml
server:
  port: 8080
  endpointPath: "/gsi"
  authToken: "PredictionModelSecretToken2026"
  authEnabled: true               # set false to disable token validation (development only)
  requireCompetitiveMode: true    # set false to allow deathmatch, casual, etc.

kafka:
  bootstrapServers: "localhost:9092"
  topic: "cs2.gsi.events"
  acks: "1"                       # "all" for stronger durability
  lingerMs: 5
  compressionType: "lz4"
```

To load a config file from a custom path:

```bash
java -Dbridge.config=/etc/cs2-bridge/config.yaml -jar cs2-gsi-bridge-0.0.1-SNAPSHOT.jar
```

---

## Run

```bash
java -jar target/cs2-gsi-bridge-0.0.1-SNAPSHOT.jar
```

The bridge starts a Javalin/Jetty HTTP server on the configured port and logs to stdout. Shut it down with `Ctrl+C` — in-flight Kafka messages are flushed before exit.

### Debug logging

To print the full GSI JSON for every received payload and every forwarded event:

```bash
java -DLOG_LEVEL=DEBUG -jar target/cs2-gsi-bridge-0.0.1-SNAPSHOT.jar
```

This enables `DEBUG` only on bridge loggers. Kafka client and Jetty logs remain at `INFO`, so the output stays readable.

---

## CS2 GSI setup

Place the following file in your CS2 installation at:

```
<cs2-install>/game/csgo/cfg/gamestate_integration_cs2predictor.cfg
```

```
"CS2 Predictor"
{
    "uri"               "http://127.0.0.1:8080/gsi"
    "timeout"           "5.0"
    "buffer"            "0.1"
    "throttle"          "0.5"
    "heartbeat"         "10.0"
    "auth"
    {
        "token"         "PredictionModelSecretToken2026"
    }
    "data"
    {
        "provider"               "1"
        "map"                    "1"
        "map_round_wins"         "1"
        "round"                  "1"
        "player_id"              "1"
        "player_state"           "1"
        "allplayers_id"          "1"
        "allplayers_state"       "1"
        "allplayers_match_stats" "1"
        "bomb"                   "1"
        "phase_countdowns"       "1"
    }
}
```

The `token` value must match `server.authToken` in `bridge-config.yaml`. Update the `uri` if the bridge runs on a different host or port.

---

## Request flow

Each GSI POST is processed in order:

| Step | Check | On failure |
|---|---|---|
| 1 | Parse JSON body | `400` |
| 2 | `auth.token` matches config | `403` (logged as WARN) |
| 3 | Event is actionable (see below) | `204` silent drop |
| 4 | Kafka `send()` submitted | `500` on sync error |
| — | Success | `204` |

**Actionability filter** — all four must pass:

| Condition | Field |
|---|---|
| Map object present | `map != null` |
| Match is live | `map.phase == "live"` |
| Player data present | `allplayers` non-empty |
| Competitive mode | `map.mode == "competitive"` (if `requireCompetitiveMode: true`) |

Menu screens, warmup, halftime, and gameover payloads are silently dropped. Freezetime events pass through — round-phase filtering is left to the downstream consumer.

---

## Kafka message format

| Field | Value |
|---|---|
| Topic | `kafka.topic` from config |
| Key | `provider.steamid` |
| Value | Raw GSI JSON body (UTF-8, unchanged) |
| Headers | none |

`provider.steamid` is used as the key so all events from the same game server land on the same partition, preserving order for stateful downstream processing.

---

## Smoke test

With a Kafka broker (or [Redpanda](https://redpanda.com)) running locally:

```bash
# Start the bridge
java -jar target/cs2-gsi-bridge-0.0.1-SNAPSHOT.jar

# In another terminal, POST a minimal live-round payload
curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8080/gsi \
  -H "Content-Type: application/json" \
  -d '{
    "auth":       {"token": "PredictionModelSecretToken2026"},
    "provider":   {"steamid": "76561198000000001"},
    "map":        {"phase": "live", "mode": "competitive"},
    "allplayers": {"308": {}}
  }'
# → 204

# Consume from the topic
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic cs2.gsi.events --from-beginning
```

---

## Running tests

```bash
mvn test
```

Unit tests cover the actionability filter logic (`GsiEventFilterTest`). Integration tests start an in-process Javalin server and verify auth responses over HTTP (`GsiHttpServerTest`). No Kafka broker is required to run the tests.
