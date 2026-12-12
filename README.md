# knx-nats-bridge

Publish KNX telegrams to NATS JetStream with DPT decoding.

## What it does

Connects to a KNX/IP gateway (tunneling or routing), decodes each incoming
telegram using the KNX Data-Point-Type (DPT) declared in a user-provided
**KNX catalog** (group-address → name/DPT plus optional ETS metadata
`room`/`function`/`description`), and publishes the decoded value as JSON to
a NATS JetStream subject (`<prefix>.<main>.<middle>.<sub>`).

Native types are preserved on the wire: DPT 1.x → `bool`, DPT 5.x/7.x/13.x →
`int`, DPT 9.x/14.x → `float`. Consumers can cast as needed.

## Status

Alpha. Built for a personal homelab first, structured to be reusable.
No hardcoded values; everything comes from env vars, config files, or mounted
secrets.

## Install & run (Docker)

```sh
docker run --rm \
  -e KNX_CONNECTION_TYPE=tunneling_tcp \
  -e KNX_GATEWAY_HOST=192.0.2.10 \
  -e KNX_GATEWAY_PORT=3671 \
  -e NATS_SERVERS=nats://nats:4222 \
  -e NATS_SUBJECT_PREFIX=knx \
  -e BRIDGE_GA_CATALOG_PATH=/etc/knx-nats-bridge/ga-catalog.yaml \
  -v $(pwd)/ga-catalog.yaml:/etc/knx-nats-bridge/ga-catalog.yaml:ro \
  -v $(pwd)/nats.creds:/etc/knx-nats-bridge/nats.creds:ro \
  ghcr.io/alexander-zimmermann/knx-nats-bridge:latest
```

See [examples/docker-compose.yaml](examples/docker-compose.yaml) for a fuller
example and [examples/k8s/](examples/k8s/) for Kubernetes snippets.

## Configuration

All configuration comes from environment variables (pydantic-settings).
Secrets are read from files, never from env vars.

### KNX

| Var                        | Default                                | Description                                                |
| -------------------------- | -------------------------------------- | ---------------------------------------------------------- |
| `KNX_CONNECTION_TYPE`      | `tunneling_tcp`                        | `tunneling_tcp`, `tunneling_udp`, or `routing`             |
| `KNX_GATEWAY_HOST`         | —                                      | Gateway IP or hostname (not needed for `routing`)          |
| `KNX_GATEWAY_PORT`         | `3671`                                 |                                                            |
| `KNX_LOCAL_IP`             | —                                      | Optional, for multicast routing                            |
| `BRIDGE_GA_CATALOG_PATH`   | `/etc/knx-nats-bridge/ga-catalog.yaml` | GA catalog file                                            |
| `KNX_NATS_UNMAPPED_POLICY` | `skip`                                 | `skip`, `warn`, or `raw`                                   |
| `KNX_RATE_LIMIT`           | `10`                                   | Max outgoing bus telegrams/s (writer pacing); `0` disables |

### NATS

| Var                       | Default                 | Description                                                 |
| ------------------------- | ----------------------- | ----------------------------------------------------------- |
| `NATS_SERVERS`            | `nats://localhost:4222` | Comma-separated NATS URLs                                   |
| `NATS_SUBJECT_PREFIX`     | `knx`                   | Subject prefix, `<prefix>.<a>.<b>.<c>`                      |
| `NATS_CREDS_FILE`         | —                       | NATS `.creds` file (JWT bundle, full operator/account auth) |
| `NATS_NKEY_SEED_FILE`     | —                       | NKey seed file (`SU…`), for decentralized nkey auth         |
| `NATS_USER`               | —                       | Username, for user/password auth                            |
| `NATS_USER_PASSWORD_FILE` | —                       | Path to password file, for user/password auth               |

Auth precedence: `NATS_CREDS_FILE` > `NATS_NKEY_SEED_FILE` > `NATS_USER` + `NATS_USER_PASSWORD_FILE`. Configure exactly one form; the others can stay unset.

### Observability

| Var            | Default | Description                             |
| -------------- | ------- | --------------------------------------- |
| `METRICS_PORT` | `9090`  | HTTP port for `/metrics` and `/healthz` |
| `LOG_LEVEL`    | `INFO`  |                                         |
| `LOG_FORMAT`   | `json`  | `json` or `text`                        |
| `TRACING_ENDPOINT` | unset | OTLP/HTTP collector base URL (`http://host:4318`); unset keeps tracing off |
| `TRACING_SAMPLING_RATIO` | `0.1` | root sampling ratio; keep it equal to the connect tracer |

## GA catalog format

YAML file keyed by group address (`<main>/<middle>/<sub>`). Each entry has
two required fields (`name`, `dpt`), a `writable` flag, and four optional
fields extracted from ETS (`room`, `space_path`, `function`, `description`).
Validated against
[src/knx_nats_bridge/\_schemas/ga-catalog.schema.json](src/knx_nats_bridge/_schemas/ga-catalog.schema.json)
at startup.

```yaml
"1/2/3":
  name: "Beleuchtung.OG.Schlafzimmer.Decke.Schalten"
  dpt: "1.001"
  writable: true
  room: "Schlafzimmer"
  space_path: ["Haus", "Obergeschoss", "Schlafzimmer"]
  function: "Beleuchtung"
  description: "Deckenleuchte schalten"
"2/1/5":
  name: "Sensorik.OG.Schlafzimmer.Temperatur"
  dpt: "9.001"
  writable: false
  room: "Schlafzimmer"
  space_path: ["Haus", "Obergeschoss", "Schlafzimmer"]
  function: "Sensorik"
"3/2/7":
  name: "Versorgungstechnik.KG.Heizung.Energiezähler"
  dpt: "13.013"
  writable: false
```

The bridge itself uses `name`, `dpt` and, for a write command, `writable`.
`knx-nats-bridge-import-catalog` imports every field into TSDB's
`ga_catalog` table, which needs a column for each; lares-mcp-bridge filters
there by `room` and `function` and reads `writable`.

### `space_path`

The ETS Building tree from the top down to the space of the group address's
Function, each name stripped of ETS' numbering like `room`. The last element
is `room`. It answers what the room name alone cannot: which floor or
building part a room lies in, so a consumer can collect every address
beneath a floor with a prefix match. Two `Flur` rooms on different floors
stay apart because the space id in brackets is kept.

### `writable`

True when a communication object linked to the group address carries the ETS
Write flag — meaning something on the bus *receives* this address.

**Placeholder devices need excluding.** Installations commonly carry a device
whose objects exist only so a group address enters a line coupler's filter
table. Its Write flag means "the telegram is forwarded", not "something acts
on it", and because such a device typically receives *every* forwarded
address it drowns the signal. Pass `--ignore-write-from` (repeatable,
case-insensitive substring against manufacturer and hardware name) to drop
it. On a real 2559-address project this moved the writable count from 2237
to 1069 and removed every false positive on known status addresses.

Run with `-v` first: the debug output reports which devices supplied the
Write flag and how often, which is how you identify the placeholder.

**It is not a permission.** Even excluded properly, `writable: true` only says
a KNX device receives the address. Actuators reached over other transports —
a NATS-side bridge republishing to an appliance — have no ETS object at all
and come out `false`. Treat it as a necessary condition that removes pure
sensors and send-only objects; any consumer gating real writes must combine
it with its own knowledge of which addresses are command inputs.

The field is optional in the schema, so catalogs generated before it was
added stay valid. Absent means "unknown", and consumers should treat that as
not writable.

Use `knxproj-to-yaml` (requires the `[tools]` extra: `pip install
"knx-nats-bridge[tools]"`) to generate the catalog from an ETS `.knxproj`
export. It walks the ETS Building hierarchy for `room` and `space_path`,
the ETS Functions table for `function`, and uses the GA's
`description`/`comment` field verbatim:

```sh
knxproj-to-yaml --input project.knxproj --output ga-catalog.yaml \
                [--password 'ets-password']
```

## Payload format

Flat JSON, one object per telegram. Native DPT types preserved.

```json
{"ga":"1/2/3","name":"Hallway light","dpt":"1.001","value":true,"source":"1.1.5","ts":"2026-04-22T12:34:56.789123Z"}
{"ga":"2/1/5","name":"Living room temperature","dpt":"9.001","value":21.5,"source":"1.1.8","ts":"..."}
{"ga":"3/2/7","name":"Heat pump energy counter","dpt":"13.013","value":123456,"source":"1.0.1","ts":"..."}
```

`source` is the sending device's KNX individual address (`area.line.device`),
so downstream can tell which bus device set a group address.

Timestamp is RFC3339 UTC with microsecond precision (Python `datetime` upper
bound). KNX can deliver several telegrams per second; microsecond resolution
keeps a `(time, ga)` primary key collision-free downstream.

Payloads are validated against
[src/knx_nats_bridge/\_schemas/event.schema.json](src/knx_nats_bridge/_schemas/event.schema.json)
before publishing.

## Writer rules (NATS → KNX)

When `BRIDGE_WRITER_ENABLED=true`, the bridge also subscribes to NATS subjects
and writes the decoded values back onto the KNX bus, driven by a rules file
(`BRIDGE_WRITER_RULES_PATH`, validated against
[src/knx_nats_bridge/\_schemas/writer-rules.schema.json](src/knx_nats_bridge/_schemas/writer-rules.schema.json)).
The path may also be a **directory**: every `*.yaml` in it is loaded in name
order as one rule set (other files are ignored; a directory without any
`*.yaml` fails like a missing file). Each file is validated on its own, so an
error names the file. One group address has one writer — a GA claimed by more
than one rule fails the load, naming the files involved.

```yaml
mappings:
  - subject: "solaredge-1.powerflow" # NATS subject to subscribe
    ga: "15/4/0" # target KNX group address
    dpt: "14.056" # DPT used to encode the value
    payload_path: "$.grid.power" # JSONPath into the message payload
    min_delta: 25 # optional: absolute deadband (value units)
    min_delta_pct: 2 # optional: relative deadband (% of last sent)
  - subject: "ruuvi.OG.Badezimmer-Kinder.pressure" # bare number in hPa
    ga: "8/3/86"
    dpt: "9.006" # Pa
    payload_path: "$" # the whole payload
    scale: 100 # optional: factor from the payload's unit to the DPT's
```

`scale` multiplies the value before the deadband and the encoding, so
`min_delta` is in the DPT's unit. It must be above zero, and a value that is
not a number counts as a `payload_path` error.

Two **barriers** keep the shared TP1 bus from being overloaded:

- **Rate limit** — `KNX_RATE_LIMIT` caps outgoing bus telegrams to N/s
  (xknx paces sends by `1/N` s), smoothing bursts.
- **Deadband** — per rule, a value is only written when it moved by more than
  `max(min_delta, min_delta_pct/100 × |last sent|)`. The first value per GA
  always writes (fresh state after a restart); with neither field set the rule
  writes every message (cyclic-refresh semantics). `min_delta: 0` means
  "write only on change". The absolute floor guards against jitter near zero;
  the relative band covers wide-range signals like PV power. Suppressed writes
  increment `knx_writes_total{outcome="suppressed"}`.

## Read responder (KNX → KNX)

When `BRIDGE_READ_RESPONDER_ENABLED=true` (requires `BRIDGE_WRITER_ENABLED=true`),
the bridge answers `GroupValueRead` requests for the group addresses it writes
with the last value it put on the bus. The writer is the sole producer of those
GAs — no physical device owns them — so a visualisation that polls on startup
(e.g. a Basalte panel sending a read for a slow-changing datapoint like a DHW
setpoint) would otherwise get no response and show a default `0`. The responder
serves the writer's last-written value instead.

- **Scope** — only GAs present in the writer rules are answered; reads for any
  other GA are ignored, so the bridge never collides with a real device's
  response.
- **Cold start** — right after a restart, before the first write for a GA, there
  is nothing cached; the responder stays silent (counted as
  `knx_read_responses_total{outcome="no_value"}`) rather than answer with a
  guess. The cache fills on the next message from the source subject.
- **Pacing** — responses go through the same `KNX_RATE_LIMIT` as writes.
- **Round-trip** — the bridge sees its own response (`match_for_outgoing`) and
  publishes it to NATS like any other value telegram. This is the same behaviour
  as when a real device answers an ETS read; the value is unchanged, only the
  timestamp is new.

Answered reads increment `knx_read_responses_total{ga,outcome}`
(`ok` | `no_value` | `error`).

## Write commands (NATS request → KNX)

With the writer enabled, the bridge also answers write commands: one core NATS
request per write on `<prefix>.command.<a>.<b>.<c>`, the group address taken
from the subject.

```sh
nats request knx.command.3.2.174 '{"value": 21.5, "dpt": "9.001"}'
# {"outcome": "accepted"}
```

The bridge checks every command against its own catalog before anything is
encoded, and answers `{"outcome": "rejected", "reason": "<reason>"}` on the
first check that fails:

| Reason         | Meaning                                                             |
| -------------- | ------------------------------------------------------------------- |
| `bad_payload`  | not a JSON object with `value` and `dpt`                            |
| `unknown_ga`   | the address is not in the catalog                                   |
| `not_writable` | the catalog entry is not `writable: true`                           |
| `dpt_mismatch` | the payload's `dpt` differs from the catalog's                      |
| `tunnel_down`  | the KNX tunnel is disconnected, the telegram would be dropped       |
| `dpt_encode`   | the value does not encode for the DPT (no truthy coercion to 1.xxx) |

- **Accepted means queued**, not on the bus. The confirmation is the bridge's
  own event on `<prefix>.<a>.<b>.<c>` with `source` `0.0.0`, published once the
  KNX/IP interface has confirmed the telegram.
- **No rules involved** — a command registers nothing with the read responder
  and touches neither the last-written cache nor the deadband. It shares only
  the telegram queue and `KNX_RATE_LIMIT`.
- **The switch is the NATS permission.** The bridge subscribes
  `<prefix>.command.*.*.*` on core NATS, without a queue group; without the
  subscribe permission no command arrives. A rule subject under
  `<prefix>.command.` is refused at load time like any subject under the prefix.
- **Three tokens everywhere.** Grant the requester publish on
  `<prefix>.command.*.*.*`, not `<prefix>.command.>`: a subject with another
  address shape, such as `knx.command.3.2`, then cannot be sent at all.
- **Keep the subject out of JetStream.** A stream that captures it answers the
  request with its publish ack before the bridge does, and replays nothing
  useful: a command sent while the bridge is down gets "no responders".
- **Tracing** — the command joins the trace in the request's headers.

Commands increment `knx_commands_total{outcome}` (`accepted` | `rejected`).

## JetStream expectations

The bridge publishes with `js.publish()` (synchronous ack, not fire-and-forget)
so a mid-flight pod crash does not lose a telegram. A JetStream stream covering
the subject must exist before the bridge starts — otherwise publishes fail
with `no stream matches subject` and the bridge logs loudly and retries.

Suggested stream config (create with the NATS CLI):

```sh
nats stream add KNX \
  --subjects 'knx.*.*.*' \
  --storage file \
  --retention limits \
  --max-age 7d \
  --duplicate-window 2m \
  --defaults
```

`knx.*.*.*` rather than `knx.>` keeps the command subject (five tokens) out of
the stream.
Retention and storage size depend on your consumer patterns.

## Metrics

Exposed on `http://<pod>:${METRICS_PORT}/metrics`:

- `knx_telegrams_received_total` — counter, every GroupValue Write/Response telegram seen on the bus (regardless of mapping coverage)
- `knx_telegrams_decoded_total{dpt}` — counter, telegrams successfully decoded by DPT (subset of received)
- `knx_telegrams_unmapped_total` — counter, telegrams whose group address has no mapping entry
- `knx_telegrams_published_total` — counter, payloads successfully ack'd by NATS JetStream
- `knx_publish_errors_total{reason}` — counter, reasons: `timeout`, `schema`, `no_stream`, `nak`, `queue_full`, `other`
- `knx_tunnel_connected` — gauge 0/1
- `nats_connected` — gauge 0/1
- `knx_writer_nats_connected` — gauge 0/1, the writer's own NATS connection
- `knx_last_telegram_received_timestamp` — gauge, Unix seconds — use for gap-detection alerts
- `knx_writes_total{subject,ga,outcome}` — counter, writer-path bus writes (`ok` | `error` | `suppressed`)
- `knx_write_errors_total{reason}` — counter, reasons: `bad_json`, `payload_path`, `dpt_encode`, `bus`
- `knx_write_duration_seconds` — histogram, NATS message receipt to bus `put()`
- `knx_commands_total{outcome}` — counter, write commands answered (`accepted` | `rejected`)

`GET /healthz` returns 200 when KNX tunnel, NATS client, and JetStream stream
are all reachable. No "silence-based" health gate — a quiet bus is not a
failure. Add a Prometheus alert on `knx_last_telegram_received_timestamp` for
that.

## Singleton

Run exactly one instance. Two bridges would open two tunnel sessions and
publish every telegram twice. Kubernetes users: `replicas: 1` with
`strategy: Recreate`.

## Network considerations

- `tunneling_tcp` / `tunneling_udp`: regular TCP/UDP to the gateway, no
  special networking needed.
- `routing`: uses KNX/IP multicast (`224.0.23.12:3671`). Most Kubernetes CNIs
  (Cilium, Calico, Flannel) drop multicast by default. Either configure the
  CNI to allow it or run the pod with `hostNetwork: true`. Multicast routes
  on the host must reach the KNX-IP subnet.

## License

GPL-2.0-or-later. See [LICENSE](LICENSE).

`xknxproject` (used by the `knxproj-to-yaml` tool) is GPL-2.0-only; combining
it with this project is fine under GPL-2.0-or-later.
