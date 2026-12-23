# MeshCore Transport Setup

Setting up and running the MEDRE MeshCore adapter against a real radio node.

Ready-made bridge configurations that pair this adapter with other transports
are in the [configuration examples](../examples/README.md).

Install MEDRE and this adapter in the same environment first — see
[Install](../README.md#install). The adapter's pinned MeshCore SDK installs
with it. For fake smoke, guided route creation, and alternative installation
sources, see the
[MEDRE Getting Started guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/getting-started.md).

Fake mode is the default and recommended path for all development and testing.
Real connectivity modes are opt-in for live validation only.

## Before you begin

### Prerequisites

| Requirement          | Details                                                                                                                      |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| MeshCore node        | A MeshCore companion radio node accessible via TCP, serial, or BLE                                                           |
| Python               | 3.11 or later                                                                                                                |
| Package install      | Install the adapter in the MEDRE environment (see [Install](../README.md#install)); its pinned MeshCore SDK installs with it |
| Network access (TCP) | Your machine can reach the node's IP address on port 4000                                                                    |
| Serial access        | USB cable connecting the node; user in `dialout` group on Linux                                                              |
| BLE access           | BLE-capable hardware and BlueZ on Linux (optional)                                                                           |

### Node Setup

#### TCP Connectivity (recommended for testing)

Most MeshCore nodes expose a TCP interface. The adapter defaults to port 4000,
the standard MeshCore companion port.

1. Power on the node and connect it to your network.
2. Find the node's IP address.
3. Verify TCP connectivity, **only while no other client is using that
   companion**. Some servers (including openHop virtual companions) evict the
   existing client when another client connects. Do not use these examples as
   recurring health checks for an active bridge.

```bash
nc -zv 192.168.1.100 4000
```

4. Optionally verify with the MeshCore SDK directly:

```python
import asyncio
from meshcore import MeshCore

async def check():
    mc = await MeshCore.create_tcp("192.168.1.100", 4000)
    if mc is None:
        print("ERROR: create_tcp returned None (appstart failed)")
        return
    print("Connected: create_* returned a client")
    # self_info is populated after appstart(); availability depends on SDK version
    await mc.disconnect()

asyncio.run(check())
```

**Note:** `create_tcp` can return `None` if the transport connects but `appstart()` fails. Always check for `None`.

#### openHop virtual companions

openHop Repeater can expose a standard MeshCore companion over TCP. Use the
existing MeshCore adapter; a separate openHop transport is not needed.

- Create a dedicated virtual companion identity in openHop, with the desired
  channels and a distinct TCP listener. Keep its signing key in openHop.
- Use a private network or loopback when both processes share a network
  namespace. The companion protocol is not protected by dashboard API
  authentication. Do not expose it to the public internet.
- Explicitly set the companion port (for example 5001), not the dashboard or
  radio modem port. Choose a tested idle timeout appropriate for a persistent
  bridge. Disable idle expiration for a dedicated private endpoint if desired.
- Only one TCP client can own that companion. Give phones and test observers
  separate identities; do not probe the bridge's active listener.
- Use a separate Meshtastic radio/endpoint if bridging to Meshtastic. Do not
  open or reconfigure the radio that openHop owns.

Example adapter instance (inside the bridge YAML):

```yaml
adapters:
  meshcore:
    openhop:
      enabled: true
      connection_type: tcp
      host: 127.0.0.1
      port: 5001
      origin_label: MeshCore
```

Validate with `medre config check --config PATH` and
`medre routes plan --config PATH` before starting. Use an isolated test channel
and one-way route first. Startup readiness or native command acceptance is not
proof of recipient delivery; test both directions using independent peers.
Check queued-message draining after reconnect before relying on offline
continuity.

#### Serial Connectivity

```bash
# Find the serial port
ls /dev/ttyUSB* /dev/ttyACM*

# Ensure serial port access
sudo usermod -aG dialout $USER
# Log out and back in
```

The default baud rate is 115200; override it with `serial_baudrate` when the
board requires a different rate.

#### BLE Connectivity

BLE connects to a MeshCore node over Bluetooth Low Energy. This mode is useful
when the node is not on a shared network and no USB cable is available.

##### Requirements

| Requirement       | Details                                                                        |
| ----------------- | ------------------------------------------------------------------------------ |
| Bluetooth adapter | BLE-capable hardware (most built-in laptop adapters work)                      |
| BlueZ             | Linux Bluetooth stack. Verify with `bluetoothctl --version`                    |
| `bleak`           | Python BLE library. Installed automatically with `meshcore`                    |
| Permissions       | User must be in the `bluetooth` group, or run with capabilities for BLE access |

```bash
# Verify BlueZ is running
bluetoothctl --version

# Ensure BLE access permissions
sudo usermod -aG bluetooth $USER
# Log out and back in for group changes to take effect

# The adapter distribution installs the pinned meshcore SDK (includes bleak)
```

##### Pair the device first

The MeshCore node must be paired with your host before MEDRE tries to connect.
Unpaired BLE connections will fail or behave unpredictably.

```bash
bluetoothctl
[bluetoothctl] scan on
# Find your MeshCore node in the scan results and note its MAC address
[bluetoothctl] pair AA:BB:CC:DD:EE:FF
[bluetoothctl] trust AA:BB:CC:DD:EE:FF
[bluetoothctl] scan off
[bluetoothctl] exit
```

##### Firmware Compatibility

The adapter distribution pins its MeshCore SDK directly in its package
metadata; the installed adapter's declared pin is the version authority.
Verify the installed SDK surface in the environment containing MEDRE:

```bash
# Activated deployment project:
python -c "import meshcore; print(meshcore.__all__)"
# Persistent uv tool (POSIX):
"$(uv tool dir)/medre/bin/python" -c "import meshcore; print(meshcore.__all__)"
```

For the equivalent Windows PowerShell invocation see the
[MEDRE installation guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/install.md#run-adapter-sdk-tools-in-the-same-environment).
The SDK should expose `MeshCore`, `BLEConnection`, `SerialConnection`,
`TCPConnection`, `ConnectionManager`, `EventType` and `BinaryReqType`. Run
the optional TCP connectivity probe above with the same interpreter.

## Set up

Install the adapter:

```bash
medre adapters install meshcore
```

Create a private `connections.yaml` with one real TCP instance. The guided
native draft prompts for the connection type and node host offline — no SDK,
account, or device is contacted — and writes the file:

```bash
medre config native --transport meshcore --adapter-id meshcore-alpha --output connections.yaml
```

The equivalent document, saved by hand if preferred:

```yaml
adapters:
  meshcore:
    meshcore-alpha:
      connection_type: tcp
      host: 192.168.1.100
routes: {}
```

The default TCP port is shown in [Options](#options). For BLE, answer `ble`
in the prompts (or set `connection_type: ble` in YAML) and provide the
`ble_address` MAC recorded during pairing (either in YAML or through the
environment override below).

A bridge pairs this instance with one other enabled adapter instance, so the
draft needs a second one before routes can be built. For a provider that
declares a native draft (the list is in the
[guided
configuration guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/guided-configuration.md)),
install it with `medre adapters install PROVIDER` and extend the draft to a
new file holding both instances:

```bash
medre config native --transport PROVIDER --adapter-id NEW_ID --config connections.yaml --output connections-next.yaml
```

`PROVIDER` and `NEW_ID` stand for the second transport and its instance ID
from that provider's setup guide. For a provider without a native draft, or
when the file is maintained by hand, add the second provider's connection
block to the same private file instead. Verify points `medre config bridge`
at the file holding both instances: `connections-next.yaml` after the guided
extension, `connections.yaml` when the block was added by hand.
For complete bridge templates pairing MeshCore with Meshtastic, Bitchat,
LXMF, Matrix, SimpleX Chat, Chatmail, and XMPP, see
[examples/README.md](../examples/README.md).

### Environment Overrides

```bash
export MEDRE_ADAPTER__MESHCORE_ALPHA__TRANSPORT=meshcore
export MEDRE_ADAPTER__MESHCORE_ALPHA__CONNECTION_TYPE=ble
export MEDRE_ADAPTER__MESHCORE_ALPHA__BLE_ADDRESS=AA:BB:CC:DD:EE:FF
# Optional: BLE pairing PIN for programmatic pairing
# export MEDRE_ADAPTER__MESHCORE_ALPHA__BLE_PIN=123456
```

`MEDRE_MESHCORE_*` runtime config variables are unsupported. Use
`MEDRE_ADAPTER__<TOKEN>__<FIELD>` instead; see the
[MEDRE configuration
guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/configuration.md#environment-variable-overrides)
for the complete override contract.

## Verify

Pair the saved MeshCore instance with the other adapter and write the routed
configuration to a new file (guided configuration walks this prompt by
prompt):

```bash
medre config bridge --config connections-next.yaml --output bridge.yaml
```

Then check, plan, and run the routed configuration:

```bash
medre config check --config bridge.yaml
medre routes plan --config bridge.yaml
medre run --config bridge.yaml
```

A healthy start logs `MeshCoreAdapter meshcore-alpha started (mode=tcp)` and
health settles at `healthy`. Configurations missing the fields required for
their connection type are rejected at load — see
[Configuration Validation](#configuration-validation).

### Health States

| State      | Meaning                                         |
| ---------- | ----------------------------------------------- |
| `unknown`  | Adapter has not started, or has been stopped    |
| `healthy`  | Adapter started and the session is connected    |
| `degraded` | Adapter started but the session is disconnected |

After an unexpected disconnect the adapter reports `degraded` for as long as
the session's recovery loop is reconnecting with exponential backoff; when the
radio connects again, health returns to `healthy`. `reconnecting` and
`reconnect_attempts` are session diagnostics (exposed through adapter
diagnostics), not health states, and this adapter never reports `failed`.

## Options

| Key                             | Default  | What it changes                                                                                   | When to touch it                                            |
| ------------------------------- | -------- | ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| `port`                          | `4000`   | TCP port of the node interface                                                                    | Non-default node port                                       |
| `serial_port`                   | unset    | Serial device path (required for `serial`)                                                        | Serial connections                                          |
| `serial_baudrate`               | `115200` | Baud rate for serial connections                                                                  | Boards that do not accept 115200                            |
| `ble_address`                   | unset    | BLE MAC address (required for `ble`)                                                              | BLE connections                                             |
| `ble_pin`                       | unset    | BLE pairing PIN for programmatic pairing; sensitive                                               | Headless hosts where `bluetoothctl` pairing is not feasible |
| `identity`                      | unset    | MeshCore node identity string (e.g. a node name)                                                  | When the node distinguishes identities                      |
| `pubkey`                        | unset    | Expected node public key as a hex string; validated, not yet enforced as a pin                    | Recording the expected companion node key                   |
| `node_config`                   | empty    | Opaque node-specific settings; secret keys are rejected                                           | Node-specific tuning only                                   |
| `default_channel`               | `0`      | Channel used for outbound channel messages                                                        | Routing on a non-zero channel                               |
| `message_delay_seconds`         | `0.5`    | Minimum spacing between outbound messages                                                         | Congested networks                                          |
| `max_text_bytes`                | `160`    | UTF-8 byte budget for rendered outbound text; firmware prefix overhead reduces group text further | Longer payloads                                             |
| `max_text_parts`                | `1`      | Number of text parts a rendered message may use (opt in 2–128)                                    | Multi-part delivery                                         |
| `max_pending_ingress_callbacks` | `100`    | Bound on inbound publication tasks staged from the SDK callback before producer pressure          | Sustained ingress bursts; default is provisional            |
| `origin_label`                  | empty    | Prefix identifying this origin on the other side                                                  | Labeling in mixed bridges                                   |
| `relay_prefix`                  | unset    | Custom rendering template for relayed text                                                        | Custom presentation                                         |

With `relay_prefix` unset (the default), outbound text composes source-aware
attribution: `[{origin_code}] {sender5}/{origin_label}: ` for known
cross-transport origins (omitting `/{origin_label}` when no origin label
resolved) and `{sender_short}: ` for same-transport or unknown origins. An
explicit empty string (`""`) disables attribution; any other string is a
strict custom template, and the rendered prefix counts toward
`max_text_bytes`.

### Configuration Validation

`MeshCoreConfig.validate()` enforces:

| Connection type | Required fields             |
| --------------- | --------------------------- |
| `fake`          | `adapter_id` only           |
| `tcp`           | `adapter_id`, `host`        |
| `serial`        | `adapter_id`, `serial_port` |
| `ble`           | `adapter_id`, `ble_address` |

Additional rules:

- `ble_pin` (if provided) must be a non-empty string. Sensitive — never
  exposed in diagnostics.
- `identity` (if provided) must be a non-empty string.
- `pubkey` (if provided) must be a non-empty hex string.
- `node_config` must not contain keys named `private_key`, `secret`, or `password`.
- `message_delay_seconds` must be finite and >= 0.
- `default_channel` must be >= 0.
- `serial_baudrate` must be an integer > 0.
- `max_text_bytes` must be an integer >= 0 (`bool` rejected).
- `max_text_parts` must be an integer from 1 through 128.
- `max_pending_ingress_callbacks` must be a positive integer (`bool` rejected).
- `relay_prefix` must be `None` or a string (`bool` rejected).

## Troubleshooting

A healthy adapter proves only local node acceptance, never mesh delivery or
RF confirmation; see [Known Limitations](#known-limitations).

### `le-connection-abort-by-local` on every connection attempt

This is the most common BLE issue on Linux. It means BlueZ has a stale
connection entry for the device address. MEDRE handles this automatically on
reconnect, but if you hit it on a fresh start:

```bash
# Force-disconnect the device in BlueZ
bluetoothctl disconnect AA:BB:CC:DD:EE:FF

# Remove and re-pair if disconnect alone is not enough
bluetoothctl remove AA:BB:CC:DD:EE:FF
bluetoothctl scan on
bluetoothctl pair AA:BB:CC:DD:EE:FF
bluetoothctl trust AA:BB:CC:DD:EE:FF
```

Then restart MEDRE.

### Connection works but drops after a few minutes

BLE connections are sensitive to distance and interference. Try these steps:

1. Move closer to the MeshCore node. BLE range is typically 10 to 30 meters
   depending on antenna and environment.
2. Power cycle the node. Some BLE firmware accumulates state that a simple
   disconnect does not clear.
3. Check for 2.4 GHz interference (WiFi, microwaves, USB 3.0 devices).
4. If the problem persists, switch to TCP or serial. BLE is the least reliable
   transport mode and should only be used when wired or network connectivity is
   not available.

### `bleak` import error

The pinned `meshcore` SDK depends on `bleak`; it installs with the adapter
distribution. Check the interpreter in the
[MEDRE environment](https://github.com/jeremiah-k/medre/blob/main/docs/ops/install.md#run-adapter-sdk-tools-in-the-same-environment)
first. If the import fails there, check whether the adapter and its native SDK
are installed correctly; an unrelated shell interpreter proves nothing.

### `bluetoothctl scan on` does not show the node

1. Confirm the node is powered on and in BLE advertising mode.
2. Check that your Bluetooth adapter is not blocked:

```bash
rfkill list bluetooth
# If blocked:
sudo rfkill unblock bluetooth
```

3. Restart the Bluetooth service:

```bash
sudo systemctl restart bluetooth
```

### Known Limitations

1. **No Docker setup for MeshCore.** No containerized MeshCore node for Docker SDK-boundary tests.
2. **BLE is the least reliable transport.** Connection quality depends heavily on distance, interference, and BlueZ behavior. Prefer TCP or serial for stable deployments. See BLE troubleshooting above.
3. **Fire-and-forget delivery.** `sent` means local node acceptance. No remote receipt confirmation.
4. **Auto-reconnect keeps trying until stopped.** After an unexpected disconnect, the session retries with exponential backoff and ±25 % jitter: 1 s → 30 s cap for TCP and serial, 10 s → 300 s cap for BLE. There is no attempt ceiling; recovery continues until the radio connects or the adapter is stopped. Each individual connection attempt is bounded (15 s TCP/serial, 45 s BLE including BlueZ cleanup and discovery).
5. **Channel sender names are unverified claims.** MeshCore channel packets carry the sender's name in the firmware-formatted text, not as an authenticated field. For senders present in the node's contact store, the adapter resolves the advertised contact name and projects it into sender labels (marking channel-sourced names `(unverified)`); unknown senders fall back to the raw public-key prefix.
6. **message_delay_seconds is enforced.** Outbound sends are serialized with a lock and spaced by the configured delay.

## Reference

- BLE session handling, connection mode construction, manual adapter wiring,
  startup and shutdown sequences, and outbound delivery paths:
  [transport internals](dev/transport-internals.md)
- [Guided
  configuration](https://github.com/jeremiah-k/medre/blob/main/docs/ops/guided-configuration.md)
  — the route builder used to connect two adapters

### See Also

- [Live validation](dev/live-validation.md) — live smoke test procedures
- [Diagnostics and
  evidence](https://github.com/jeremiah-k/medre/blob/main/docs/ops/diagnostics-and-evidence.md)
  — evidence provenance and bundle collection
- [Recovery and
  replay](https://github.com/jeremiah-k/medre/blob/main/docs/ops/recovery-and-replay.md)
  — crash recovery and replay
