---
name: frontend-p2p-multiplayer
description: >-
  Pure, game-agnostic zero-backend P2P multiplayer networking skill for ANY
  fast-paced browser game (action, arcade, racing, shooters, fighters, sports,
  real-time duels) working reliably in mainland China and globally across Wi-Fi
  and 4G/5G NAT 4 without overseas CDNs. Focuses strictly on making real-time
  multiplayer networking work cleanly: signaling, WebRTC unordered UDP
  DataChannel, domestic WSS auto-relay fallback, true reconnect recovery,
  backpressure drop guards, RTT phase compensation, high-refresh interpolation,
  ownership handoff, and motion continuity regression tests.
---

# Universal Fast-Paced Frontend P2P Netcode (v2.0)

This skill is **strictly a multiplayer networking layer**—it is completely game-agnostic and does not prescribe gameplay mechanics, rendering style, or UI. Use it whenever a static HTML/JS real-time game needs reliable, low-latency 2-player P2P networking with **zero self-hosted backend** and **zero overseas CDN dependencies** (works in mainland China and globally, across Wi-Fi and 4G/5G Symmetric NAT 4).

## 1. Zero-Dependency Dual-Transport Architecture

Never rely on overseas CDNs (`unpkg.com`, `jsdelivr`), overseas signaling (`0.peerjs.com`), or Google-only STUN servers when mainland China compatibility matters. Embed the hardened self-contained transport in [references/netcode-transport.js](./references/netcode-transport.js):

1. **Hardened Signaling & Fallback Relay (`MiniMqttClient`)**:
   - Built-in MQTT 3.1.1 over native `WebSocket(url, 'mqtt')` with `Blob` fallback, strict varint & `256KB` RX buffer guards, and compact buffer slicing (zero memory retention).
   - Connects to `wss://broker-cn.emqx.io:8084/mqtt` first, falling back to `wss://broker.emqx.io:8084/mqtt`.
   - **Always set a unique `APP_ID` and `PROTO_VER`** in config so different games never collide on public broker topics (`p2pnet/v2/<APP_ID>/<room>/h|g`) and stale browser caches are rejected cleanly (`ver_mismatch`).
   - Waits for MQTT `SUBACK` before publishing first handshake/probe packets; unsubscribes (`0xA2`) immediately after the `300ms` room-collision probe so hosts never echo their own traffic.
   - Uses `15s` KeepAlive + `10s` `PINGREQ`/`PINGRESP` dead-link detection and **true exponential-backoff MQTT auto-reconnect** (`reconnectMqttWithBackoff`) so mobile disconnects actually recover.
2. **WebRTC Unordered UDP First (`RTCPeerConnection`)**:
   - Uses 3 fast domestic + Anycast STUN servers (`stun:stun.qq.com:3478`, `stun:stun.miwifi.com:3478`, `stun:stun.cloudflare.com:3478`) to keep ICE gathering snappy.
   - Creates a true UDP-like DataChannel with **head-of-line blocking disabled**:
     ```js
     pc.createDataChannel('game', { ordered: false, maxRetransmits: 0 });
     ```
   - Retransmits SDP `offer` on duplicate `join`, fences `offer`/`answer`/`ice` by `rtcGen`, and handles ICE `disconnected` (mobile Wi-Fi ↔ 5G roaming) via `pc.restartIce()` + `2.5s` automatic fallback to `relay`.
3. **Automatic NAT-4 Fallback, Backpressure Guard & Hot-Upgrade**:
   - Wait `2200ms` after `join` → `welcome` for WebRTC UDP; if blocked by NAT 4, activate domestic WSS `relay` (`30Hz` + critical bypass) and hot-upgrade back to `p2p` (`60Hz`) if `dc.onopen` fires later.
   - **Backpressure Drop Guard**: Non-critical snapshots are skipped whenever `dc.bufferedAmount > 16KB` or `ws.bufferedAmount > 32KB`, preventing TCP/SCTP bufferbloat under packet loss.
   - **Transport Switch Guard**: On any `relay <-> p2p` switch, immediately reset `smoothedPing`, fire rapid double probe pings (`0ms` & `150ms`), and blend presentation over `~150ms`.
4. **Mobile Lifecycle & Zero-Leak Cleanup**:
   - Listens to `visibilitychange`: notifies peer (`peer_paused`/`peer_resumed`), pauses watchdog while hidden, triggers immediate MQTT reconnect on return, and preserves a `7.5s` pause / `25s` hard-disconnect grace window.
   - Sends `bye` over both `dc` and `mqtt`; tracks all one-shot timers by `mySid`; detaches all global listeners in `destroy()`.
   - Uses `globalThis` (no hard `window` dependency) so the transport can run in Web Workers or Node headless tests, and includes an optional `sim` network impairment conditioner (`rttMs`, `jitterMs`, `dropRate`, `reorderRate`, `blockWebRtc`).

## 2. Choose an Authority Model (Game-Agnostic)

Pick the model that matches your game's interaction topology (full implementations in [references/sync-patterns.md](./references/sync-patterns.md)):

| Interaction Topology | Recommended Authority Model | Key Mechanism |
| :--- | :--- | :--- |
| **Shared-space / simultaneous collisions** (shooters, brawlers, racers, tag) | **Host-Authoritative + Client Prediction** | Host runs `60Hz` authoritative simulation and broadcasts full snapshots (`seq`, `roundId`, authoritative counters). Guest renders own actor at `0ms` local latency, predicts remote entities via `rxTime + halfRtt`, and runs local pre-feedback with `~190ms` deduplication. |
| **Separable spatial zones or passable dynamic objects** (court sports, paddle/ball games, throw/catch duels) | **Dynamic Ownership Handoff** (`owner` + `epoch`) | Whichever peer owns the active object's zone simulates it locally at `60Hz` (**0ms hit latency, zero pass-through**). Transfers ownership 0-RTT one-way across a hysteresis band with `300ms` triple-drop retry guard; resolves contested boundary touches via Claim-on-Interact with deterministic Host tie-breaking. |
| **Deterministic 2P input-only simulations** (fighters, strict arcade frames) | **Input-Sync / Rollback** | Exchange compact timestamped input bitmasks per tick (with 3–5 frame input redundancy); predict remote input as held, roll back via state ring buffer on mismatch, and verify with periodic frame checksums. |

## 3. Universal Packet & Motion-Continuity Rules

Apply these rules regardless of genre to eliminate pass-through, hitching, and display jitter:

1. **Normalized Coordinate Space (`0..1`) & Finite Guard**: Run physics in a fixed logical coordinate space, transmit normalized vectors rounded to 4 decimals, and validate every incoming array with `sanitizeFiniteVec()` so `NaN`/`Infinity` never poisons physics.
2. **UDP Drop & Reorder Safety**:
   - Guard continuous streams with strictly increasing `seq`; drop `seq <= lastRxSeq`.
   - Embed full authoritative match headers (`phase`, `roundId`, scores/counters, winner) in every snapshot so dropped event packets self-heal on the next tick.
   - Send discrete critical transitions (`handoff`, `claim`, `ready`, `rematch`) via `sendBurst()` (`0 / 70 / 140ms`) deduplicated with a **FIFO window** (never bulk-clearing `seenBursts`).
3. **No Coast-Braking or Presentation Freeze on Handoff**: Never brake a transitioning entity to a crawl or hard-pin presentation to `oldPos`. Use **half-RTT catch-up + bounded gentle speed scaling (`0.85×–1.15×`)**.
4. **No Boundary "Invisible Wall"**: Never clamp only the crossing axis at an authority boundary while letting perpendicular axes drift. Use **visual-only cross-boundary pre-simulation** or **proportional time-scale dilation within `~50ms` of crossing**.
5. **Receive-Timestamp (`rxTime`) Phase Compensation + High-Refresh Render Interpolation**:
   - Stamp `rxTime = performance.now()` inside packet arrival and extrapolate strictly by `(now - rxTime)` (eliminates `±16.7ms` phase jump).
   - Interpolate rendered positions across `alpha = accumulator / FIXED_DT` (modulo-clamping `accumulator` on step-cap overflow) so `90Hz / 120Hz / 144Hz` displays render without micro-stutter.
6. **Velocity-Carrying Remote Actors & Contact Clipping**: Send `[nx, ny, nvx, nvy]`, interpolate across a `20–35ms` micro-buffer with short extrapolation (`<= 25ms`), and enforce bounds-clamped **geometric contact clipping** instead of `blend = 0`.
7. **Synchronized Match Start & `file://` Guard**: Exchange `ready` + `~1.2–1.5s` countdown before enabling live physics; on `location.protocol === 'file:'`, copy the bare 6-digit room code instead of a `?room=` link.

## 4. Integration Checklist

1. **Copy Transport**: Embed `MiniMqttClient`, `DualTransportNetworkManager`, and `sanitizeFiniteVec` from [references/netcode-transport.js](./references/netcode-transport.js) with a unique `APP_ID` and `PROTO_VER`.
2. **Wire Callbacks**: Bind `onStatus`, `onRoomReady`, `onConnected`, `onTransportChange`, `onReconnecting`, `onReconnected`, `onGameMessage`, `onPing`, `onDisconnected`, and `onError`.
3. **Implement Sync Pattern**: Select the matching pattern from [references/sync-patterns.md](./references/sync-patterns.md), wire `rxTime` stamping, `accumulator / FIXED_DT` interpolation, adaptive send rates (`60Hz` on `p2p`, `30Hz` + critical bypass on `relay`), and local pre-feedback deduplication.

## 5. Verification Steps

1. **Zero-CDN & Syntax Check**: Run `node --input-type=module --check < netcode-transport.js` and confirm zero overseas CDN dependencies (`unpkg.com`, `jsdelivr`, `0.peerjs.com`).
2. **Motion Continuity & Transport Regression Suite (`tests/`)**: Run deterministic headless tests at both `60Hz` and `120Hz` (plus `sim: { rttMs: 80, jitterMs: 15, dropRate: 0.05, blockWebRtc: true }` to verify NAT-4 relay) asserting all 5 metrics:
   - `overlap <= 2`
   - `reverseUnits <= 6`
   - `maxConsecutiveStallFrames <= 2`
   - `maxBoundaryDwellMs <= 35` (per crossing)
   - Refresh-rate-accurate single-frame jump (`dist <= speedRef * dt * 1.45 + 6`)
3. **Broker Reachability**: Verify `wss://broker-cn.emqx.io:8084/mqtt` returns MQTT `CONNACK` (`0x20 0x02 0x00 0x00`).
4. **Live 2-Tab End-to-End Test**: Open Host and Guest tabs, verify room creation + join completes within `<= 5s`, both enter active sync (`P2P 直连` or `国内加速`), live `ms` RTT updates on both sides, and state sync runs with zero console errors.
