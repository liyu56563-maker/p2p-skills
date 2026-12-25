---
name: frontend-p2p-multiplayer
description: >-
  Pure, game-agnostic zero-backend P2P multiplayer networking skill for ANY
  fast-paced browser game (action, arcade, racing, shooters, fighters, sports,
  real-time duels) working reliably in mainland China and globally across Wi-Fi
  and 4G/5G NAT 4 without overseas CDNs. Focuses strictly on making real-time
  multiplayer networking work cleanly: signaling, WebRTC unordered UDP
  DataChannel, domestic WSS auto-relay fallback, reconnect grace, RTT phase
  compensation, high-refresh interpolation, ownership handoff, and motion
  continuity regression tests.
---

# Universal Fast-Paced Frontend P2P Netcode

This skill is **strictly a multiplayer networking layer**—it is completely game-agnostic and does not prescribe gameplay mechanics, rendering style, or UI. Use it whenever a static HTML/JS real-time game needs reliable, low-latency 2-player (or small-room) P2P networking with **zero self-hosted backend** and **zero overseas CDN dependencies** (works in mainland China and globally, across Wi-Fi and 4G/5G Symmetric NAT 4).

## 1. Zero-Dependency Dual-Transport Architecture

Never rely on overseas CDNs (`unpkg.com`, `jsdelivr`), overseas signaling (`0.peerjs.com`), or Google-only STUN servers when mainland China compatibility matters. Embed the self-contained transport in [references/netcode-transport.js](./references/netcode-transport.js):

1. **Signaling & Fallback Relay (`MiniMqttClient`)**:
   - Built-in MQTT 3.1.1 over native browser `WebSocket(url, 'mqtt')`.
   - Connects to `wss://broker-cn.emqx.io:8084/mqtt` first, falling back to `wss://broker.emqx.io:8084/mqtt`.
   - Maps a 6-digit room code to isolated inbox topics (`<prefix>/<room>/h` and `<prefix>/<room>/g`) fenced by per-session random IDs (`sid`).
   - Performs a brief **`300ms` room-collision probe** before opening a host room so random 6-digit codes never collide on a shared public broker.
2. **WebRTC Unordered UDP First (`RTCPeerConnection`)**:
   - Uses domestic + Anycast STUN servers (`stun:stun.qq.com:3478`, `stun:stun.miwifi.com:3478`, `stun:stun.chat.bilibili.com:3478`, `stun:stun.douyucdn.cn:18000`, `stun:stun.cloudflare.com:3478`).
   - Creates a true UDP-like DataChannel with **head-of-line blocking disabled**:
     ```js
     pc.createDataChannel('game', { ordered: false, maxRetransmits: 0 });
     ```
3. **Automatic NAT-4 Fallback & Seamless Hot-Upgrade**:
   - After signaling handshake (`join` → `welcome`), wait `2200ms` for WebRTC UDP to open.
   - If `dc.onopen` fires: enter **`p2p`** transport (`60Hz` budget).
   - If Symmetric NAT (NAT 4) blocks hole-punching: activate **`relay`** transport over the already-open domestic WSS channel (`30Hz` steady-state + immediate event flush). Keep WebRTC negotiating in the background—if `dc.onopen` fires later, hot-upgrade to `p2p`.
   - **Transport Switch Transition Guard**: On any `relay <-> p2p` switch, immediately reset `smoothedRtt`, fire two rapid probe pings (`0ms` & `150ms`), and blend presentation over `~150ms` so sudden RTT drops/spikes never cause entity teleporting.
4. **Mobile Background Reconnect Grace**:
   - Treat `7.5s` packet silence as a **transient `reconnecting` pause** (freeze simulation clock, notify UI) for up to `25s` so mobile app switches / incoming calls do not destroy the match.
   - Trigger hard `disconnected` only after `25s` unrecovered silence or explicit `bye` (`pagehide`).

## 2. Choose an Authority Model (Game-Agnostic)

Pick the model that matches your game's interaction topology (full implementations in [references/sync-patterns.md](./references/sync-patterns.md)):

| Interaction Topology | Recommended Authority Model | Key Mechanism |
| :--- | :--- | :--- |
| **Shared-space / simultaneous collisions** (shooters, brawlers, racers, tag) | **Host-Authoritative + Client Prediction** | Host runs `60Hz` authoritative simulation and broadcasts full snapshots (`seq`, `roundId`, authoritative counters). Guest renders own actor at `0ms` local latency, predicts remote entities via `rxTime + halfRtt`, and runs local pre-feedback with `~190ms` deduplication. |
| **Separable spatial zones or passable dynamic objects** (court sports, paddle/ball games, throw/catch duels) | **Dynamic Ownership Handoff** (`owner` + `epoch`) | Whichever peer owns the active object's zone simulates it locally at `60Hz` (**0ms hit latency, zero pass-through**). Transfers ownership 0-RTT one-way across a hysteresis band; resolves contested boundary touches via Claim-on-Interact with deterministic Host tie-breaking. |
| **Deterministic 2P input-only simulations** (fighters, strict arcade frames) | **Input-Sync / Rollback** | Exchange compact timestamped input bitmasks per tick; predict remote input as held, roll back and re-simulate on mismatch. |

## 3. Universal Packet & Motion-Continuity Rules

Apply these rules regardless of genre to eliminate pass-through, hitching, and display jitter:

1. **Normalized Coordinate Space (`0..1`)**: Always run physics in a fixed logical coordinate space and transmit normalized positions/velocities (`x/W, y/H, vx/W, vy/H`, rounded to 4 decimals). For mirrored head-to-head viewpoints, apply a 180° transform `(1 - nx, 1 - ny)` and `(-vx, -vy)` at the network boundary.
2. **UDP Drop & Reorder Safety**:
   - Guard continuous streams (`state`, `input`) with strictly increasing `seq`; drop any packet where `seq <= lastRxSeq`.
   - Embed full authoritative match headers (`phase`, `roundId`, scores/counters, winner) in every snapshot so dropped event packets self-heal on the next tick.
   - Send discrete critical transitions (`handoff`, `claim`, `ready`, `rematch`, `score_commit`) as a **3-packet burst** (`0ms`, `70ms`, `140ms`) with deduplication ID (`bid`).
3. **No Coast-Braking or Presentation Freeze on Handoff**: Never brake a transitioning entity to a crawl (e.g. `12%` speed) or hard-pin presentation to `oldPos`. Use **half-RTT catch-up + bounded gentle speed scaling (`0.85×–1.15×`)** so timing error converges invisibly.
4. **No Boundary "Invisible Wall"**: Never clamp only the crossing axis at an authority boundary while letting perpendicular axes drift. Use **visual-only cross-boundary pre-simulation** (keep authoritative ownership unchanged until `handoff` arrives, then gently blend-align) or **proportional time-scale dilation within `~50ms` of crossing**.
5. **Receive-Timestamp (`rxTime`) Phase Compensation + High-Refresh Render Interpolation**:
   - Stamp `rxTime = performance.now()` directly inside the packet receive handler (`read()` / `onmessage`), and advance remote entities in `loop(now)` strictly by `(now - rxTime)` (eliminates `±16.7ms` phase jump).
   - Interpolate rendered positions across the fixed-timestep remainder (`alpha = accumulator / FIXED_DT`) so `90Hz / 120Hz / 144Hz` displays render without micro-stutter.
6. **Velocity-Carrying Remote Actors & Contact Clipping**: Send remote actor velocity `(vx, vy)` alongside position (`[x, y, vx, vy]`). Interpolate across a `20–35ms` micro-buffer with short extrapolation (`<= 25ms`) near collisions, and enforce geometric **contact clipping** instead of abruptly disabling smoothing (`blend = 0`).
7. **Synchronized Match Start**: Never start active physics on `t = 0` of transport open. Exchange `ready` and run a brief synchronized countdown (`~1.2–1.5s`) before enabling live inputs.
8. **`file://` Sharing Guard**: When `location.protocol === 'file:'`, sharing a `?room=` link fails across devices—copy the bare 6-digit room code instead.

## 4. Integration Checklist

1. **Copy Transport**: Embed `MiniMqttClient` and `DualTransportNetworkManager` from [references/netcode-transport.js](./references/netcode-transport.js) directly into your bundle (no external CDN script tags).
2. **Wire Callbacks**: Bind `onStatus`, `onRoomReady`, `onConnected`, `onTransportChange`, `onReconnecting`, `onReconnected`, `onGameMessage`, `onPing`, `onDisconnected`, and `onError`.
3. **Implement Sync Pattern**: Select the matching pattern from [references/sync-patterns.md](./references/sync-patterns.md), wire `rxTime` stamping, `accumulator / FIXED_DT` render interpolation, adaptive send rates (`60Hz` on `p2p`, `30Hz` + event bypass on `relay`), and local pre-feedback deduplication.

## 5. Verification Steps

1. **Zero-CDN & Syntax Check**: Run `node --check` on the JS and confirm zero overseas CDN dependencies (`unpkg.com`, `jsdelivr`, `0.peerjs.com`) remain.
2. **Motion Continuity Regression Suite (`tests/`)**: Under simulated `40–120ms` RTT + `±15ms` jitter + packet drop/reorder at both `60Hz` and `120Hz`, assert hard budgets on:
   - `overlap` (pass-through / penetration)
   - `reverseUnits` (backward snap)
   - `maxConsecutiveStallFrames` (coast-braking / freezing)
   - `boundaryDwellMs` (authority-boundary invisible wall)
   - `maxSingleFrameJump` (phase jump / hard snap)
3. **Broker Reachability**: Verify `wss://broker-cn.emqx.io:8084/mqtt` returns MQTT `CONNACK` (`0x20 0x02 0x00 0x00`).
4. **Live 2-Tab End-to-End Test**: Open Host and Guest tabs, verify room creation + join completes within `<= 5s`, both enter active sync (`P2P 直连` or `国内加速`), live `ms` RTT updates on both sides, and state sync runs with zero console errors.
