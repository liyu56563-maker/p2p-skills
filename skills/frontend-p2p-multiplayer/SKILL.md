---
name: frontend-p2p-multiplayer
description: >-
  Build zero-backend, pure-frontend real-time 2-player web multiplayer networking
  that works reliably in mainland China and globally across Wi-Fi and 4G/5G NAT 4
  without overseas CDNs. Use when building browser P2P games (e.g. Air Hockey,
  Pong, tennis, arcade duels, tabletop/board games) or adding room-code
  multiplayer, WebRTC unordered DataChannel sync, domestic WSS relay fallback,
  RTT extrapolation, or dynamic ownership handoff to a static HTML/JS app.
---

# Frontend P2P Multiplayer (China-Ready Dual-Transport Netcode)

Use this skill to add **zero-backend, pure-frontend real-time multiplayer** to static HTML5/Canvas/JS web games. It avoids overseas CDN and signaling failures (such as `unpkg.com`, `0.peerjs.com`, and blocked Google STUN) and survives carrier Symmetric NAT (NAT 4) via automatic domestic WSS relay fallback.

## Core Architecture Decisions

### 1. Zero-Dependency Dual-Transport Layer
Do **not** depend on external PeerJS CDNs or Google-only STUN servers when mainland China network compatibility is needed. Instead, bundle the self-contained client in [references/netcode-transport.js](./references/netcode-transport.js):

- **Signaling & Relay Brokers**: Built-in MQTT 3.1.1 over native browser `WebSocket(url, 'mqtt')`, connecting to `wss://broker-cn.emqx.io:8084/mqtt` first with automatic fallback to `wss://broker.emqx.io:8084/mqtt`.
- **Room Topics**: Map a 6-digit numeric room code to two isolated topics (`<prefix>/<room>/h` for Host inbox, `<prefix>/<room>/g` for Guest inbox) and tag every packet with a random session ID (`sid`) to reject stale sessions.
- **Native WebRTC Unordered UDP First**: Negotiate `RTCPeerConnection` using domestic + Anycast STUN servers (`stun:stun.qq.com:3478`, `stun:stun.miwifi.com:3478`, `stun:stun.chat.bilibili.com:3478`, `stun:stun.douyucdn.cn:18000`, `stun:stun.cloudflare.com:3478`) and create an unreliable, unordered DataChannel:
  ```js
  pc.createDataChannel('game', { ordered: false, maxRetransmits: 0 });
  ```
- **Automatic NAT-4 Fallback & Live Hot-Upgrade**: Wait `2200ms` after handshake (`join` → `welcome`) for WebRTC P2P to open.
  - If `dc.onopen` fires: enter gameplay in **`p2p`** mode (`60Hz` full rate).
  - If carrier NAT 4 blocks UDP hole-punching: activate **`relay`** mode over the already-open domestic EMQX WSS channel (`30Hz` state ticks + immediate flush on collision/score events). Keep WebRTC negotiating in the background—if `dc.onopen` succeeds later, hot-upgrade to `p2p` seamlessly without interrupting gameplay.

### 2. Choose the Right Synchronization Model
Read [references/sync-patterns.md](./references/sync-patterns.md) for concrete implementations of both patterns:

| Game Structure | Recommended Model | Why |
| :--- | :--- | :--- |
| **Court-divided 2P physics** (Air Hockey, Pong, Tennis, Volleyball — players stay in separate halves) | **Dynamic Half-Court Ownership Handoff** (`owner` + `epoch`) | Players cannot hit the ball simultaneously. Each player simulates physics at `60Hz` locally when the ball is in their half -> **0ms hit latency and zero paddle pass-through on both Host and Guest**. Uses hysteresis crossing threshold, 0-RTT one-way handover, and center-line Claim-on-Hit with Host tie-breaker. |
| **Shared-arena physics** (2P tag, sumos, shooters, simultaneous contact) | **Host-Authoritative + Client Compensation** | Host runs `60Hz` sub-stepped physics and broadcasts full snapshots (`seq`, `rd`, `sc`, `ph`, `wn`). Guest renders own avatar at 0ms local latency, extrapolates remote projectiles forward by `halfRtt = Math.min(rtt / 2, 80) / 1000` with wall bounce awareness + Lerp, and fires local hit pre-feedback with `190ms` authoritative deduplication. |

### 3. Essential Protocol Rules (Prevent Desync & Ghosting)
1. **Normalized Logical Coordinates (`0..1`)**: Always run physics in a fixed logical coordinate space (e.g. `450 × 800`) and transmit `x / W`, `y / H`, `vx / W`, `vy / H` rounded to 4 decimals so phones and desktops align pixel-for-pixel.
2. **180° Perspective Flip**: For vertical head-to-head games, mirror opponent coordinates and velocities via `(1 - nx, 1 - ny)` and `(-vx, -vy)` so **both players always play from the bottom half of their own screen**.
3. **UDP Out-of-Order & Drop Immunity**:
   - Attach strictly increasing `seq` to state (`s`) and input (`i`) packets; drop any packet with `seq <= lastRxSeq`.
   - Include full authoritative `sc` (scores), `ph` (phase), `rd` (round ID), and `wn` (winner) in every snapshot so a dropped event packet self-heals on the next frame.
   - Send discrete lifecycle commands (`rematch`, ownership handoff) as a 3-packet burst (`0ms`, `80ms`, `160ms`) with deduplication IDs.
4. **1Hz RTT Heartbeat & Watchdog**: Exchange `{ t: 'ping', ts }` / `{ t: 'pong', ts }` every `1000ms` (plus a `450ms` initial follow-up ping right after `onConnected`). Display live `ms` in HUD, feed smoothed RTT into extrapolation, and trigger disconnect UI after `7500ms` silence or `bye` on `pagehide`.
5. **Local `file://` Sharing Guard**: When `location.protocol === 'file:'`, copying an invite URL is unusable across devices—fall back to copying the 6-digit room code with a clear toast.

## Implementation Workflow

1. **Embed Transport Layer**: Copy `MiniMqttClient` and `DualTransportNetworkManager` from [references/netcode-transport.js](./references/netcode-transport.js) directly into the app (inline in single-file HTML or in `game.js`). Do not rely on external script CDNs.
2. **Wire Game State & Sync Model**: Pick either Dynamic Ownership Handoff or Host-Authoritative + Compensation from [references/sync-patterns.md](./references/sync-patterns.md) and connect `onStatePacket`, `onInput`, `onOwnershipHandoff`, `onPing`, and `onDisconnected`.
3. **Add Adaptive Send Throttling**: Run `60Hz` (`16ms`) when `net.transport === 'p2p'`, and `30Hz` (`32ms`, flushing immediately whenever `events.length > 0`) when `net.transport === 'relay'`.
4. **Unlock Mobile Audio & Touch**: Call `audioCtx.resume()` on room create/join clicks and canvas `pointerdown`; enforce `touch-action: none; overscroll-behavior: none;` and `100dvh`.

## Verification Steps

Before finishing any multiplayer implementation:

1. **Syntax & Zero-External-CDN Audit**:
   - Run `node --check` on the JS (or extracted inline `<script>`).
   - Confirm no required overseas CDN script tags (`unpkg.com`, `jsdelivr`, `0.peerjs.com`) remain if mainland China compatibility is requested.
2. **Broker Reachability Test**:
   - Verify `wss://broker-cn.emqx.io:8084/mqtt` returns MQTT `CONNACK (0x20 0x02 0x00 0x00)` via a quick Node `WebSocket` check.
3. **Live 2-Tab End-to-End Browser Test**:
   - Serve the app locally, open Tab 1 (Host → Create Room → capture 6-digit code) and Tab 2 (Guest → `?room=<CODE>` or manual join).
   - Verify both tabs leave the waiting modal within `<= 5s`, display `P2P 直连` or `国内加速`, show live numeric `ms` ping, and sync interactive movement/collisions with zero console errors.
