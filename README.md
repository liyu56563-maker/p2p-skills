# p2p-skills

Agent Skills for **pure, game-agnostic, zero-backend P2P multiplayer networking** in browser games. Built to work reliably in **mainland China and globally** across Wi-Fi and 4G/5G Symmetric NAT (NAT 4), with zero overseas CDN dependencies and zero gameplay assumptions.

## Installation

Install with the open Agent Skills CLI ([skills.sh](https://skills.sh)):

```bash
# Install all skills from this repository
npx skills add liyu56563-maker/p2p-skills

# Or install the specific skill directly
npx skills add liyu56563-maker/p2p-skills --skill frontend-p2p-multiplayer
```

Works with **Antigravity**, **Claude Code**, **Cursor**, **Codex**, and any agent supporting the open `SKILL.md` standard (`agentskills.io`).

## Available Skills

### `frontend-p2p-multiplayer` (v2.0)

A **strictly networking-focused, game-agnostic P2P netcode skill** for ANY fast-paced real-time browser game (action, arcade, racing, shooters, fighters, sports, real-time duels). It handles only what is required to make real-time multiplayer reliably work—leaving gameplay mechanics, physics rules, and UI completely up to your game.

**Key Capabilities:**
- **Zero Overseas Dependencies**: No `unpkg.com`, `0.peerjs.com`, or Google-only STUN servers. Bundles a hardened native MQTT 3.1.1 over WSS client (`MiniMqttClient`) connecting to `wss://broker-cn.emqx.io:8084/mqtt` (with fallback to `wss://broker.emqx.io:8084/mqtt`), complete with `SUBACK` synchronization, `UNSUBSCRIBE` cleanup, `PINGRESP` dead-link detection, varint/buffer safety, and true exponential-backoff auto-reconnect.
- **Hardened Dual-Transport Engine (`DualTransportNetworkManager`)**:
  - **WebRTC Unordered UDP First**: Negotiates `{ ordered: false, maxRetransmits: 0 }` DataChannel via 3 fast domestic + Anycast STUN servers (`stun.qq.com`, `stun.miwifi.com`, `stun.cloudflare.com`), with `offer` retransmission on duplicate `join`, `rtcGen` candidate fencing, and `pc.restartIce()` + `2.5s` automatic fallback when ICE enters `disconnected` (mobile Wi-Fi ↔ 5G roaming).
  - **2.2s NAT-4 Auto-Relay & Backpressure Protection**: Falls back to domestic WSS relay (`30Hz` + critical bypass) if Symmetric NAT blocks UDP, hot-upgrades seamlessly back to `p2p` (`60Hz`) if ICE succeeds later, and drops stale non-critical snapshots when `bufferedAmount` exceeds limits to prevent bufferbloat.
  - **App & Version Isolation + Collision Probe**: Scopes topics by `APP_ID` + `PROTO_VER`, probes 6-digit codes for `300ms` before opening, and unsubscribes cleanly after probing to eliminate host self-echo.
  - **Mobile Lifecycle & Zero-Leak Cleanup**: `visibilitychange` peer pause/resume awareness, `25s` real reconnect recovery window, transport-switch RTT reset + rapid double probe, FIFO burst deduplication (`seenBursts`), `sanitizeFiniteVec()` NaN/Infinity guard, and full timer/listener cleanup.
  - **Built-in Synthetic Network Conditioner (`sim`)**: Simulate RTT, jitter, packet drop/reorder, and NAT-4 (`blockWebRtc: true`) directly in localhost testing and Node headless runs.
- **Three Selectable Game-Agnostic Authority Models**:
  - **Host-Authoritative + Client Prediction**: For shared-space / simultaneous collision games (shooters, brawlers, racers, tag).
  - **Dynamic Ownership Handoff (`owner` + `epoch`)**: For separable spatial zones or passable dynamic objects—`0ms` local interaction latency with hysteresis, Claim-on-Interact tie-breaking, speed sanity clamp, and `300ms` triple-drop deadlock retry.
  - **Input-Sync / Rollback**: For deterministic 2-player frame-accurate simulations (fighters, arcade frames).
- **Motion Continuity & High-Refresh Polish**:
  - **Exact `rxTime` Phase Compensation + Render Interpolation**: Stamps `rxTime = performance.now()` on packet arrival and interpolates `accumulator / FIXED_DT` (with step-cap backlog clamping) for smooth `90 / 120 / 144Hz` rendering.
  - **No Coast-Braking / No Boundary "Invisible Wall"**: Half-RTT catch-up + bounded `0.85×–1.15×` gentle speed scaling, and visual-only cross-boundary pre-simulation or `~50ms` proportional time-scale dilation.
  - **Velocity-Carrying Remote Actors & Bounds-Clamped Contact Clipping**: Transmits `[nx, ny, nvx, nvy]` with a `20–35ms` micro-buffer and geometric contact clipping instead of hard smoothing cutoffs.
  - **Motion Continuity Regression Harness (`tests/`)**: Enforces `overlap`, `reverseUnits`, `maxConsecutiveStallFrames`, per-crossing `maxBoundaryDwellMs`, and refresh-rate-accurate single-frame jump budgets across `60Hz / 120Hz / 144Hz`.

## Repository Structure

```text
liyu56563-maker/p2p-skills
├── README.md
├── LICENSE
└── skills/
    └── frontend-p2p-multiplayer/
        ├── SKILL.md
        └── references/
            ├── netcode-transport.js
            └── sync-patterns.md
```

## License

MIT
