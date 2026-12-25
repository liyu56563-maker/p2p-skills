# p2p-skills

Agent Skills for building **zero-backend, pure-frontend real-time P2P multiplayer** web apps and HTML5 games that work reliably in **mainland China and globally** across Wi-Fi and 4G/5G Symmetric NAT (NAT 4), with zero overseas CDN dependencies.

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

### `frontend-p2p-multiplayer`

Build pure-frontend, zero-backend 2-player real-time multiplayer networking for browser games (Air Hockey, Pong, Tennis, arcade duels, tabletop/board games) and interactive Canvas/JS apps.

**Key Capabilities:**
- **Zero Overseas Dependencies**: No `unpkg.com`, `0.peerjs.com`, or blocked Google-only STUN servers. Bundles a lightweight native MQTT 3.1.1 over WSS client connecting to `wss://broker-cn.emqx.io:8084/mqtt` (with fallback to `wss://broker.emqx.io:8084/mqtt`).
- **Dual-Transport Engine (P2P First + NAT 4 Auto-Relay)**:
  - Negotiates native WebRTC unordered UDP DataChannel (`{ ordered: false, maxRetransmits: 0 }`) using domestic + Anycast STUN servers (`stun.qq.com`, `stun.miwifi.com`, `stun.chat.bilibili.com`, `stun.douyucdn.cn`, `stun.cloudflare.com`).
  - Automatically activates domestic WSS relay fallback after `2.2s` if carrier Symmetric NAT (NAT 4) blocks UDP hole-punching, and hot-upgrades back to direct P2P seamlessly if ICE succeeds later.
- **Two Proven Sync Models**:
  - **Dynamic Half-Court Ownership Handoff** (`owner` + `epoch` + hysteresis + center-line Claim-on-Hit) for court-divided 2P action games — 0ms hit latency and zero paddle pass-through on both Host and Guest.
  - **Host-Authoritative + Low-Latency Guest Compensation** — sequence-guarded full state snapshots, 1Hz RTT heartbeat, 0ms local avatar rendering, wall-aware half-RTT extrapolation (`halfRtt = Math.min(rtt / 2, 80) / 1000`), Lerp smoothing, and local hit pre-feedback with 190ms deduplication.
- **Motion Continuity & High-Refresh Polish**:
  - **No Coast-Braking**: Half-RTT handoff catch-up + gentle `0.85×–1.15×` speed scaling & smooth presentation convergence instead of braking to a crawl or freezing at `old.x`.
  - **No Midline "Invisible Wall"**: Visual-only cross-midline pre-simulation or continuous `~50ms` time-scale dilation to avoid crossing-axis velocity collapse and perpendicular drift.
  - **Phase-Accurate High-Refresh Rendering**: Exact `rxTime = performance.now()` packet phase compensation (eliminating `±16.7ms` jitter) + fixed-step `bank / FIXED_DT` render interpolation for `90 / 120 / 144Hz` displays.
  - **Opponent Paddle Velocity & Contact Clipping**: Transmit `(vx, vy)` with micro-buffer interpolation and geometric contact clipping instead of abrupt `blend = 0` snaps.
  - **Motion Continuity Regression Tests**: Enforces budgets on `maxConsecutiveStallFrames`, `midlineDwellMs`, and `maxSingleFrameJump` alongside `overlap` and `reverseUnits`.
- **Cross-Device Ready**: `0~1` normalized logical coordinates, 180° perspective mirroring (both players always play at the bottom of their own screen), mobile Web Audio unlock, and `file://` sharing guard.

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
