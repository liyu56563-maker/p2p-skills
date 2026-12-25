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

### `frontend-p2p-multiplayer`

A **strictly networking-focused, game-agnostic P2P netcode skill** for ANY fast-paced real-time browser game (action, arcade, racing, shooters, fighters, sports, real-time duels). It handles only what is required to make real-time multiplayer reliably work—leaving gameplay mechanics, physics rules, and UI completely up to your game.

**Key Capabilities:**
- **Zero Overseas Dependencies**: No `unpkg.com`, `0.peerjs.com`, or Google-only STUN servers. Bundles a lightweight native MQTT 3.1.1 over WSS client (`MiniMqttClient`) connecting to `wss://broker-cn.emqx.io:8084/mqtt` (with fallback to `wss://broker.emqx.io:8084/mqtt`).
- **Hardened Dual-Transport Engine (`DualTransportNetworkManager`)**:
  - **WebRTC Unordered UDP First**: Negotiates `{ ordered: false, maxRetransmits: 0 }` DataChannel via domestic + Anycast STUN servers (`stun.qq.com`, `stun.miwifi.com`, `stun.chat.bilibili.com`, `stun.douyucdn.cn`, `stun.cloudflare.com`).
  - **2.2s NAT-4 Auto-Relay & Hot-Upgrade**: Automatically falls back to the already-open domestic WSS relay (`30Hz` steady-state + event bypass) if Symmetric NAT blocks UDP hole-punching, and seamlessly hot-upgrades to `p2p` (`60Hz`) if ICE succeeds later.
  - **300ms Room Collision Probe**: Checks public broker topics before claiming a 6-digit room code so two rooms never collide.
  - **Transport-Switch RTT Reset**: Resets `smoothedRtt` and fires rapid double probe pings (`0ms` & `150ms`) on `relay <-> p2p` switches to prevent sudden extrapolation teleports.
  - **Mobile Background Reconnect Grace**: Pauses as `reconnecting` at `7.5s` silence with a `25s` recovery grace window so mobile app switches or incoming calls don't kill the match.
- **Three Selectable Game-Agnostic Authority Models**:
  - **Host-Authoritative + Client Prediction**: For shared-space / simultaneous collision games (shooters, brawlers, racers, tag).
  - **Dynamic Ownership Handoff (`owner` + `epoch`)**: For separable spatial zones or passable dynamic objects—`0ms` local interaction latency with hysteresis + Claim-on-Interact tie-breaking.
  - **Input-Sync / Rollback**: For deterministic 2-player frame-accurate simulations (fighters, arcade frames).
- **Motion Continuity & High-Refresh Polish**:
  - **Exact `rxTime` Phase Compensation + Render Interpolation**: Stamps `rxTime = performance.now()` on packet arrival (`read()` / `onmessage`) and interpolates `accumulator / FIXED_DT` for smooth `90 / 120 / 144Hz` rendering.
  - **No Coast-Braking**: Half-RTT handoff catch-up + bounded `0.85×–1.15×` gentle speed scaling instead of braking or hard-pinning presentation.
  - **No Boundary "Invisible Wall"**: Visual-only cross-boundary pre-simulation or `~50ms` proportional time-scale dilation across authority boundaries.
  - **Velocity-Carrying Remote Actors & Contact Clipping**: Transmits `[x, y, vx, vy]` with a `20–35ms` micro-buffer and geometric contact clipping instead of hard smoothing cutoffs.
  - **Synchronized Match Start & UDP Drop Safety**: `ready` handshake + brief countdown before live physics; `seq` monotonic guard, full-header self-healing snapshots, and 3-packet burst (`0 / 70 / 140ms`) for critical state transitions.
  - **Motion Continuity Regression Harness (`tests/`)**: Enforces budgets on `overlap`, `reverseUnits`, `maxConsecutiveStallFrames`, `boundaryDwellMs`, and `maxSingleFrameJump`.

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
