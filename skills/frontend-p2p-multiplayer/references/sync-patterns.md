# Universal Fast-Paced Netcode Synchronization Patterns

All patterns below are **game-agnostic**: they apply to any real-time 2D/3D entity (`entity = { x, y, vx, vy }`), remote actor (`remoteActor = { x, y, vx, vy }`), and authority boundary (`boundaryPos` along any crossing axis).

---

## 1. Receive-Timestamp (`rxTime`) Phase Compensation

Never advance remote snapshots by `frameDt` or assume packets arrive aligned to `requestAnimationFrame`. That introduces `±16.7ms` phase jitter on `60Hz` loops.

Stamp `rxTime = performance.now()` directly inside the transport receive callback (`onGameMessage(msg, rxTime)`), and extrapolate in `loop(now)` strictly from the latest authoritative snapshot:

```js
// Inside onGameMessage(msg, rxTime):
remoteSnap = {
  x: msg.e[0] * WORLD_W,
  y: msg.e[1] * WORLD_H,
  vx: msg.e[2] * WORLD_W,
  vy: msg.e[3] * WORLD_H,
  rxTime,
};

// Inside render loop(now):
const halfRtt = Math.min((currentRttMs > 0 ? currentRttMs : 24) / 2, 80) / 1000;
const sinceRx = clamp((now - remoteSnap.rxTime) / 1000, 0, 0.12);
const target = predictEntityWithWorldBounds(
  remoteSnap.x,
  remoteSnap.y,
  remoteSnap.vx,
  remoteSnap.vy,
  halfRtt + sinceRx
);
```

---

## 2. Fixed-Timestep Accumulator Render Interpolation (90 / 120 / 144Hz)

Stepping fixed `60Hz` simulation (`FIXED_DT = 1 / 60`) without interpolating the leftover accumulator (`bank`) produces micro-stutter on `90Hz`, `120Hz` (ProMotion / Android), and `144Hz` monitors. Always snapshot `prev` before stepping and interpolate `lerp(prev, curr, bank / FIXED_DT)` for rendering:

```js
accumulator += Math.min(frameDt, 0.05);
let ticks = 0;
while (accumulator >= FIXED_DT && ticks < 4) {
  snapshotPrevPositions();
  stepSimulation(FIXED_DT);
  accumulator -= FIXED_DT;
  ticks += 1;
}

const alpha = clamp(accumulator / FIXED_DT, 0, 1);
renderEntity.x = lerp(prevEntity.x, currEntity.x, alpha);
renderEntity.y = lerp(prevEntity.y, currEntity.y, alpha);
```

---

## 3. Dynamic Ownership Handoff (Zero Pass-Through Across Separable Authority Zones)

Use when an interactive dynamic object moves between peers' authority zones (e.g. court halves, passable projectiles, grab/throw objects):

- Track `owner` (`'host' | 'guest'`) and strictly increasing `epoch` (`1, 2, 3...`).
- **Hysteresis Crossing**: Hand off only after the object passes `boundaryPos` by a safety margin `HYSTERESIS_MARGIN` with velocity directed into the peer's zone (prevents boundary ping-pong).
- **0-RTT One-Way Transfer**: Increment `epoch`, assign `owner = peerRole`, and emit `net.sendBurst({ t: 'handoff', ep: epoch, own: owner, e: [nx, ny, nvx, nvy] })`.
- **Contested Boundary Claim-on-Interact**: If the non-owner interacts with a slow/resting object inside the shared boundary band (`|pos - boundaryPos| <= SHARED_MARGIN`), it may increment `epoch`, run local physics immediately for `0ms` feel, and emit `net.sendBurst({ t: 'claim', ep: epoch, own: myRole, e: [...] })`.
- **Deterministic Tie-Breaker**: Discard packets with `ep < currentEpoch`. On an identical-`ep` millisecond collision, **`own === 'host'` wins**.

### Smooth Outbound Handoff (No Coast-Braking / No Hard Presentation Freeze)
**Never** brake an outbound object down to `~12%` speed while waiting for remote ack, and **never** hard-freeze presentation at `oldPos`. Instead:
1. Advance authoritative state at handoff by `halfRtt` (`Math.min(rtt / 2, 80) / 1000`).
2. Converge residual visual offset smoothly inside a natural **`0.85×–1.15×`** apparent speed envelope:

```js
const errX = simPos.x - renderPos.x;
const errY = simPos.y - renderPos.y;
const errDist = Math.hypot(errX, errY);

if (errDist > TELEPORT_SNAP_DIST) {
  renderPos.x = simPos.x;
  renderPos.y = simPos.y;
} else if (errDist > 0.001) {
  const speed = Math.hypot(simPos.vx, simPos.vy);
  const maxCorr = Math.max(2.5, speed * 0.15 * frameDt);
  const k = 1 - Math.exp(-18 * frameDt);
  const step = Math.min(errDist * k, maxCorr);
  renderPos.x += (errX / errDist) * step;
  renderPos.y += (errY / errDist) * step;
}
```

### Eliminating the Return Boundary "Invisible Wall"
**Never** clamp only the crossing axis at `boundaryPos` while allowing perpendicular axes to drift (which zeroes crossing velocity and causes wall-sliding/snaps). Pick one:
- **Option A — Visual-Only Cross-Boundary Pre-Simulation (Recommended)**: Let the rendered remote object cross `boundaryPos` continuously along its velocity vector while keeping collision authority unchanged until `handoff` arrives, then gently blend-align any small residual offset.
- **Option B — Proportional Time-Scale Dilation (`~50ms` pre-boundary window)**: Smoothly scale both velocity components together (`vx * s, vy * s`, `s ∈ [0.85, 1.0]`) so heading angle stays invariant and no axis collapses to zero.

---

## 4. Velocity-Aware Remote Actor Interpolation & Contact Clipping

Avoid transmitting position-only `[x, y]` for remote players or hard-disabling smoothing (`blend = 0`) when objects get close:

1. Transmit normalized position + velocity: `a: [nx, ny, nvx, nvy]`.
2. Buffer the last 2–3 samples (`20–35ms` micro-buffer) for smooth interpolation; when a dynamic object approaches the remote actor, apply bounded velocity extrapolation (`<= 25ms`).
3. Prevent visual overlap using **geometric contact clipping** rather than `blend = 0`:

```js
const dx = renderRemoteActor.x - renderObj.x;
const dy = renderRemoteActor.y - renderObj.y;
const minDist = ACTOR_RADIUS + OBJ_RADIUS;
const dist = Math.hypot(dx, dy);
if (dist > 0.0001 && dist < minDist) {
  renderRemoteActor.x = renderObj.x + (dx / dist) * minDist;
  renderRemoteActor.y = renderObj.y + (dy / dist) * minDist;
}
```

---

## 5. Local Pre-Feedback & Synchronized Start

- **Local Action Pre-Feedback**: On predicted local contact/action, fire lightweight local audio/VFX immediately and store `lastPreFeedbackTime = now`; suppress the matching authoritative echo if it arrives within `190ms`.
- **Synchronized Match Start**: After `onConnected`, exchange `net.sendBurst({ t: 'ready' })`. Only unlock active gameplay after both peers acknowledge `ready` and complete a short synchronized countdown (`~1.2–1.5s`).
- **Transport Switch Smoothing**: Inside `onTransportChange(nextMode, prevMode)`, allow `~150ms` of extra presentation blend while the 2 rapid probe pings re-establish accurate `halfRtt`.

---

## 6. Motion Continuity Regression Test Suite (`tests/`)

Run deterministic headless traces simulating `40–120ms` RTT, `±15ms` jitter, and `5%` packet drop/reorder at both `60Hz` and `120Hz` render rates. Gate every netcode change on all 5 metrics so pass-through fixes never reintroduce stalls or jumps:

| Metric | Defect Caught | Recommended Budget |
| :--- | :--- | :--- |
| **`overlap`** | Pass-through / collision tunneling | `<= 2` logical px |
| **`reverseUnits`** | Rollback / backward snap on handoff | `<= 6` logical px |
| **`maxConsecutiveStallFrames`** | Coast-braking or hard freeze at `oldPos` | `<= 2` frames while nominal speed `> 250 u/s` |
| **`boundaryDwellMs`** | Authority-boundary "invisible wall" sticking | `<= 35ms` inside `boundary ± 10` at speed `> 400 u/s` |
| **`maxSingleFrameJump`** | `rxTime` phase jump, missing `bank/DT` lerp, or `blend = 0` snap | `<= nominalSpeed * frameDt * 1.45 + 6` |

```js
export function assertMotionContinuity(trace, { nominalSpeed, boundaryPos, axis = 'x' }) {
  let stallRun = 0, maxStallRun = 0;
  let boundaryDwellMs = 0, maxJump = 0, reverseUnits = 0;

  for (let i = 1; i < trace.length; i++) {
    const prev = trace[i - 1], curr = trace[i];
    const dt = (curr.t - prev.t) / 1000;
    const dist = Math.hypot(curr.x - prev.x, curr.y - prev.y);
    const expected = Math.max(nominalSpeed * dt, 1);

    if (dist < expected * 0.25 && curr.nominalSpeed > 250) {
      stallRun += 1;
      maxStallRun = Math.max(maxStallRun, stallRun);
    } else {
      stallRun = 0;
    }

    if (Math.abs(curr[axis] - boundaryPos) <= 10 && curr.nominalSpeed > 400) {
      boundaryDwellMs += curr.t - prev.t;
    }

    maxJump = Math.max(maxJump, dist);
    const dirDot = (curr.x - prev.x) * curr.expectedDirX + (curr.y - prev.y) * curr.expectedDirY;
    if (dirDot < 0) reverseUnits += -dirDot;
  }

  if (maxStallRun > 2) throw new Error(`Stall regression: ${maxStallRun} consecutive frames`);
  if (boundaryDwellMs > 35) throw new Error(`Boundary invisible-wall dwell: ${boundaryDwellMs}ms`);
  if (maxJump > nominalSpeed * (1 / 60) * 1.45 + 6) throw new Error(`Single-frame jump spike: ${maxJump}px`);
  if (reverseUnits > 6) throw new Error(`Reverse snap regression: ${reverseUnits}px`);
}
```
