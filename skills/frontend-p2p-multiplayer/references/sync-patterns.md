# Netcode Synchronization Patterns Reference

## Pattern 1: Dynamic Half-Court Ownership Handoff (Zero Pass-Through for 2P Court Games)

Best for **Air Hockey, Pong, Tennis, Volleyball** where players stay in separate halves (`y > H/2` locally).

### State Variables (Both Peers Hold Identical Physics Engine)
- `owner`: `'host' | 'guest'` (who currently simulates and broadcasts the ball/puck)
- `epoch`: monotonically increasing integer (`1, 2, 3...`) incremented on every ownership transfer
- **Rule**: Both players always simulate & render **their own mallet locally at 0ms latency** in the bottom half (`y > H/2`), and normalize-mirror incoming coordinates via `(1 - nx, 1 - ny)` and `(-vx, -vy)`.

### Hysteresis Handoff Condition (Run on Current Owner Every Physics Step)
Let `H` be table height, `MALLET_R` mallet radius, `PUCK_R` puck radius. Because the local mallet cannot reach past `y = H/2 - PUCK_R`, define a hysteresis line `HANDOFF_Y = H/2 - 18`:

```js
// Owner sees itself in the bottom half (y > H/2) and opponent in top half (y < H/2)
const crossedFast = puck.y < H / 2 - 18 && puck.vy < -15;
const driftedSlow = puck.y < H / 2 - 6 && Math.hypot(puck.vx, puck.vy) < 25;

if (isLocalOwner && (crossedFast || driftedSlow)) {
  epoch += 1;
  owner = opponentRole; // 'guest' if I am host, 'host' if I am guest
  net.sendBurst({
    t: 'handoff',
    ep: epoch,
    own: owner,
    // Normalized in sender's local space; receiver mirrors (1-x, 1-y, -vx, -vy)
    p: [round4(puck.x / W), round4(puck.y / H), round4(puck.vx / W), round4(puck.vy / H)],
  });
}
```

### Center-Line Dead-Ball Claim-on-Hit (Solves Puck Stopping on `y = H/2`)
When the non-owner sees the puck lingering in the shared center zone (`Math.abs(puck.y - H/2) <= 26`) and detects a local mallet collision:

```js
if (!isLocalOwner && Math.abs(puck.y - H / 2) <= 26 && localMalletCollidesPuck()) {
  epoch += 1;
  owner = myRole;
  // Run local elastic collision immediately for 0ms feel, then broadcast claim:
  resolveLocalHit();
  net.sendBurst({
    t: 'claim',
    ep: epoch,
    own: myRole,
    p: [round4(puck.x / W), round4(puck.y / H), round4(puck.vx / W), round4(puck.vy / H)],
  });
}
```

### Conflict Resolution (Tie-Breaker)
- Ignore any `handoff` / `claim` / state snapshot whose `ep < currentEpoch`.
- If two peers emit the exact same `ep` simultaneously (millisecond race on a center dead ball), **`own === 'host'` wins**. Guest accepts Host's packet and aligns smoothly.

### Smooth Outbound Handoff (No Coast-Braking / No Hard Presentation Freeze)
**Anti-pattern to avoid:** Braking a puck down to `~12%` velocity while coasting across the midline, or hard-pinning presentation to `old.x` until remote ack arrives. Both produce an unmistakable visual hitch at center ice.

**Correct approach — Half-RTT Catch-Up + Gentle Speed Scaling (`0.85×–1.15×`):**
- When receiving a `handoff`, advance the authoritative state forward by `halfRtt = Math.min(rtt / 2, 80) / 1000` (with wall reflections) so simulation time catches up immediately.
- If a visual offset remains between rendered `presentationPos` and authoritative `simPos`, absorb it over `~80–140ms` via a bounded speed multiplier `scale ∈ [0.85, 1.15]` (or exponential presentation error decay) rather than snapping or freezing `presentationPos` at `old.x`:

```js
// Presentation error convergence: never hard-stop at old.x; blend error away smoothly
const errX = simPuck.x - renderPuck.x;
const errY = simPuck.y - renderPuck.y;
const errDist = Math.hypot(errX, errY);

if (errDist > 130) {
  // Goal reset / teleport: snap cleanly
  renderPuck.x = simPuck.x;
  renderPuck.y = simPuck.y;
} else {
  // Smooth convergence while keeping apparent speed inside natural [0.85x, 1.15x] feel
  const speed = Math.hypot(simPuck.vx, simPuck.vy);
  const maxCorr = Math.max(2.5, speed * 0.15 * frameDt);
  const k = 1 - Math.exp(-18 * frameDt);
  const step = Math.min(errDist * k, maxCorr);
  if (errDist > 0.001) {
    renderPuck.x += (errX / errDist) * step;
    renderPuck.y += (errY / errDist) * step;
  }
}
```

### Eliminating the Return Midline "Invisible Wall"
**Anti-pattern to avoid:** When a remote puck flies fast toward the local half, clamping only the crossing axis at the center line (e.g. `x = 500` on horizontal tables or `y = H/2` on vertical tables) while allowing the perpendicular axis to keep drifting. That zeroes the crossing velocity (`Vx -> 0` or `Vy -> 0`) and causes a sticky wall-slide followed by a perpendicular jump!

**Two clean solutions (prefer Option A for high-speed games):**
- **Option A — Visual-Only Cross-Midline Pre-Simulation (Recommended):** Allow the *rendered* remote puck to continue gliding cleanly across the center line along its velocity vector (with side-wall bounces), while keeping authoritative collision ownership unchanged until the `handoff` arrives. Once `handoff` lands, gently converge any small residual offset instead of teleporting.
- **Option B — Continuous Time-Scale Dilation (`~50ms` pre-midline window):** When the remote puck is within `~50ms` of reaching the midline and `handoff` has not yet arrived, smoothly dial its time-scale down monotonically (e.g. `1.0 -> 0.85`) across *both* axes proportionally (`vx * s, vy * s`) so the heading vector stays intact and neither axis collapses to zero.

---

## Pattern 2: Host-Authoritative + Half-RTT Extrapolation & Local Pre-Feedback

Best for shared-arena games where both players can collide with the same object simultaneously.

### 1. Receive-Timestamp (`rxTime`) Phase Compensation
**Anti-pattern to avoid:** Extrapolating remote packets by `frameDt` or assuming arrival aligned with the render frame introduces `±16.7ms` phase jitter on `60Hz` loops.

Record `rxTime = performance.now()` immediately inside the packet receive handler (`read()` / `onmessage`), and in `loop(now)` advance from the authoritative snapshot strictly by `elapsed = clamp((now - rxTime) / 1000, 0, MAX_EXTRAP_SEC)`:

```js
// In packet receive handler (read() / onmessage):
remoteSnap = {
  x: mirroredX,
  y: mirroredY,
  vx: mirroredVx,
  vy: mirroredVy,
  rxTime: performance.now(),
};

// In render loop(now):
const halfRtt = Math.min((currentRttMs > 0 ? currentRttMs : 24) / 2, 80) / 1000;
const sinceRx = clamp((now - remoteSnap.rxTime) / 1000, 0, 0.12);
const pred = extrapolateWithWalls(
  remoteSnap.x,
  remoteSnap.y,
  remoteSnap.vx,
  remoteSnap.vy,
  halfRtt + sinceRx
);
```

### 2. Fixed-Timestep Accumulator Render Interpolation (90 / 120 / 144Hz Smoothness)
Running fixed `60Hz` physics (`FIXED_DT = 1/60`) without interpolating the leftover `bank` / `accumulator` produces rhythmic micro-stutter on `90Hz`, `120Hz` (ProMotion / Android), and `144Hz` monitors. Always snapshot `prev` before stepping and interpolate for rendering:

```js
while (accumulator >= FIXED_DT && ticks < 4) {
  prevPuck.x = simPuck.x; prevPuck.y = simPuck.y;
  prevSelf.x = simSelf.x; prevSelf.y = simSelf.y;
  physics.step(FIXED_DT);
  accumulator -= FIXED_DT;
  ticks += 1;
}

const alpha = clamp(accumulator / FIXED_DT, 0, 1);
const displayPuckX = lerp(prevPuck.x, simPuck.x, alpha);
const displayPuckY = lerp(prevPuck.y, simPuck.y, alpha);
```

### 3. Wall-Aware Extrapolation Helper
```js
function extrapolateWithWalls(x, y, vx, vy, dtSec) {
  let px = x + vx * dtSec;
  let py = y + vy * dtSec;
  let pvx = vx, pvy = vy;

  if (px < PUCK_R) {
    px = PUCK_R + (PUCK_R - px) * WALL_RESTITUTION;
    pvx = -pvx * WALL_RESTITUTION;
  } else if (px > W - PUCK_R) {
    px = W - PUCK_R - (px - (W - PUCK_R)) * WALL_RESTITUTION;
    pvx = -pvx * WALL_RESTITUTION;
  }
  const inGoalX = px > GOAL_LEFT + 4 && px < GOAL_RIGHT - 4;
  if (!inGoalX) {
    if (py < PUCK_R) {
      py = PUCK_R + (PUCK_R - py) * WALL_RESTITUTION;
      pvy = -pvy * WALL_RESTITUTION;
    } else if (py > H - PUCK_R) {
      py = H - PUCK_R - (py - (H - PUCK_R)) * WALL_RESTITUTION;
      pvy = -pvy * WALL_RESTITUTION;
    }
  }
  return { x: px, y: py, vx: pvx, vy: pvy };
}
```

### 4. Opponent Paddle Velocity `(vx, vy)`, Micro-Buffer Interpolation & Contact Clipping
Instead of sending only opponent position `[x, y]` and hard-disabling smoothing (`blend = 0`) when the puck is close (which causes harsh snapping):
- Include normalized velocity in the mallet field: `m: [nx, ny, nvx, nvy]`.
- Buffer the last 2–3 samples (`~20–35ms` micro-buffer) for smooth interpolation, applying lightweight velocity extrapolation (`extrapDt <= 25ms`) when the puck approaches the opponent's paddle.
- Prevent visual overlap via **geometric contact clipping** rather than `blend = 0`:

```js
// Contact clipping: keep rendered opponent mallet tangentially clear of rendered puck
const dx = renderOpp.x - renderPuck.x;
const dy = renderOpp.y - renderPuck.y;
const minDist = MALLET_R + PUCK_R;
const dist = Math.hypot(dx, dy);
if (dist > 0.0001 && dist < minDist) {
  renderOpp.x = renderPuck.x + (dx / dist) * minDist;
  renderOpp.y = renderPuck.y + (dy / dist) * minDist;
}
```

### 5. Instant Local Hit Pre-Feedback with 190ms Deduplication
On Guest's animation frame, track local mallet velocity `(self.vx, self.vy)`. If `dist(self, puck) < MALLET_R + PUCK_R + 2` and closing speed `> 35`, immediately play subtle hit sound + sparks and set `lastLocalPreHitTime = now`. When Host's authoritative `'hit'` event for Guest arrives within `190ms`, suppress duplicate audio/sparks to avoid double-clack echoes.

---

## Motion Continuity Regression Tests (`tests/`)

Pass-through fixes often silently reintroduce midline stalls, invisible-wall sliding, or single-frame snaps. Always pair collision/sync tests with a deterministic **Motion Continuity Regression Suite** simulating `40–120ms` RTT + `±15ms` jitter across both `60Hz` and `120Hz` render loops:

| Metric | What It Catches | Suggested Budget (60Hz equiv.) |
| :--- | :--- | :--- |
| **`overlap`** | Paddle pass-through / tunneling | `<= 2px` max penetration during active hit |
| **`reverseUnits`** | Hard rollback / backward snap on handoff | `<= 6` logical px backward displacement |
| **`maxConsecutiveStallFrames`** | Coast-braking / freezing at `old.x` during handoff | `<= 2` frames while nominal speed `> 250 px/s` |
| **`midlineDwellMs`** | Return midline "invisible wall" sticking | `<= 35ms` inside `midline ± 10px` when crossing at `> 400 px/s` |
| **`maxSingleFrameJump`** | `rxTime` phase jump, missing `bank/DT` lerp, or `blend = 0` snap | `<= nominalSpeed * frameDt * 1.45 + 6px` |

Example assertion harness structure:
```js
function assertMotionContinuity(trace, { nominalSpeed, midlinePos, axis = 'y' }) {
  let stallRun = 0, maxStallRun = 0;
  let midlineDwellMs = 0, maxJump = 0, reverseUnits = 0;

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

    if (Math.abs(curr[axis] - midlinePos) <= 10 && curr.nominalSpeed > 400) {
      midlineDwellMs += curr.t - prev.t;
    }

    maxJump = Math.max(maxJump, dist);
    const dirDot = (curr.x - prev.x) * curr.expectedDirX + (curr.y - prev.y) * curr.expectedDirY;
    if (dirDot < 0) reverseUnits += -dirDot;
  }

  if (maxStallRun > 2) throw new Error(`Stall regression: ${maxStallRun} frames`);
  if (midlineDwellMs > 35) throw new Error(`Midline invisible-wall dwell: ${midlineDwellMs}ms`);
  if (maxJump > nominalSpeed * (1 / 60) * 1.45 + 6) throw new Error(`Single-frame jump spike: ${maxJump}px`);
  if (reverseUnits > 6) throw new Error(`Reverse snap regression: ${reverseUnits}px`);
}
```

---

## Adaptive Rate Control (P2P vs Domestic WSS Relay)

- **Direct WebRTC P2P (`transport === 'p2p'`)**: Send full state / inputs at `60Hz` (`minGap = 16ms`).
- **Domestic WSS Relay (`transport === 'relay'`)**: Throttle steady-state snapshots to `30Hz` (`minGap = 32ms`), but **bypass throttle immediately whenever `events.length > 0`** (collisions, goals, gameover, handoffs) so critical moments have zero extra queueing delay.

## Mobile & Browser Edge Cases
- **Audio Unlock**: Always call `audioCtx.resume()` and play a 1-sample silent buffer on iOS Safari inside button click / first `pointerdown`.
- **Touch Anti-Occlusion**: Apply a `-38` to `-44` logical-px vertical offset when `e.pointerType === 'touch'`, plus a subtle outer halo ring so fingertips never obscure the paddle/puck.
- **Zero-Config `file://` Mode**: If `window.location.protocol === 'file:'`, do not share `file://...?room=xxxxxx` links across devices; copy the bare 6-digit room code instead.
