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

---

## Pattern 2: Host-Authoritative + Half-RTT Extrapolation & Local Pre-Feedback

Best for shared-arena games where both players can collide with the same object simultaneously.

### 1. Wall-Aware Half-RTT Extrapolation (on Guest)
```js
const halfRtt = Math.min((currentRttMs > 0 ? currentRttMs : 24) / 2, 80) / 1000;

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

### 2. Continuous Inter-Snapshot Integration + Exponential Lerp
Between network ticks, advance the target `(tx, ty)` with `extrapolateWithWalls(..., frameDt)` and blend the rendered `(x, y)` toward `(tx, ty)` with `1 - Math.exp(-26 * frameDt)`. Snap immediately (and clear trails) when jump distance `> 130px` (e.g. goal faceoff reset).

### 3. Instant Local Hit Pre-Feedback with 190ms Deduplication
On Guest's animation frame, track local mallet velocity `(self.vx, self.vy)`. If `dist(self, puck) < MALLET_R + PUCK_R + 2` and closing speed `> 35`, immediately play subtle hit sound + sparks and set `lastLocalPreHitTime = now`. When Host's authoritative `'hit'` event for Guest arrives within `190ms`, suppress duplicate audio/sparks to avoid double-clack echoes.

---

## Adaptive Rate Control (P2P vs Domestic WSS Relay)

- **Direct WebRTC P2P (`transport === 'p2p'`)**: Send full state / inputs at `60Hz` (`minGap = 16ms`).
- **Domestic WSS Relay (`transport === 'relay'`)**: Throttle steady-state snapshots to `30Hz` (`minGap = 32ms`), but **bypass throttle immediately whenever `events.length > 0`** (collisions, goals, gameover, handoffs) so critical moments have zero extra queueing delay.

## Mobile & Browser Edge Cases
- **Audio Unlock**: Always call `audioCtx.resume()` and play a 1-sample silent buffer on iOS Safari inside button click / first `pointerdown`.
- **Touch Anti-Occlusion**: Apply a `-38` to `-44` logical-px vertical offset when `e.pointerType === 'touch'`, plus a subtle outer halo ring so fingertips never obscure the paddle/puck.
- **Zero-Config `file://` Mode**: If `window.location.protocol === 'file:'`, do not share `file://...?room=xxxxxx` links across devices; copy the bare 6-digit room code instead.
