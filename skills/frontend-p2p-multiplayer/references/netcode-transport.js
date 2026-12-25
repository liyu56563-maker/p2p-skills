/**
 * Universal Zero-Dependency Fast-Paced P2P Transport Layer v2.0 (China & Global Ready)
 *
 * Core Guarantees:
 * - Built-in MQTT 3.1.1 over WSS (broker-cn.emqx.io -> broker.emqx.io) with SUBACK wait,
 *   UNSUBSCRIBE cleanup, PINGRESP dead-link detection, varint/buffer safety, and true auto-reconnect
 * - App-scoped namespace (`APP_ID`) + protocol version check (`PROTO_VER`) + 300ms collision probe
 * - Native WebRTC unordered UDP DataChannel ({ ordered: false, maxRetransmits: 0 }) with 3 fast STUNs,
 *   offer retransmission on duplicate join, rtcGen candidate fencing, and ICE `disconnected` restart + fallback
 * - 2.2s automatic NAT-4 domestic WSS relay fallback + live hot-upgrade back to P2P
 * - Backpressure drop guard (`bufferedAmount`) to prevent TCP/SCTP bufferbloat under packet loss
 * - Transport-switch RTT reset + rapid double probe + exact `rxTime = performance.now()` stamping
 * - Mobile `visibilitychange` pause/resume awareness + 25s true reconnect grace window
 * - FIFO deduplicated burst queue (`seenBursts`), timer cleanup, leak-free `pagehide`, and finite payload guard
 * - Built-in synthetic network conditioner (`sim`) for realistic localhost & NAT-4 testing
 */

export const DEFAULT_NET_CONFIG = {
  APP_ID: 'my-p2p-game',
  PROTO_VER: 2,
  MQTT_BROKERS: [
    'wss://broker-cn.emqx.io:8084/mqtt',
    'wss://broker.emqx.io:8084/mqtt',
  ],
  ROOM_TOPIC_ROOT: 'p2pnet/v2/',
  RTC_CONFIG: {
    iceCandidatePoolSize: 2,
    iceServers: [
      { urls: 'stun:stun.qq.com:3478' },
      { urls: 'stun:stun.miwifi.com:3478' },
      { urls: 'stun:stun.cloudflare.com:3478' },
    ],
  },
  COLLISION_PROBE_MS: 300,
  SUBACK_TIMEOUT_MS: 1200,
  P2P_GRACE_MS: 2200,
  ICE_DISCONNECT_GRACE_MS: 2500,
  HEARTBEAT_MS: 1000,
  MQTT_KEEPALIVE_SEC: 15,
  MQTT_PING_MS: 10000,
  RECONNECT_WARN_MS: 7500,
  HARD_DISCONNECT_MS: 25000,
  MAX_DC_BUFFERED_BYTES: 16384,
  MAX_WS_BUFFERED_BYTES: 32768,
  MAX_RX_BUF_BYTES: 262144,
  MAX_SEEN_BURSTS: 128,
  // Optional synthetic network impairment for local testing:
  // { rttMs: 80, jitterMs: 15, dropRate: 0.05, reorderRate: 0.03, blockWebRtc: false }
  sim: null,
};

/** Validate numeric arrays from untrusted peers to prevent NaN/Infinity physics poisoning */
export function sanitizeFiniteVec(arr, expectedLen, maxAbs = 1e4) {
  if (!Array.isArray(arr) || arr.length < expectedLen) return null;
  const out = new Array(expectedLen);
  for (let i = 0; i < expectedLen; i++) {
    const v = Number(arr[i]);
    if (!Number.isFinite(v) || Math.abs(v) > maxAbs) return null;
    out[i] = v;
  }
  return out;
}

function randomHex(len = 8) {
  if (typeof globalThis.crypto?.getRandomValues === 'function') {
    const bytes = new Uint8Array(Math.ceil(len / 2));
    globalThis.crypto.getRandomValues(bytes);
    return Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('').slice(0, len);
  }
  return Math.random().toString(36).slice(2, 2 + len).padEnd(len, '0');
}

export class MiniMqttClient {
  constructor(opts = {}) {
    this.ws = null;
    this.url = '';
    this.connected = false;
    this.rxBuf = new Uint8Array(0);
    this.packetId = 1;
    this.pingTimer = null;
    this.awaitingPingResp = false;
    this.pendingSubAcks = new Map();
    this.maxRxBufBytes = opts.maxRxBufBytes || DEFAULT_NET_CONFIG.MAX_RX_BUF_BYTES;
    this.keepAliveSec = opts.keepAliveSec || DEFAULT_NET_CONFIG.MQTT_KEEPALIVE_SEC;
    this.pingIntervalMs = opts.pingIntervalMs || DEFAULT_NET_CONFIG.MQTT_PING_MS;
    this.enc = new TextEncoder();
    this.dec = new TextDecoder();
    this.onMessage = null;
    this.onClose = null;
  }

  static encodeRemLen(len) {
    if (len < 0 || len > 268435455) throw new RangeError('MQTT remaining length out of bounds');
    const out = [];
    let x = len;
    do {
      let b = x & 0x7f;
      x >>= 7;
      if (x > 0) b |= 0x80;
      out.push(b);
    } while (x > 0);
    return out;
  }

  nextPacketId() {
    const pid = this.packetId++;
    if (this.packetId > 65000) this.packetId = 1;
    return pid;
  }

  get bufferedAmount() {
    return this.ws ? this.ws.bufferedAmount || 0 : 0;
  }

  connect(url, timeoutMs = 5500) {
    this.url = url;
    return new Promise((resolve, reject) => {
      let settled = false;
      const done = (ok, err) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (ok) resolve();
        else {
          this.close(false);
          reject(err || new Error('MQTT connect failed'));
        }
      };

      const timer = setTimeout(() => done(false, new Error('MQTT timeout')), timeoutMs);
      let ws;
      try {
        ws = new globalThis.WebSocket(url, 'mqtt');
      } catch (e) {
        done(false, e);
        return;
      }
      ws.binaryType = 'arraybuffer';
      this.ws = ws;
      this.rxBuf = new Uint8Array(0);
      this.awaitingPingResp = false;

      ws.onopen = () => {
        if (this.ws !== ws) return;
        const clientId = 'p2p_' + randomHex(10);
        const cid = this.enc.encode(clientId);
        // MQTT 3.1.1 CONNECT (CleanSession=1, KeepAlive=keepAliveSec)
        const ka = Math.max(5, Math.min(60, this.keepAliveSec));
        const vh = [0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, 0x02, (ka >> 8) & 0xff, ka & 0xff];
        const rem = MiniMqttClient.encodeRemLen(vh.length + 2 + cid.length);
        const pkt = new Uint8Array(1 + rem.length + vh.length + 2 + cid.length);
        let p = 0;
        pkt[p++] = 0x10;
        pkt.set(rem, p); p += rem.length;
        pkt.set(vh, p); p += vh.length;
        pkt[p++] = (cid.length >> 8) & 0xff;
        pkt[p++] = cid.length & 0xff;
        pkt.set(cid, p);
        ws.send(pkt);
      };

      ws.onmessage = async (ev) => {
        if (this.ws !== ws) return;
        const rxTime = performance.now();
        let raw = ev.data;
        if (typeof globalThis.Blob !== 'undefined' && raw instanceof globalThis.Blob) {
          raw = await raw.arrayBuffer();
          if (this.ws !== ws) return;
        }
        const chunk = new Uint8Array(raw);
        if (this.rxBuf.length + chunk.length > this.maxRxBufBytes) {
          this.rxBuf = new Uint8Array(0);
          try { ws.close(1009, 'RX buffer overflow'); } catch (_) {}
          return;
        }
        if (this.rxBuf.length === 0) {
          this.rxBuf = chunk;
        } else {
          const merged = new Uint8Array(this.rxBuf.length + chunk.length);
          merged.set(this.rxBuf, 0);
          merged.set(chunk, this.rxBuf.length);
          this.rxBuf = merged;
        }
        const ok = this.drainPackets(rxTime, (ackOk) => {
          if (ackOk) {
            this.connected = true;
            this.pingTimer = setInterval(() => {
              if (!this.ws || this.ws.readyState !== 1) return;
              if (this.awaitingPingResp) {
                // Half-open TCP zombie detected: force close so manager reconnects
                try { this.ws.close(4000, 'PINGRESP timeout'); } catch (_) {}
                return;
              }
              this.awaitingPingResp = true;
              try { this.ws.send(new Uint8Array([0xc0, 0x00])); } catch (_) {}
            }, this.pingIntervalMs);
            done(true);
          } else {
            done(false, new Error('MQTT CONNACK rejected'));
          }
        });
        if (!ok) {
          this.rxBuf = new Uint8Array(0);
          try { ws.close(1002, 'Malformed MQTT packet'); } catch (_) {}
        }
      };

      ws.onerror = () => { if (!settled) done(false, new Error('WebSocket error')); };
      ws.onclose = (ev) => {
        const wasConnected = this.connected;
        this.connected = false;
        this.awaitingPingResp = false;
        if (this.pingTimer) { clearInterval(this.pingTimer); this.pingTimer = null; }
        this.rejectPendingSubAcks();
        if (!settled) done(false, new Error('WebSocket closed'));
        else if (wasConnected && this.ws === ws && this.onClose) this.onClose(ev?.code || 1006);
      };
    });
  }

  rejectPendingSubAcks() {
    for (const entry of this.pendingSubAcks.values()) {
      clearTimeout(entry.timer);
      entry.resolve(false);
    }
    this.pendingSubAcks.clear();
  }

  drainPackets(rxTime, onConnAck) {
    while (this.rxBuf.length >= 2) {
      const header = this.rxBuf[0];
      const type = header & 0xf0;
      let mult = 1, remLen = 0, idx = 1, complete = false;
      while (idx < this.rxBuf.length && idx <= 4) {
        const b = this.rxBuf[idx++];
        remLen += (b & 0x7f) * mult;
        if ((b & 0x80) === 0) { complete = true; break; }
        if (idx > 4) return false; // Illegal >4-byte MQTT varint
        mult *= 128;
      }
      if (!complete) {
        if (this.rxBuf.length >= 5) return false;
        break;
      }
      if (remLen > this.maxRxBufBytes) return false;
      if (this.rxBuf.length < idx + remLen) break;

      const body = this.rxBuf.subarray(idx, idx + remLen);
      const remaining = this.rxBuf.length - (idx + remLen);
      // Release parent ArrayBuffer cleanly when drained or compact leftover bytes
      this.rxBuf = remaining === 0 ? new Uint8Array(0) : this.rxBuf.slice(idx + remLen);

      if (type === 0x20 && body.length >= 2) {
        if (onConnAck) onConnAck(body[1] === 0x00);
      } else if (type === 0xd0) {
        this.awaitingPingResp = false;
      } else if (type === 0x90 && body.length >= 2) {
        const pid = (body[0] << 8) | body[1];
        const pending = this.pendingSubAcks.get(pid);
        if (pending) {
          clearTimeout(pending.timer);
          this.pendingSubAcks.delete(pid);
          pending.resolve(true);
        }
      } else if (type === 0x30 && body.length >= 2) {
        const qos = (header >> 1) & 0x03;
        const topicLen = (body[0] << 8) | body[1];
        let pos = 2 + topicLen;
        if (pos <= body.length) {
          const topic = this.dec.decode(body.subarray(2, pos));
          if (qos > 0) pos += 2;
          const payloadText = this.dec.decode(body.subarray(pos));
          if (this.onMessage) this.onMessage(topic, payloadText, rxTime);
        }
      }
    }
    return true;
  }

  /** Subscribe and wait for SUBACK (or timeout) before returning to eliminate first-packet race */
  subscribe(topic, timeoutMs = DEFAULT_NET_CONFIG.SUBACK_TIMEOUT_MS) {
    if (!this.ws || this.ws.readyState !== 1) return Promise.resolve(false);
    const tb = this.enc.encode(topic);
    const pid = this.nextPacketId();
    const remLen = 2 + 2 + tb.length + 1;
    const rem = MiniMqttClient.encodeRemLen(remLen);
    const pkt = new Uint8Array(1 + rem.length + remLen);
    let p = 0;
    pkt[p++] = 0x82; // SUBSCRIBE QoS 1
    pkt.set(rem, p); p += rem.length;
    pkt[p++] = (pid >> 8) & 0xff;
    pkt[p++] = pid & 0xff;
    pkt[p++] = (tb.length >> 8) & 0xff;
    pkt[p++] = tb.length & 0xff;
    pkt.set(tb, p); p += tb.length;
    pkt[p++] = 0x00;

    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.pendingSubAcks.delete(pid);
        resolve(false);
      }, timeoutMs);
      this.pendingSubAcks.set(pid, { resolve, timer });
      try {
        this.ws.send(pkt);
      } catch (_) {
        clearTimeout(timer);
        this.pendingSubAcks.delete(pid);
        resolve(false);
      }
    });
  }

  /** Unsubscribe cleanly (MQTT 0xA2) to stop self-echo & phantom topic leaks */
  unsubscribe(topic) {
    if (!this.ws || this.ws.readyState !== 1) return false;
    try {
      const tb = this.enc.encode(topic);
      const pid = this.nextPacketId();
      const remLen = 2 + 2 + tb.length;
      const rem = MiniMqttClient.encodeRemLen(remLen);
      const pkt = new Uint8Array(1 + rem.length + remLen);
      let p = 0;
      pkt[p++] = 0xa2; // UNSUBSCRIBE QoS 1
      pkt.set(rem, p); p += rem.length;
      pkt[p++] = (pid >> 8) & 0xff;
      pkt[p++] = pid & 0xff;
      pkt[p++] = (tb.length >> 8) & 0xff;
      pkt[p++] = tb.length & 0xff;
      pkt.set(tb, p);
      this.ws.send(pkt);
      return true;
    } catch (_) {
      return false;
    }
  }

  publish(topic, obj) {
    if (!this.ws || this.ws.readyState !== 1) return false;
    try {
      const tb = this.enc.encode(topic);
      const pb = this.enc.encode(typeof obj === 'string' ? obj : JSON.stringify(obj));
      const remLen = 2 + tb.length + pb.length;
      const rem = MiniMqttClient.encodeRemLen(remLen);
      const pkt = new Uint8Array(1 + rem.length + remLen);
      let p = 0;
      pkt[p++] = 0x30; // PUBLISH QoS 0
      pkt.set(rem, p); p += rem.length;
      pkt[p++] = (tb.length >> 8) & 0xff;
      pkt[p++] = tb.length & 0xff;
      pkt.set(tb, p); p += tb.length;
      pkt.set(pb, p);
      this.ws.send(pkt);
      return true;
    } catch (_) {
      return false;
    }
  }

  close(sendDisconnect = true) {
    this.connected = false;
    this.awaitingPingResp = false;
    if (this.pingTimer) { clearInterval(this.pingTimer); this.pingTimer = null; }
    this.rejectPendingSubAcks();
    this.rxBuf = new Uint8Array(0);
    if (this.ws) {
      const ws = this.ws;
      this.ws = null;
      try {
        if (sendDisconnect && ws.readyState === 1) ws.send(new Uint8Array([0xe0, 0x00]));
        ws.close();
      } catch (_) {}
    }
  }
}

export class DualTransportNetworkManager {
  constructor(callbacks, config = {}) {
    this.cb = callbacks || {};
    this.cfg = Object.assign({}, DEFAULT_NET_CONFIG, config);
    this.topicPrefix = `${this.cfg.ROOM_TOPIC_ROOT}${this.cfg.APP_ID}/`;

    this.mqtt = null;
    this.activeBrokerUrl = '';
    this.mqttReconnecting = false;
    this.pc = null;
    this.dc = null;
    this.rtcGen = 0;

    this.role = null;        // 'host' | 'guest' | null
    this.roomCode = '';
    this.transport = 'none'; // 'none' | 'p2p' | 'relay'
    this.connected = false;
    this.reconnecting = false;

    this.mySid = '';
    this.peerSid = '';
    this.rxTopic = '';
    this.txTopic = '';
    this.pendingIce = [];
    this.remoteDescSet = false;

    this.joinRetryTimer = null;
    this.joinTimeoutTimer = null;
    this.p2pGraceTimer = null;
    this.iceDisconnectTimer = null;
    this.pingTimer = null;
    this.watchdogTimer = null;
    this.oneShotTimers = new Set();

    this.lastRxTime = 0;
    this.smoothedPing = null;
    this.txSeq = 0;
    this.rxSeq = 0;
    this.seenBursts = new Set(); // FIFO eviction

    this._onPageHide = () => this.sendBye();
    this._onVisibilityChange = () => this.handleVisibilityChange();
    if (typeof globalThis.addEventListener === 'function') {
      globalThis.addEventListener('pagehide', this._onPageHide);
    }
    if (typeof globalThis.document?.addEventListener === 'function') {
      globalThis.document.addEventListener('visibilitychange', this._onVisibilityChange);
    }
  }

  static generateRoomCode() { return String(Math.floor(100000 + Math.random() * 900000)); }
  static generateSid() { return randomHex(10); }

  scheduleOneShot(fn, delayMs) {
    const sid = this.mySid;
    const id = setTimeout(() => {
      this.oneShotTimers.delete(id);
      if (this.mySid !== sid) return;
      fn();
    }, delayMs);
    this.oneShotTimers.add(id);
    return id;
  }

  clearOneShotTimers() {
    for (const id of this.oneShotTimers) clearTimeout(id);
    this.oneShotTimers.clear();
  }

  async connectBrokerWithFallback(preferredUrl = '') {
    const urls = preferredUrl
      ? [preferredUrl, ...this.cfg.MQTT_BROKERS.filter((u) => u !== preferredUrl)]
      : this.cfg.MQTT_BROKERS;
    let lastErr = null;
    for (const url of urls) {
      const client = new MiniMqttClient({
        maxRxBufBytes: this.cfg.MAX_RX_BUF_BYTES,
        keepAliveSec: this.cfg.MQTT_KEEPALIVE_SEC,
        pingIntervalMs: this.cfg.MQTT_PING_MS,
      });
      try {
        await client.connect(url, 5500);
        return { client, url, isChina: url.includes('broker-cn') };
      } catch (err) {
        lastErr = err;
      }
    }
    throw lastErr || new Error('All signaling brokers failed');
  }

  /** Probe a candidate 6-digit room code for 300ms, waiting for SUBACK and cleanly unsubscribing after */
  async probeRoomCollision(client, code) {
    const hostTopic = `${this.topicPrefix}${code}/h`;
    const guestTopic = `${this.topicPrefix}${code}/g`;
    let collided = false;
    const probeSid = 'probe_' + DualTransportNetworkManager.generateSid();

    const prevHandler = client.onMessage;
    client.onMessage = (_t, text) => {
      try {
        const msg = JSON.parse(text);
        if (msg && msg.to === probeSid && (msg.t === 'welcome' || msg.t === 'full' || msg.t === 'busy')) {
          collided = true;
        }
      } catch (_) {}
    };

    await client.subscribe(guestTopic, this.cfg.SUBACK_TIMEOUT_MS);
    client.publish(hostTopic, { t: 'probe', sid: probeSid, v: this.cfg.PROTO_VER });

    await new Promise((resolve) => setTimeout(resolve, this.cfg.COLLISION_PROBE_MS));
    client.onMessage = prevHandler;
    // Always unsubscribe guestTopic to prevent self-echo and phantom room traffic
    client.unsubscribe(guestTopic);
    return collided;
  }

  async createRoom(maxCollisionRetries = 3) {
    this.resetSession();
    this.role = 'host';
    this.mySid = DualTransportNetworkManager.generateSid();
    const mySid = this.mySid;

    this.cb.onStatus?.('connecting', '连接国内节点...');
    this.cb.onRoomReady?.('------', 'connecting');

    try {
      const { client, url, isChina } = await this.connectBrokerWithFallback();
      if (this.mySid !== mySid) { client.close(); return; }
      this.activeBrokerUrl = url;

      let code = DualTransportNetworkManager.generateRoomCode();
      let foundFree = false;
      for (let i = 0; i < maxCollisionRetries; i++) {
        const busy = await this.probeRoomCollision(client, code);
        if (this.mySid !== mySid) { client.close(); return; }
        if (!busy) { foundFree = true; break; }
        code = DualTransportNetworkManager.generateRoomCode();
      }
      if (!foundFree) {
        // One extra fresh code if all probes collided
        code = DualTransportNetworkManager.generateRoomCode();
      }

      this.roomCode = code;
      this.rxTopic = `${this.topicPrefix}${code}/h`;
      this.txTopic = `${this.topicPrefix}${code}/g`;
      this.mqtt = client;
      this.bindMqtt(client);
      await client.subscribe(this.rxTopic, this.cfg.SUBACK_TIMEOUT_MS);
      if (this.mySid !== mySid) { client.close(); return; }

      this.cb.onStatus?.('waiting', `等待对手 · #${code}`);
      this.cb.onRoomReady?.(code, 'waiting', isChina ? '国内节点已就绪' : '备用节点已就绪');
    } catch (_) {
      if (this.mySid !== mySid) return;
      this.resetSession();
      this.cb.onError?.('无法连接国内信令节点，请检查网络后重试。');
    }
  }

  async joinRoom(roomCode) {
    const clean = String(roomCode || '').replace(/\D/g, '').slice(0, 6);
    if (clean.length !== 6) { this.cb.onError?.('请输入 6 位数字房间号'); return; }
    this.resetSession();
    this.role = 'guest';
    this.roomCode = clean;
    this.mySid = DualTransportNetworkManager.generateSid();
    this.rxTopic = `${this.topicPrefix}${clean}/g`;
    this.txTopic = `${this.topicPrefix}${clean}/h`;

    this.cb.onStatus?.('connecting', '1/2 连接国内节点...');
    this.cb.onRoomReady?.(clean, 'joining');
    const mySid = this.mySid;
    try {
      const { client, url } = await this.connectBrokerWithFallback();
      if (this.mySid !== mySid) { client.close(); return; }
      this.activeBrokerUrl = url;
      this.mqtt = client;
      this.bindMqtt(client);
      await client.subscribe(this.rxTopic, this.cfg.SUBACK_TIMEOUT_MS);
      if (this.mySid !== mySid) { client.close(); return; }

      this.cb.onStatus?.('connecting', `2/2 呼叫房主 #${clean}...`);
      const sendJoin = () => {
        if (this.mySid !== mySid || this.connected || this.peerSid) return;
        client.publish(this.txTopic, { t: 'join', sid: mySid, v: this.cfg.PROTO_VER });
      };
      sendJoin();
      this.joinRetryTimer = setInterval(sendJoin, 1200);
      this.joinTimeoutTimer = setTimeout(() => {
        if (this.mySid === mySid && !this.connected) {
          this.resetSession();
          this.cb.onDisconnected?.(`未找到房间 #${clean} 或房主未在前台。`);
        }
      }, 12000);
    } catch (_) {
      if (this.mySid !== mySid) return;
      this.resetSession();
      this.cb.onDisconnected?.('无法连接国内信令节点，请检查网络。');
    }
  }

  bindMqtt(client) {
    client.onMessage = (_topic, text, rxTime) => {
      if (this.mqtt !== client) return;
      let msg;
      try { msg = JSON.parse(text); } catch (_) { return; }
      if (!msg || typeof msg !== 'object') return;
      this.handleMqttMessage(msg, rxTime || performance.now());
    };
    client.onClose = () => {
      if (this.mqtt !== client) return;
      if (this.connected && this.transport === 'relay') {
        this.enterReconnectingState('国内加速通道断开，正在自动重连...');
      }
      if (this.role && this.rxTopic) {
        this.reconnectMqttWithBackoff();
      }
    };
  }

  /** True automatic MQTT reconnection with exponential backoff so the 25s mobile grace window actually recovers */
  async reconnectMqttWithBackoff() {
    if (this.mqttReconnecting || !this.mySid || !this.rxTopic) return;
    this.mqttReconnecting = true;
    const mySid = this.mySid;
    const delays = [400, 1000, 2000, 4000, 6000];

    for (let attempt = 0; attempt < delays.length; attempt++) {
      if (this.mySid !== mySid) break;
      await new Promise((r) => setTimeout(r, delays[attempt]));
      if (this.mySid !== mySid) break;
      try {
        const { client, url } = await this.connectBrokerWithFallback(this.activeBrokerUrl);
        if (this.mySid !== mySid) { client.close(); break; }
        this.activeBrokerUrl = url;
        this.mqtt = client;
        this.bindMqtt(client);
        await client.subscribe(this.rxTopic, this.cfg.SUBACK_TIMEOUT_MS);
        if (this.mySid !== mySid) { client.close(); break; }
        this.mqttReconnecting = false;
        if (this.connected) {
          this.send({ t: 'ping', ts: performance.now() }, true);
        }
        return;
      } catch (_) {}
    }
    this.mqttReconnecting = false;
  }

  handleVisibilityChange() {
    if (!this.connected || typeof globalThis.document === 'undefined') return;
    if (globalThis.document.hidden) {
      this.send({ t: 'peer_paused' }, true);
    } else {
      // Give mobile resume a fresh grace window instead of instant watchdog kill
      this.lastRxTime = performance.now() - Math.min(this.cfg.RECONNECT_WARN_MS, 2000);
      if (!this.mqtt?.connected && this.rxTopic) {
        this.reconnectMqttWithBackoff();
      }
      this.send({ t: 'peer_resumed' }, true);
      this.send({ t: 'ping', ts: performance.now() }, true);
    }
  }

  handleMqttMessage(msg, rxTime) {
    if (this.role === 'host' && msg.t === 'probe' && msg.sid) {
      this.mqtt?.publish(this.txTopic, { t: 'busy', to: msg.sid });
      return;
    }

    if (this.role === 'host' && msg.t === 'join' && msg.sid) {
      if (typeof msg.v === 'number' && msg.v !== this.cfg.PROTO_VER) {
        this.mqtt?.publish(this.txTopic, { t: 'ver_mismatch', to: msg.sid, v: this.cfg.PROTO_VER });
        return;
      }
      if (this.connected && this.peerSid && this.peerSid !== msg.sid) {
        this.mqtt?.publish(this.txTopic, { t: 'full', to: msg.sid });
        return;
      }
      if (this.peerSid === msg.sid) {
        // Re-send welcome AND current SDP offer in case the initial QoS-0 offer was dropped
        this.mqtt?.publish(this.txTopic, { t: 'welcome', to: msg.sid, sid: this.mySid, v: this.cfg.PROTO_VER });
        if (this.pc?.localDescription && this.transport !== 'p2p') {
          this.mqtt?.publish(this.txTopic, {
            t: 'offer', to: msg.sid, sid: this.mySid, gen: this.rtcGen, sdp: this.pc.localDescription,
          });
        }
        return;
      }
      this.peerSid = msg.sid;
      this.mqtt?.publish(this.txTopic, { t: 'welcome', to: msg.sid, sid: this.mySid, v: this.cfg.PROTO_VER });
      this.startWebRtcAsHost();
      clearTimeout(this.p2pGraceTimer);
      this.p2pGraceTimer = setTimeout(() => {
        if (!this.connected && this.role === 'host' && this.peerSid) {
          this.mqtt?.publish(this.txTopic, { t: 'start', to: this.peerSid, sid: this.mySid, mode: 'relay' });
          this.activateTransport('relay');
        }
      }, this.cfg.P2P_GRACE_MS);
      return;
    }

    if (this.role === 'guest') {
      if (msg.to && msg.to !== this.mySid) return;
      if (msg.t === 'ver_mismatch') {
        this.resetSession();
        this.cb.onDisconnected?.('双方游戏版本不一致，请刷新页面后重试。');
        return;
      }
      if (msg.t === 'full') { this.resetSession(); this.cb.onDisconnected?.('房间已满'); return; }
      if (msg.t === 'welcome' && msg.sid) {
        this.peerSid = msg.sid;
        clearInterval(this.joinRetryTimer);
        this.joinRetryTimer = null;
        return;
      }
      if (msg.t === 'start' && msg.mode === 'relay') {
        if (!this.connected) this.activateTransport('relay');
        return;
      }
    }

    if (this.peerSid && msg.sid && msg.sid !== this.peerSid) return;
    if (msg.t === 'offer' && this.role === 'guest') { this.handleOffer(msg.sdp, msg.gen || 0); return; }
    if (msg.t === 'answer' && this.role === 'host') { this.handleAnswer(msg.sdp, msg.gen || 0); return; }
    if (msg.t === 'ice' && msg.cand) { this.handleRemoteIce(msg.cand, msg.gen || 0); return; }
    if (msg.t === 'bye') { if (this.connected) { this.resetSession(); this.cb.onDisconnected?.('对手已离开房间。'); } return; }
    if (this.connected) this.deliverWithSim(msg, rxTime);
  }

  createRtc(gen) {
    this.closeRtc();
    if (this.cfg.sim?.blockWebRtc) return null;
    const RTCPC = globalThis.RTCPeerConnection;
    if (typeof RTCPC === 'undefined') return null;
    this.rtcGen = gen;
    const pc = new RTCPC(this.cfg.RTC_CONFIG);
    this.pc = pc;
    this.pendingIce = [];
    this.remoteDescSet = false;

    pc.onicecandidate = (ev) => {
      if (this.pc !== pc) return;
      if (ev.candidate && this.mqtt?.connected && this.peerSid) {
        this.mqtt.publish(this.txTopic, {
          t: 'ice', to: this.peerSid, sid: this.mySid, gen: this.rtcGen, cand: ev.candidate,
        });
      }
    };

    pc.oniceconnectionstatechange = () => {
      if (this.pc !== pc) return;
      const st = pc.iceConnectionState;
      if (st === 'connected' || st === 'completed') {
        clearTimeout(this.iceDisconnectTimer);
        this.iceDisconnectTimer = null;
        return;
      }
      if (st === 'disconnected') {
        // Mobile Wi-Fi <-> 5G roaming: try ICE restart and fall back to relay within 2.5s instead of hanging 30s
        try { if (typeof pc.restartIce === 'function') pc.restartIce(); } catch (_) {}
        clearTimeout(this.iceDisconnectTimer);
        this.iceDisconnectTimer = setTimeout(() => {
          if (this.pc === pc && pc.iceConnectionState === 'disconnected') {
            if (this.connected && this.transport === 'p2p' && this.mqtt?.connected) {
              this.switchTransport('relay');
            }
          }
        }, this.cfg.ICE_DISCONNECT_GRACE_MS);
        return;
      }
      if (st === 'failed' || st === 'closed') {
        clearTimeout(this.iceDisconnectTimer);
        this.iceDisconnectTimer = null;
        this.fallbackToRelayImmediately();
      }
    };
    return pc;
  }

  fallbackToRelayImmediately() {
    if (!this.connected && this.role === 'host' && this.peerSid && this.mqtt?.connected) {
      clearTimeout(this.p2pGraceTimer);
      this.mqtt.publish(this.txTopic, { t: 'start', to: this.peerSid, sid: this.mySid, mode: 'relay' });
      this.activateTransport('relay');
    } else if (this.connected && this.transport === 'p2p' && this.mqtt?.connected) {
      this.switchTransport('relay');
    }
  }

  attachDc(dc) {
    this.dc = dc;
    dc.onopen = () => {
      if (this.dc !== dc) return;
      clearTimeout(this.p2pGraceTimer);
      clearTimeout(this.iceDisconnectTimer);
      if (!this.connected) this.activateTransport('p2p');
      else if (this.transport !== 'p2p') this.switchTransport('p2p');
    };
    dc.onmessage = (ev) => {
      if (this.dc !== dc) return;
      const rxTime = performance.now();
      try {
        const msg = JSON.parse(ev.data);
        if (msg && typeof msg === 'object') {
          if (msg.t === 'bye') {
            if (this.connected) { this.resetSession(); this.cb.onDisconnected?.('对手已离开房间。'); }
            return;
          }
          this.deliverWithSim(msg, rxTime);
        }
      } catch (_) {}
    };
    dc.onclose = () => {
      if (this.dc !== dc) return;
      if (this.connected && this.transport === 'p2p' && this.mqtt?.connected) {
        this.switchTransport('relay');
      }
    };
  }

  /** Optional synthetic network conditioner for realistic local RTT/jitter/drop/reorder testing */
  deliverWithSim(msg, rxTime) {
    const sim = this.cfg.sim;
    if (!sim) {
      this.handleGamePacket(msg, rxTime);
      return;
    }
    const isCritical = msg.t === 'ping' || msg.t === 'pong' || msg.t === 'peer_paused' || msg.t === 'peer_resumed';
    if (!isCritical && sim.dropRate > 0 && Math.random() < sim.dropRate) return;
    const baseDelay = Math.max(0, (sim.rttMs || 0) / 2);
    const jitter = sim.jitterMs ? (Math.random() * 2 - 1) * sim.jitterMs : 0;
    const reorderExtra = (!isCritical && sim.reorderRate > 0 && Math.random() < sim.reorderRate) ? 35 : 0;
    const delay = Math.max(0, baseDelay + jitter + reorderExtra);
    if (delay <= 0) {
      this.handleGamePacket(msg, rxTime);
    } else {
      this.scheduleOneShot(() => {
        if (this.connected) this.handleGamePacket(msg, performance.now());
      }, delay);
    }
  }

  /** Smoothly transition between 'relay' and 'p2p': reset stale RTT average & rapidly re-probe */
  switchTransport(nextMode) {
    const prevMode = this.transport;
    if (prevMode === nextMode) return;
    this.transport = nextMode;
    this.smoothedPing = null;
    this.cb.onStatus?.('online', nextMode === 'p2p' ? `P2P 直连 · #${this.roomCode}` : `国内加速 · #${this.roomCode}`);
    this.cb.onTransportChange?.(nextMode, prevMode);
    this.send({ t: 'ping', ts: performance.now() }, true);
    this.scheduleOneShot(() => { if (this.connected) this.send({ t: 'ping', ts: performance.now() }, true); }, 150);
  }

  async startWebRtcAsHost() {
    const pc = this.createRtc(this.rtcGen + 1);
    if (!pc) {
      this.fallbackToRelayImmediately();
      return;
    }
    try {
      const dc = pc.createDataChannel('game', { ordered: false, maxRetransmits: 0 });
      this.attachDc(dc);
      const offer = await pc.createOffer();
      if (this.pc !== pc) return;
      await pc.setLocalDescription(offer);
      this.mqtt?.publish(this.txTopic, {
        t: 'offer', to: this.peerSid, sid: this.mySid, gen: this.rtcGen, sdp: pc.localDescription,
      });
    } catch (_) {
      this.fallbackToRelayImmediately();
    }
  }

  async handleOffer(sdp, gen) {
    if (gen < this.rtcGen) return;
    const pc = this.createRtc(gen);
    if (!pc) return;
    pc.ondatachannel = (ev) => { if (this.pc === pc && ev.channel) this.attachDc(ev.channel); };
    try {
      await pc.setRemoteDescription(new globalThis.RTCSessionDescription(sdp));
      if (this.pc !== pc) return;
      this.remoteDescSet = true;
      this.flushPendingIce();
      const answer = await pc.createAnswer();
      if (this.pc !== pc) return;
      await pc.setLocalDescription(answer);
      this.mqtt?.publish(this.txTopic, {
        t: 'answer', to: this.peerSid, sid: this.mySid, gen: this.rtcGen, sdp: pc.localDescription,
      });
    } catch (_) {}
  }

  async handleAnswer(sdp, gen) {
    if (!this.pc || gen !== this.rtcGen) return;
    try {
      await this.pc.setRemoteDescription(new globalThis.RTCSessionDescription(sdp));
      this.remoteDescSet = true;
      this.flushPendingIce();
    } catch (_) {
      this.fallbackToRelayImmediately();
    }
  }

  handleRemoteIce(cand, gen) {
    if (!this.pc || gen !== this.rtcGen) return;
    if (!this.remoteDescSet) { this.pendingIce.push(cand); return; }
    this.pc.addIceCandidate(new globalThis.RTCIceCandidate(cand)).catch(() => {});
  }

  flushPendingIce() {
    while (this.pc && this.pendingIce.length > 0) {
      this.pc.addIceCandidate(new globalThis.RTCIceCandidate(this.pendingIce.shift())).catch(() => {});
    }
  }

  activateTransport(mode) {
    clearInterval(this.joinRetryTimer); clearTimeout(this.joinTimeoutTimer); clearTimeout(this.p2pGraceTimer);
    this.joinRetryTimer = this.joinTimeoutTimer = this.p2pGraceTimer = null;
    this.transport = mode;
    this.connected = true;
    this.reconnecting = false;
    this.lastRxTime = performance.now();
    this.smoothedPing = null;
    this.txSeq = this.rxSeq = 0;
    this.seenBursts.clear();
    this.cb.onStatus?.('online', mode === 'p2p' ? `P2P 直连 · #${this.roomCode}` : `国内加速 · #${this.roomCode}`);
    this.cb.onConnected?.(this.role, this.roomCode, mode);
    this.startHeartbeat();
  }

  enterReconnectingState(reason) {
    if (this.reconnecting) return;
    this.reconnecting = true;
    this.cb.onStatus?.('connecting', '等待对手重连...');
    this.cb.onReconnecting?.(reason);
  }

  rememberBurst(bid) {
    if (this.seenBursts.has(bid)) return false;
    this.seenBursts.add(bid);
    // Strict FIFO eviction — never clear() the whole Set so 70ms/140ms retries never slip through
    while (this.seenBursts.size > this.cfg.MAX_SEEN_BURSTS) {
      const oldest = this.seenBursts.values().next().value;
      this.seenBursts.delete(oldest);
    }
    return true;
  }

  handleGamePacket(msg, rxTime) {
    this.lastRxTime = rxTime;
    if (this.reconnecting) {
      this.reconnecting = false;
      this.cb.onStatus?.('online', this.transport === 'p2p' ? `P2P 直连 · #${this.roomCode}` : `国内加速 · #${this.roomCode}`);
      this.cb.onReconnected?.();
    }

    if (msg.t === 'peer_paused') {
      this.enterReconnectingState('对手切到后台，等待返回...');
      return;
    }
    if (msg.t === 'peer_resumed') {
      return;
    }
    if (msg.t === 'ping') { this.send({ t: 'pong', ts: msg.ts }, true); return; }
    if (msg.t === 'pong') {
      const rtt = Math.max(1, Math.round(rxTime - msg.ts));
      if (Number.isFinite(rtt) && rtt < 10000) {
        this.smoothedPing = this.smoothedPing === null ? rtt : Math.round(this.smoothedPing + (rtt - this.smoothedPing) * 0.35);
        this.cb.onPing?.(this.smoothedPing);
      }
      return;
    }
    if (typeof msg.seq === 'number') {
      if (msg.seq <= this.rxSeq) return;
      this.rxSeq = msg.seq;
    }
    if (msg.bid && !this.rememberBurst(msg.bid)) return;
    this.cb.onGameMessage?.(msg, rxTime);
  }

  startHeartbeat() {
    this.stopHeartbeat();
    this.send({ t: 'ping', ts: performance.now() }, true);
    this.scheduleOneShot(() => { if (this.connected) this.send({ t: 'ping', ts: performance.now() }, true); }, 450);
    this.pingTimer = setInterval(() => { if (this.connected) this.send({ t: 'ping', ts: performance.now() }, true); }, this.cfg.HEARTBEAT_MS);
    this.watchdogTimer = setInterval(() => {
      if (!this.connected) return;
      if (typeof globalThis.document !== 'undefined' && globalThis.document.hidden) return;
      const silentMs = performance.now() - this.lastRxTime;
      if (silentMs > this.cfg.HARD_DISCONNECT_MS) {
        this.resetSession();
        this.cb.onStatus?.('error', '连接超时');
        this.cb.onDisconnected?.('长时间未收到对手数据，连接已断开。');
      } else if (silentMs > this.cfg.RECONNECT_WARN_MS) {
        this.enterReconnectingState('对手可能切到后台或网络波动，正在等待恢复...');
      }
    }, 1500);
  }

  stopHeartbeat() {
    if (this.pingTimer) clearInterval(this.pingTimer);
    if (this.watchdogTimer) clearInterval(this.watchdogTimer);
    this.pingTimer = this.watchdogTimer = null;
  }

  nextSeq() { return ++this.txSeq; }

  /** Adaptive send interval helper: 60Hz on direct P2P UDP, 30Hz steady-state on domestic WSS relay */
  getRecommendedSendIntervalMs(hasCriticalEvents = false) {
    if (hasCriticalEvents) return 0;
    return this.transport === 'p2p' ? 16 : 32;
  }

  /** Send discrete unordered commands (ready, handoff, claim, rematch) as a tracked 3-packet burst */
  sendBurst(payload) {
    const bid = Date.now() + '_' + randomHex(6);
    const pkt = Object.assign({ bid }, payload);
    this.send(pkt, true);
    this.scheduleOneShot(() => { if (this.connected) this.send(pkt, true); }, 70);
    this.scheduleOneShot(() => { if (this.connected) this.send(pkt, true); }, 140);
  }

  sendBye() {
    const byeMsg = { t: 'bye', to: this.peerSid, sid: this.mySid };
    if (this.dc && this.dc.readyState === 'open') {
      try { this.dc.send(JSON.stringify(byeMsg)); } catch (_) {}
    }
    if (this.mqtt?.connected && this.peerSid && this.txTopic) {
      this.mqtt.publish(this.txTopic, byeMsg);
    }
  }

  /**
   * Send a game packet. When `critical` is false (high-rate snapshots), drops the packet if
   * the underlying transport send queue exceeds backpressure limits to prevent bufferbloat.
   */
  send(payload, critical = false) {
    if (!this.connected) return false;
    if (this.transport === 'p2p' && this.dc && this.dc.readyState === 'open') {
      if (!critical && (this.dc.bufferedAmount || 0) > this.cfg.MAX_DC_BUFFERED_BYTES) return false;
      try { this.dc.send(JSON.stringify(payload)); return true; } catch (_) {}
    }
    if (this.mqtt?.connected && this.txTopic) {
      if (!critical && this.mqtt.bufferedAmount > this.cfg.MAX_WS_BUFFERED_BYTES) return false;
      return this.mqtt.publish(this.txTopic, Object.assign({ sid: this.mySid }, payload));
    }
    return false;
  }

  closeRtc() {
    clearTimeout(this.iceDisconnectTimer);
    this.iceDisconnectTimer = null;
    try { this.dc?.close(); } catch (_) {}
    try { this.pc?.close(); } catch (_) {}
    this.dc = null; this.pc = null; this.pendingIce = []; this.remoteDescSet = false;
  }

  /** Reset the current room/session while keeping the manager instance reusable */
  resetSession() {
    this.sendBye();
    this.stopHeartbeat();
    this.clearOneShotTimers();
    clearInterval(this.joinRetryTimer); clearTimeout(this.joinTimeoutTimer); clearTimeout(this.p2pGraceTimer);
    this.joinRetryTimer = this.joinTimeoutTimer = this.p2pGraceTimer = null;
    this.connected = false; this.reconnecting = false; this.mqttReconnecting = false;
    this.transport = 'none'; this.role = null; this.roomCode = '';
    this.mySid = ''; this.peerSid = ''; this.rxTopic = ''; this.txTopic = '';
    this.closeRtc();
    if (this.mqtt) { this.mqtt.close(); this.mqtt = null; }
  }

  /** Permanently dispose the manager and detach all global listeners (zero memory leak) */
  destroy() {
    this.resetSession();
    if (typeof globalThis.removeEventListener === 'function') {
      globalThis.removeEventListener('pagehide', this._onPageHide);
    }
    if (typeof globalThis.document?.removeEventListener === 'function') {
      globalThis.document.removeEventListener('visibilitychange', this._onVisibilityChange);
    }
  }
}
