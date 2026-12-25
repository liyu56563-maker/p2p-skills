/**
 * Universal Zero-Dependency Fast-Paced P2P Transport Layer (China & Global Ready)
 *
 * Features:
 * - Built-in MQTT 3.1.1 over WSS signaling & fallback relay (broker-cn.emqx.io -> broker.emqx.io)
 * - 300ms room-code collision probe before opening a host room
 * - Native WebRTC unordered UDP DataChannel ({ ordered: false, maxRetransmits: 0 }) with domestic + Anycast STUN
 * - 2.2s automatic NAT-4 domestic WSS relay fallback + live hot-upgrade back to P2P
 * - Transport-switch RTT reset + rapid double probe (prevents extrapolation spikes on relay <-> p2p transitions)
 * - Exact receive-timestamp (`rxTime = performance.now()`) stamped directly on incoming game packets
 * - Mobile background suspend grace window (7.5s -> reconnecting pause; 25s -> hard disconnect)
 * - Monotonic seq reorder guard + 3-packet deduplicated burst helper for discrete lifecycle messages
 */

export const DEFAULT_NET_CONFIG = {
  MQTT_BROKERS: [
    'wss://broker-cn.emqx.io:8084/mqtt',
    'wss://broker.emqx.io:8084/mqtt',
  ],
  ROOM_TOPIC_PREFIX: 'p2pgame-cn/v1/',
  RTC_CONFIG: {
    iceCandidatePoolSize: 4,
    iceServers: [
      { urls: 'stun:stun.qq.com:3478' },
      { urls: 'stun:stun.miwifi.com:3478' },
      { urls: 'stun:stun.chat.bilibili.com:3478' },
      { urls: 'stun:stun.douyucdn.cn:18000' },
      { urls: 'stun:stun.cloudflare.com:3478' },
    ],
  },
  COLLISION_PROBE_MS: 300,
  P2P_GRACE_MS: 2200,
  HEARTBEAT_MS: 1000,
  RECONNECT_WARN_MS: 7500,
  HARD_DISCONNECT_MS: 25000,
};

export class MiniMqttClient {
  constructor() {
    this.ws = null;
    this.connected = false;
    this.rxBuf = new Uint8Array(0);
    this.packetId = 1;
    this.pingTimer = null;
    this.enc = new TextEncoder();
    this.dec = new TextDecoder();
    this.onMessage = null;
    this.onClose = null;
  }

  static encodeRemLen(len) {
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

  connect(url, timeoutMs = 5500) {
    return new Promise((resolve, reject) => {
      let settled = false;
      const done = (ok, err) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (ok) resolve();
        else {
          this.close();
          reject(err || new Error('MQTT connect failed'));
        }
      };

      const timer = setTimeout(() => done(false, new Error('MQTT timeout')), timeoutMs);
      let ws;
      try {
        ws = new WebSocket(url, 'mqtt');
      } catch (e) {
        done(false, e);
        return;
      }
      ws.binaryType = 'arraybuffer';
      this.ws = ws;
      this.rxBuf = new Uint8Array(0);

      ws.onopen = () => {
        if (this.ws !== ws) return;
        const clientId = 'p2p_' + Math.random().toString(36).slice(2, 10) + Date.now().toString(36).slice(-4);
        const cid = this.enc.encode(clientId);
        // MQTT 3.1.1 CONNECT (CleanSession=1, KeepAlive=30s)
        const vh = [0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 30];
        const pl = [(cid.length >> 8) & 0xff, cid.length & 0xff, ...cid];
        const rem = MiniMqttClient.encodeRemLen(vh.length + pl.length);
        ws.send(new Uint8Array([0x10, ...rem, ...vh, ...pl]));
      };

      ws.onmessage = (ev) => {
        if (this.ws !== ws) return;
        const rxTime = performance.now();
        const chunk = new Uint8Array(ev.data);
        const merged = new Uint8Array(this.rxBuf.length + chunk.length);
        merged.set(this.rxBuf, 0);
        merged.set(chunk, this.rxBuf.length);
        this.rxBuf = merged;
        this.drainPackets(rxTime, (ackOk) => {
          if (ackOk) {
            this.connected = true;
            this.pingTimer = setInterval(() => {
              if (this.ws && this.ws.readyState === WebSocket.OPEN) {
                try { this.ws.send(new Uint8Array([0xc0, 0x00])); } catch (_) {}
              }
            }, 20000);
            done(true);
          } else {
            done(false, new Error('MQTT CONNACK rejected'));
          }
        });
      };

      ws.onerror = () => { if (!settled) done(false, new Error('WebSocket error')); };
      ws.onclose = () => {
        const wasConnected = this.connected;
        this.connected = false;
        if (this.pingTimer) { clearInterval(this.pingTimer); this.pingTimer = null; }
        if (!settled) done(false, new Error('WebSocket closed'));
        else if (wasConnected && this.ws === ws && this.onClose) this.onClose();
      };
    });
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
        mult *= 128;
      }
      if (!complete || this.rxBuf.length < idx + remLen) break;

      const body = this.rxBuf.subarray(idx, idx + remLen);
      this.rxBuf = this.rxBuf.subarray(idx + remLen);

      if (type === 0x20 && body.length >= 2) {
        if (onConnAck) onConnAck(body[1] === 0x00);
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
  }

  subscribe(topic) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    const tb = this.enc.encode(topic);
    const pid = this.packetId++;
    if (this.packetId > 65000) this.packetId = 1;
    const body = [(pid >> 8) & 0xff, pid & 0xff, (tb.length >> 8) & 0xff, tb.length & 0xff, ...tb, 0x00];
    const rem = MiniMqttClient.encodeRemLen(body.length);
    this.ws.send(new Uint8Array([0x82, ...rem, ...body]));
  }

  publish(topic, obj) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return false;
    try {
      const tb = this.enc.encode(topic);
      const pb = this.enc.encode(typeof obj === 'string' ? obj : JSON.stringify(obj));
      const remLen = 2 + tb.length + pb.length;
      const rem = MiniMqttClient.encodeRemLen(remLen);
      const pkt = new Uint8Array(1 + rem.length + remLen);
      let p = 0;
      pkt[p++] = 0x30; // PUBLISH QoS 0
      for (let i = 0; i < rem.length; i++) pkt[p++] = rem[i];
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

  close() {
    this.connected = false;
    if (this.pingTimer) { clearInterval(this.pingTimer); this.pingTimer = null; }
    if (this.ws) {
      const ws = this.ws;
      this.ws = null;
      try {
        if (ws.readyState === WebSocket.OPEN) ws.send(new Uint8Array([0xe0, 0x00]));
        ws.close();
      } catch (_) {}
    }
  }
}

export class DualTransportNetworkManager {
  constructor(callbacks, config = DEFAULT_NET_CONFIG) {
    this.cb = callbacks;
    this.cfg = Object.assign({}, DEFAULT_NET_CONFIG, config);
    this.mqtt = null;
    this.pc = null;
    this.dc = null;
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
    this.pingTimer = null;
    this.watchdogTimer = null;
    this.lastRxTime = 0;
    this.smoothedPing = null;

    this.txSeq = 0;
    this.rxSeq = 0;
    this.seenBursts = new Set();

    if (typeof window !== 'undefined') {
      window.addEventListener('pagehide', () => this.sendBye());
    }
  }

  static generateRoomCode() { return String(Math.floor(100000 + Math.random() * 900000)); }
  static generateSid() { return Math.random().toString(36).slice(2, 10); }

  async connectBrokerWithFallback() {
    let lastErr = null;
    for (const url of this.cfg.MQTT_BROKERS) {
      const client = new MiniMqttClient();
      try {
        await client.connect(url, 5500);
        return { client, url, isChina: url.includes('broker-cn') };
      } catch (err) {
        lastErr = err;
      }
    }
    throw lastErr || new Error('All signaling brokers failed');
  }

  /** Probe a candidate 6-digit room code for 300ms to avoid public-broker collisions */
  probeRoomCollision(client, code) {
    return new Promise((resolve) => {
      const hostTopic = `${this.cfg.ROOM_TOPIC_PREFIX}${code}/h`;
      const guestTopic = `${this.cfg.ROOM_TOPIC_PREFIX}${code}/g`;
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
      client.subscribe(guestTopic);
      client.publish(hostTopic, { t: 'probe', sid: probeSid });

      setTimeout(() => {
        client.onMessage = prevHandler;
        resolve(collided);
      }, this.cfg.COLLISION_PROBE_MS);
    });
  }

  async createRoom(maxCollisionRetries = 3) {
    this.destroy();
    this.role = 'host';
    this.mySid = DualTransportNetworkManager.generateSid();
    const mySid = this.mySid;

    this.cb.onStatus?.('connecting', '连接国内节点...');
    this.cb.onRoomReady?.('------', 'connecting');

    try {
      const { client, isChina } = await this.connectBrokerWithFallback();
      if (this.mySid !== mySid) { client.close(); return; }

      let code = DualTransportNetworkManager.generateRoomCode();
      for (let i = 0; i < maxCollisionRetries; i++) {
        const busy = await this.probeRoomCollision(client, code);
        if (this.mySid !== mySid) { client.close(); return; }
        if (!busy) break;
        code = DualTransportNetworkManager.generateRoomCode();
      }

      this.roomCode = code;
      this.rxTopic = `${this.cfg.ROOM_TOPIC_PREFIX}${code}/h`;
      this.txTopic = `${this.cfg.ROOM_TOPIC_PREFIX}${code}/g`;
      this.mqtt = client;
      this.bindMqtt(client);
      client.subscribe(this.rxTopic);

      this.cb.onStatus?.('waiting', `等待对手 · #${code}`);
      this.cb.onRoomReady?.(code, 'waiting', isChina ? '国内节点已就绪' : '备用节点已就绪');
    } catch (_) {
      if (this.mySid !== mySid) return;
      this.destroy();
      this.cb.onError?.('无法连接国内信令节点，请检查网络后重试。');
    }
  }

  async joinRoom(roomCode) {
    const clean = String(roomCode || '').replace(/\D/g, '').slice(0, 6);
    if (clean.length !== 6) { this.cb.onError?.('请输入 6 位数字房间号'); return; }
    this.destroy();
    this.role = 'guest';
    this.roomCode = clean;
    this.mySid = DualTransportNetworkManager.generateSid();
    this.rxTopic = `${this.cfg.ROOM_TOPIC_PREFIX}${clean}/g`;
    this.txTopic = `${this.cfg.ROOM_TOPIC_PREFIX}${clean}/h`;

    this.cb.onStatus?.('connecting', '1/2 连接国内节点...');
    this.cb.onRoomReady?.(clean, 'joining');
    const mySid = this.mySid;
    try {
      const { client } = await this.connectBrokerWithFallback();
      if (this.mySid !== mySid) { client.close(); return; }
      this.mqtt = client;
      this.bindMqtt(client);
      client.subscribe(this.rxTopic);

      this.cb.onStatus?.('connecting', `2/2 呼叫房主 #${clean}...`);
      const sendJoin = () => {
        if (this.mySid !== mySid || this.connected || this.peerSid) return;
        client.publish(this.txTopic, { t: 'join', sid: mySid });
      };
      sendJoin();
      this.joinRetryTimer = setInterval(sendJoin, 1200);
      this.joinTimeoutTimer = setTimeout(() => {
        if (this.mySid === mySid && !this.connected) {
          this.destroy();
          this.cb.onDisconnected?.(`未找到房间 #${clean} 或房主未在前台。`);
        }
      }, 12000);
    } catch (_) {
      if (this.mySid !== mySid) return;
      this.destroy();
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
        this.enterReconnectingState('国内加速通道波动，正在等待恢复...');
      }
    };
  }

  handleMqttMessage(msg, rxTime) {
    // Respond to room collision probes from other hosts
    if (this.role === 'host' && msg.t === 'probe' && msg.sid) {
      this.mqtt.publish(this.txTopic, { t: 'busy', to: msg.sid });
      return;
    }

    if (this.role === 'host' && msg.t === 'join' && msg.sid) {
      if (this.connected && this.peerSid && this.peerSid !== msg.sid) {
        this.mqtt.publish(this.txTopic, { t: 'full', to: msg.sid });
        return;
      }
      if (this.peerSid === msg.sid) {
        this.mqtt.publish(this.txTopic, { t: 'welcome', to: msg.sid, sid: this.mySid });
        return;
      }
      this.peerSid = msg.sid;
      this.mqtt.publish(this.txTopic, { t: 'welcome', to: msg.sid, sid: this.mySid });
      this.startWebRtcAsHost();
      clearTimeout(this.p2pGraceTimer);
      this.p2pGraceTimer = setTimeout(() => {
        if (!this.connected && this.role === 'host' && this.peerSid) {
          this.mqtt.publish(this.txTopic, { t: 'start', to: this.peerSid, sid: this.mySid, mode: 'relay' });
          this.activateTransport('relay');
        }
      }, this.cfg.P2P_GRACE_MS);
      return;
    }

    if (this.role === 'guest') {
      if (msg.to && msg.to !== this.mySid) return;
      if (msg.t === 'full') { this.destroy(); this.cb.onDisconnected?.('房间已满'); return; }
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
    if (msg.t === 'offer' && this.role === 'guest') { this.handleOffer(msg.sdp); return; }
    if (msg.t === 'answer' && this.role === 'host') { this.handleAnswer(msg.sdp); return; }
    if (msg.t === 'ice' && msg.cand) { this.handleRemoteIce(msg.cand); return; }
    if (msg.t === 'bye') { if (this.connected) { this.destroy(); this.cb.onDisconnected?.('对手已离开房间。'); } return; }
    if (this.connected) this.handleGamePacket(msg, rxTime);
  }

  createRtc() {
    this.closeRtc();
    if (typeof window.RTCPeerConnection === 'undefined') return null;
    const pc = new window.RTCPeerConnection(this.cfg.RTC_CONFIG);
    this.pc = pc;
    this.pendingIce = [];
    this.remoteDescSet = false;
    pc.onicecandidate = (ev) => {
      if (ev.candidate && this.mqtt?.connected && this.peerSid) {
        this.mqtt.publish(this.txTopic, { t: 'ice', to: this.peerSid, sid: this.mySid, cand: ev.candidate });
      }
    };
    pc.oniceconnectionstatechange = () => {
      if (this.pc !== pc) return;
      const st = pc.iceConnectionState;
      if (st === 'failed' || st === 'closed') {
        if (!this.connected && this.role === 'host' && this.peerSid && this.mqtt?.connected) {
          clearTimeout(this.p2pGraceTimer);
          this.mqtt.publish(this.txTopic, { t: 'start', to: this.peerSid, sid: this.mySid, mode: 'relay' });
          this.activateTransport('relay');
        } else if (this.connected && this.transport === 'p2p' && this.mqtt?.connected) {
          this.switchTransport('relay');
        }
      }
    };
    return pc;
  }

  attachDc(dc) {
    this.dc = dc;
    dc.onopen = () => {
      if (this.dc !== dc) return;
      clearTimeout(this.p2pGraceTimer);
      if (!this.connected) this.activateTransport('p2p');
      else if (this.transport !== 'p2p') this.switchTransport('p2p');
    };
    dc.onmessage = (ev) => {
      if (this.dc !== dc) return;
      const rxTime = performance.now();
      try {
        const msg = JSON.parse(ev.data);
        if (msg && typeof msg === 'object') this.handleGamePacket(msg, rxTime);
      } catch (_) {}
    };
    dc.onclose = () => {
      if (this.dc !== dc) return;
      if (this.connected && this.transport === 'p2p' && this.mqtt?.connected) {
        this.switchTransport('relay');
      }
    };
  }

  /** Smoothly transition between 'relay' and 'p2p': reset stale RTT average & rapidly re-probe */
  switchTransport(nextMode) {
    const prevMode = this.transport;
    if (prevMode === nextMode) return;
    this.transport = nextMode;
    this.smoothedPing = null;
    this.cb.onStatus?.('online', nextMode === 'p2p' ? `P2P 直连 · #${this.roomCode}` : `国内加速 · #${this.roomCode}`);
    this.cb.onTransportChange?.(nextMode, prevMode);
    // Fire two rapid probes so halfRtt converges to the new channel within ~150ms
    this.send({ t: 'ping', ts: performance.now() });
    setTimeout(() => { if (this.connected) this.send({ t: 'ping', ts: performance.now() }); }, 150);
  }

  async startWebRtcAsHost() {
    const pc = this.createRtc();
    if (!pc) return;
    try {
      const dc = pc.createDataChannel('game', { ordered: false, maxRetransmits: 0 });
      this.attachDc(dc);
      const offer = await pc.createOffer();
      if (this.pc !== pc) return;
      await pc.setLocalDescription(offer);
      this.mqtt?.publish(this.txTopic, { t: 'offer', to: this.peerSid, sid: this.mySid, sdp: pc.localDescription });
    } catch (_) {}
  }

  async handleOffer(sdp) {
    const pc = this.createRtc();
    if (!pc) return;
    pc.ondatachannel = (ev) => { if (this.pc === pc && ev.channel) this.attachDc(ev.channel); };
    try {
      await pc.setRemoteDescription(new window.RTCSessionDescription(sdp));
      if (this.pc !== pc) return;
      this.remoteDescSet = true;
      this.flushPendingIce();
      const answer = await pc.createAnswer();
      if (this.pc !== pc) return;
      await pc.setLocalDescription(answer);
      this.mqtt?.publish(this.txTopic, { t: 'answer', to: this.peerSid, sid: this.mySid, sdp: pc.localDescription });
    } catch (_) {}
  }

  async handleAnswer(sdp) {
    if (!this.pc) return;
    try {
      await this.pc.setRemoteDescription(new window.RTCSessionDescription(sdp));
      this.remoteDescSet = true;
      this.flushPendingIce();
    } catch (_) {}
  }

  handleRemoteIce(cand) {
    if (!this.pc) return;
    if (!this.remoteDescSet) { this.pendingIce.push(cand); return; }
    this.pc.addIceCandidate(new window.RTCIceCandidate(cand)).catch(() => {});
  }

  flushPendingIce() {
    while (this.pc && this.pendingIce.length > 0) {
      this.pc.addIceCandidate(new window.RTCIceCandidate(this.pendingIce.shift())).catch(() => {});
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

  handleGamePacket(msg, rxTime) {
    this.lastRxTime = rxTime;
    if (this.reconnecting) {
      this.reconnecting = false;
      this.cb.onStatus?.('online', this.transport === 'p2p' ? `P2P 直连 · #${this.roomCode}` : `国内加速 · #${this.roomCode}`);
      this.cb.onReconnected?.();
    }

    if (msg.t === 'ping') { this.send({ t: 'pong', ts: msg.ts }); return; }
    if (msg.t === 'pong') {
      const rtt = Math.max(1, Math.round(rxTime - msg.ts));
      this.smoothedPing = this.smoothedPing === null ? rtt : Math.round(this.smoothedPing + (rtt - this.smoothedPing) * 0.35);
      this.cb.onPing?.(this.smoothedPing);
      return;
    }
    if (typeof msg.seq === 'number') {
      if (msg.seq <= this.rxSeq) return;
      this.rxSeq = msg.seq;
    }
    if (msg.bid) {
      if (this.seenBursts.has(msg.bid)) return;
      this.seenBursts.add(msg.bid);
      if (this.seenBursts.size > 64) this.seenBursts.clear();
    }
    // Pass exact rxTime to game layer for phase-accurate extrapolation
    this.cb.onGameMessage?.(msg, rxTime);
  }

  startHeartbeat() {
    this.stopHeartbeat();
    this.send({ t: 'ping', ts: performance.now() });
    setTimeout(() => { if (this.connected) this.send({ t: 'ping', ts: performance.now() }); }, 450);
    this.pingTimer = setInterval(() => { if (this.connected) this.send({ t: 'ping', ts: performance.now() }); }, this.cfg.HEARTBEAT_MS);
    this.watchdogTimer = setInterval(() => {
      if (!this.connected) return;
      const silentMs = performance.now() - this.lastRxTime;
      if (silentMs > this.cfg.HARD_DISCONNECT_MS) {
        this.destroy();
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

  /** Send discrete unordered commands (ready, handoff, claim, rematch) as a 3-packet burst */
  sendBurst(payload) {
    const bid = Date.now() + '_' + Math.floor(Math.random() * 10000);
    const pkt = Object.assign({ bid }, payload);
    this.send(pkt);
    setTimeout(() => this.send(pkt), 70);
    setTimeout(() => this.send(pkt), 140);
  }

  sendBye() {
    if (this.mqtt?.connected && this.peerSid && this.txTopic) {
      this.mqtt.publish(this.txTopic, { t: 'bye', to: this.peerSid, sid: this.mySid });
    }
  }

  send(payload) {
    if (!this.connected) return false;
    if (this.transport === 'p2p' && this.dc && this.dc.readyState === 'open') {
      try { this.dc.send(JSON.stringify(payload)); return true; } catch (_) {}
    }
    if (this.mqtt?.connected && this.txTopic) {
      return this.mqtt.publish(this.txTopic, Object.assign({ sid: this.mySid }, payload));
    }
    return false;
  }

  closeRtc() {
    try { this.dc?.close(); } catch (_) {}
    try { this.pc?.close(); } catch (_) {}
    this.dc = null; this.pc = null; this.pendingIce = []; this.remoteDescSet = false;
  }

  destroy() {
    this.sendBye();
    this.stopHeartbeat();
    clearInterval(this.joinRetryTimer); clearTimeout(this.joinTimeoutTimer); clearTimeout(this.p2pGraceTimer);
    this.joinRetryTimer = this.joinTimeoutTimer = this.p2pGraceTimer = null;
    this.connected = false; this.reconnecting = false; this.transport = 'none'; this.mySid = ''; this.peerSid = '';
    this.closeRtc();
    if (this.mqtt) { this.mqtt.close(); this.mqtt = null; }
  }
}
