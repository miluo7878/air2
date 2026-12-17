// 网络层：在线发现（MQTT）→ WebRTC 预连接 → DataChannel 传输协议
// 思路：设备一出现就建立并保持 WebRTC 连接，点击发送时几乎零等待；
//       文件数据只走点对点 DataChannel，不经过任何服务器。

import { MqttClient } from './mqtt.js';
import { RoomCipher } from './crypto.js';
import { CUSTOM_TURN } from './config.js';

const BROKERS = [
  'wss://broker-cn.emqx.io:8084/mqtt', // 国内节点优先，跨网络延迟更低
  'wss://broker.emqx.io:8084/mqtt',
  'wss://broker.hivemq.com:8884/mqtt',
  'wss://test.mosquitto.org:8081/mqtt',
];

// 直连优先，逐级兜底：
// 1) host 候选（同一 Wi-Fi 直连，最快）
// 2) STUN 拿公网候选（跨网络打洞；也缓解浏览器 mDNS 隐藏局域网 IP 的问题）
// 3) TURN 中转（打洞失败时；先在 js/config.js 填自己的 TURN，否则用内置公共 TURN）
// 4) 以上都不行 → 自动改走公网 MQTT 中继（relayBinary / relayJSON）
// 无论走哪一级，数据都是端到端加密的。
export const ICE_SERVERS = [
  { urls: ['stun:stun.qq.com:3478', 'stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] },
];
if (Array.isArray(CUSTOM_TURN.urls) && CUSTOM_TURN.urls.length) {
  ICE_SERVERS.push({
    urls: CUSTOM_TURN.urls,
    username: CUSTOM_TURN.username || '',
    credential: CUSTOM_TURN.credential || '',
  });
}
ICE_SERVERS.push({
  urls: ['turn:openrelay.metered.ca:80', 'turn:openrelay.metered.ca:443', 'turn:openrelay.metered.ca:443?transport=tcp'],
  username: 'openrelayproject',
  credential: 'openrelayproject',
});

const CHUNK = 64 * 1024;          // 点对点每帧 64KB，兼容所有浏览器
const HIGH = 4 * 1024 * 1024;     // 发送缓冲高水位：加大窗口，跑满带宽
const LOW = 1024 * 1024;          // bufferedamountlow 触发阈值
const HB_MS = 4000;               // 在线心跳
const PEER_TTL = 15000;           // 心跳过期时间
const P2P_WAIT = 2500;            // 发送前最多等这么久让直连就绪，超时自动改用中继
const RELAY_CHUNK = 32 * 1024;    // 中继模式每块 32KB（加密后直接作为 MQTT 报文）
const RELAY_HIGH = 1024 * 1024;   // 中继发送缓冲区上限
const RELAY_PACE = 4;             // 中继每块之间稍作间隔，避免公共 broker 限流丢消息
const RELAY_MAX_NACK = 5;         // 缺块重传最多尝试次数
const RELAY_MAGIC = 0x01;         // 中继二进制帧首字节标记（文本密文都是可打印字符，不会冲突）

function uid() {
  if (globalThis.crypto?.randomUUID) return crypto.randomUUID().replace(/-/g, '').slice(0, 16);
  return (Math.random().toString(36).slice(2, 10) + Date.now().toString(36)).slice(0, 16);
}

function kindOf(file) {
  if (file.type.startsWith('image/')) return 'image';
  if (file.type.startsWith('video/')) return 'video';
  return 'file';
}

// 一对设备之间的 WebRTC 连接（带缓冲重试与等待者队列）
class Conn {
  constructor(net, peerId) {
    this.net = net;
    this.peerId = peerId;
    this.pc = null;
    this.dc = null;
    this.pendingIce = [];
    this.waiters = [];
    this.startedAt = 0;
    this.state = 'new';
    this.stateAt = 0;
    this.attempts = 0;
  }

  isOpen() {
    if (!this.dc || this.dc.readyState !== 'open' || !this.pc) return false;
    // 对端刷新/掉线时 datachannel 可能短暂还是 open，但底层连接已经不是 connected
    const st = this.pc.connectionState;
    return st === undefined || st === 'connected';
  }

  makePc() {
    this.closePc();
    const pc = new RTCPeerConnection({ iceServers: ICE_SERVERS });
    this.pc = pc;
    this.startedAt = Date.now();
    this.state = 'new';
    this.stateAt = this.startedAt;
    this.attempts++;
    pc.onicecandidate = (e) => {
      const c = e.candidate;
      if (!c) return;
      // 只传纯数据，兼容不支持 toJSON 的浏览器
      this.net.signal(this.peerId, {
        t: 'ice',
        c: {
          candidate: c.candidate,
          sdpMid: c.sdpMid,
          sdpMLineIndex: c.sdpMLineIndex,
          usernameFragment: c.usernameFragment,
        },
      });
    };
    pc.onconnectionstatechange = () => {
      this.state = pc.connectionState;
      this.stateAt = Date.now();
      console.debug('[rtc]', this.peerId.slice(0, 6), 'connectionState =', this.state);
      this.net.emitPeers();
    };
    pc.oniceconnectionstatechange = () => {
      console.debug('[rtc]', this.peerId.slice(0, 6), 'iceConnectionState =', pc.iceConnectionState);
    };
    pc.ondatachannel = (e) => this.bind(e.channel);
    return pc;
  }

  closePc() {
    if (this.pc) {
      try { this.pc.close(); } catch {}
    }
    this.pc = null;
    this.pendingIce = [];
  }

  close() {
    this.closePc();
    this.rejectWaiters();
  }

  // 发起方：创建 DataChannel 并发 offer
  async dial() {
    const pc = this.makePc();
    try {
      const dc = pc.createDataChannel('adw', { ordered: true });
      this.bind(dc);
      const offer = await pc.createOffer();
      await pc.setLocalDescription(offer);
      if (this.pc !== pc) return;
      const d = pc.localDescription;
      this.net.signal(this.peerId, { t: 'offer', sdp: { type: d.type, sdp: d.sdp } });
    } catch (e) {
      this.net.hooks.onError?.(e);
    }
  }

  // 应答方：收到 offer，生成 answer
  async accept(sdp) {
    const pc = this.makePc();
    try {
      await pc.setRemoteDescription(sdp);
      if (this.pc !== pc) return;
      this.flushIce();
      const answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);
      if (this.pc !== pc) return;
      const d = pc.localDescription;
      this.net.signal(this.peerId, { t: 'answer', sdp: { type: d.type, sdp: d.sdp } });
    } catch (e) {
      this.net.hooks.onError?.(e);
    }
  }

  // 发起方：收到 answer
  async answer(sdp) {
    const pc = this.pc;
    if (!pc) return;
    try {
      await pc.setRemoteDescription(sdp);
      if (this.pc !== pc) return;
      this.flushIce();
    } catch (e) {
      this.net.hooks.onError?.(e);
    }
  }

  addIce(c) {
    if (!this.pc || !this.pc.remoteDescription) {
      this.pendingIce.push(c);
      return;
    }
    this.pc.addIceCandidate(c).catch(() => {});
  }

  flushIce() {
    const list = this.pendingIce.splice(0);
    for (const c of list) this.pc?.addIceCandidate(c).catch(() => {});
  }

  bind(dc) {
    this.dc = dc;
    dc.binaryType = 'arraybuffer';
    dc.bufferedAmountLowThreshold = LOW;
    dc.onopen = () => {
      if (this.dc !== dc) return;
      console.debug('[rtc]', this.peerId.slice(0, 6), 'datachannel open');
      this.attempts = 0;
      this.resolveWaiters();
      this.net.emitPeers();
    };
    dc.onclose = () => {
      if (this.dc !== dc) return;
      this.rejectWaiters();
      this.net.onChannelClosed(this.peerId);
    };
    dc.onmessage = (e) => {
      if (this.dc !== dc) return;
      this.net.onChannelMessage(this.peerId, e.data, 'p2p');
    };
  }

  // 等待通道打开，返回 true / false（不抛错：连不上就走中继）
  waitOpen(ms) {
    if (this.isOpen()) return Promise.resolve(true);
    return new Promise((resolve) => {
      const w = { resolve, timer: 0 };
      w.timer = setTimeout(() => {
        this.waiters = this.waiters.filter((x) => x !== w);
        resolve(false);
      }, ms);
      this.waiters.push(w);
    });
  }

  resolveWaiters() {
    for (const w of this.waiters.splice(0)) {
      clearTimeout(w.timer);
      w.resolve(true);
    }
  }

  rejectWaiters() {
    for (const w of this.waiters.splice(0)) {
      clearTimeout(w.timer);
      w.resolve(false);
    }
  }
}

export class Net {
  constructor({ id, name, note = '', remarks = null, secret, relayOnly = false, hooks = {} }) {
    this.me = { id: id || uid(), name, note };
    this.remarks = remarks instanceof Map ? remarks : new Map(); // 我给其他设备起的备注：peerId -> 备注
    this.secret = secret;
    this.relayOnly = relayOnly;
    this.hooks = hooks;
    this.peers = new Map();          // id -> { id, name, note, lastSeen }
    this.conns = new Map();          // id -> Conn
    this.transfers = new Map();      // id -> transfer
    this.incomingByPeer = new Map(); // peerId -> 正在接收的 transfer
    this.sendQueues = new Map();     // peerId -> Promise（发送串行化）
    this.roomId = '';
    this.cipher = null;
    this.mqtt = null;
    this._pubChain = Promise.resolve();
    this._rxChain = Promise.resolve();
    this._relayChains = new Map();   // peerId -> Promise（中继发送串行化，保证顺序）
    this._byePayload = null;
    this._timers = [];
  }

  async start() {
    this.cipher = await RoomCipher.create(this.secret);
    this.roomId = this.cipher.topicId;
    this.cipher.encrypt({ t: 'bye', from: this.me.id }).then((p) => { this._byePayload = p; }).catch(() => {});

    this.mqtt = new MqttClient(BROKERS, 'adw_' + uid());
    this.mqtt.onstatus = (s) => {
      this.hooks.onStatus?.(s);
      if (s === 'online') this.onOnline();
    };
    this.mqtt.onmessage = (topic, payload) => this.onMqtt(topic, payload);
    this.mqtt.start();

    this._timers.push(setInterval(() => this.tick(), 1000));
    this._timers.push(setInterval(() => this.tickAcks(), 150));
    this._timers.push(setInterval(() => this.hb(false), HB_MS));

    // 离开页面时尽力广播下线；回到前台时立刻重新广播，手机切回页面能更快恢复
    window.addEventListener('pagehide', () => this.bye());
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) this.hb(true);
    });
  }

  stop() {
    this.bye();
    for (const t of this._timers) clearInterval(t);
    this._timers = [];
    for (const c of this.conns.values()) c.close();
    this.mqtt?.stop();
  }

  /* ---------------- MQTT 收发 ---------------- */

  onOnline() {
    this.mqtt.subscribe(`adw/${this.roomId}/p`);
    this.mqtt.subscribe(`adw/${this.roomId}/s/${this.me.id}`);
    this.mqtt.subscribe(`adw/${this.roomId}/d/${this.me.id}/+`); // 中继数据（任意发件人）
    this.hb(true);
  }

  pub(topic, obj) {
    if (!this.mqtt?.online) return;
    this._pubChain = this._pubChain
      .then(async () => {
        if (!this.mqtt?.online) return;
        const payload = await this.cipher.encrypt(obj);
        this.mqtt.publish(topic, payload);
      })
      .catch(() => {});
  }

  signal(peerId, obj) {
    this.pub(`adw/${this.roomId}/s/${peerId}`, { ...obj, from: this.me.id });
  }

  hb(hello) {
    this.pub(`adw/${this.roomId}/p`, {
      t: hello ? 'hello' : 'hb',
      from: this.me.id,
      name: this.me.name,
      note: this.me.note,
    });
  }

  // 修改自己给自己的备注（会广播给其他人看）
  setSelfNote(note) {
    this.me.note = note || '';
    this.hb(true);
  }

  // 修改我给某个设备起的备注（只保存在本机）
  setRemark(peerId, remark) {
    if (remark) this.remarks.set(peerId, remark);
    else this.remarks.delete(peerId);
    const label = this.labelOf(peerId);
    if (label) {
      for (const tr of this.transfers.values()) {
        if (tr.peerId === peerId && tr.peerName !== label) {
          tr.peerName = label;
          this.emitTransfer(tr);
        }
      }
    }
    this.emitPeers();
  }

  // 显示名优先级：我给他起的备注 > 他自己设置的备注 > 默认设备名
  labelOf(peerId) {
    const remark = this.remarks.get(peerId);
    if (remark) return remark;
    const p = this.peers.get(peerId);
    if (p) return p.note || p.name;
    return '';
  }

  bye() {
    if (!this.mqtt?.online || !this._byePayload) return;
    this.mqtt.publish(`adw/${this.roomId}/p`, this._byePayload);
  }

  onMqtt(topic, payload) {
    // 解密是异步的，这里串行处理，保证 offer / answer / ICE 候选 / 中继数据的顺序不乱
    this._rxChain = this._rxChain
      .then(async () => {
        const dataPrefix = `adw/${this.roomId}/d/${this.me.id}/`;
        if (topic.startsWith(dataPrefix)) {
          const senderId = topic.slice(dataPrefix.length);
          if (!senderId || senderId === this.me.id) return;
          if (payload[0] === RELAY_MAGIC) {
            const buf = await this.relayDecrypt(payload);
            if (buf) this.onChannelMessage(senderId, buf, 'relay');
          } else {
            const env = await this.cipher.decrypt(payload);
            if (!env || env.from !== senderId || !env.m) return;
            this.onChannelMessage(senderId, JSON.stringify(env.m), 'relay');
          }
          return;
        }
        const msg = await this.cipher.decrypt(payload);
        if (!msg || !msg.from || msg.from === this.me.id) return;
        if (topic.endsWith('/p')) this.onPresence(msg);
        else if (topic === `adw/${this.roomId}/s/${this.me.id}`) this.onSignal(msg);
      })
      .catch(() => {});
  }

  onPresence(msg) {
    const id = msg.from;
    if (msg.t === 'bye') {
      if (this.peers.has(id)) this.dropPeer(id);
      return;
    }
    let p = this.peers.get(id);
    const known = !!p;
    if (!p) {
      p = { id, name: msg.name || '未知设备', note: '', lastSeen: 0 };
      this.peers.set(id, p);
    }
    p.lastSeen = Date.now();
    const newNote = typeof msg.note === 'string' ? msg.note : '';
    const changed = (msg.name && msg.name !== p.name) || newNote !== p.note;
    if (msg.name) p.name = msg.name;
    p.note = newNote;

    if (!known) {
      // 新设备：id 小的一方立即主动建连；否则回一个心跳，让对方尽快发现我
      if (this.isInitiator(id)) this.kickDial(id);
      this.hb(false);
      this.emitPeers();
    } else if (changed || msg.t === 'hello') {
      if (msg.t === 'hello') this.hb(false);
      this.emitPeers();
    }
  }

  onSignal(msg) {
    const from = msg.from;
    if (!this.peers.has(from)) return; // 还没发现对方，等心跳到了会重试
    switch (msg.t) {
      case 'offer': this.onOffer(from, msg.sdp); break;
      case 'answer': this.conns.get(from)?.answer(msg.sdp); break;
      case 'ice': this.conns.get(from)?.addIce(msg.c); break;
      case 'wake': if (this.isInitiator(from)) this.kickDial(from); break;
      default: this.hooks.onCallSignal?.(from, msg); break; // 视频通话信令交给 call.js 处理
    }
  }

  async onOffer(peerId, sdp) {
    if (this.relayOnly) return;
    const c = this.conns.get(peerId);
    if (c?.isOpen()) return;
    // 我是发起方且已有进行中的连接，忽略对端（可能是过期的）offer
    if (this.isInitiator(peerId) && c?.pc) return;
    await this.conn(peerId).accept(sdp);
  }

  /* ---------------- 中继通道：直连不通时用 MQTT 传输（端到端加密） ---------------- */

  relayTopic(peerId) {
    return `adw/${this.roomId}/d/${peerId}/${this.me.id}`;
  }

  relayQueue(peerId, fn) {
    const prev = this._relayChains.get(peerId) || Promise.resolve();
    const run = prev.then(fn);
    this._relayChains.set(peerId, run.catch(() => {}));
    return run;
  }

  relayJSON(peerId, obj) {
    if (!this.mqtt?.online) return false;
    this.relayQueue(peerId, async () => {
      if (!this.mqtt?.online) return;
      const payload = await this.cipher.encrypt({ from: this.me.id, m: obj });
      this.mqtt.publish(this.relayTopic(peerId), payload);
    }).catch(() => {});
    return true;
  }

  // 中继数据块：明文 = [4 字节块偏移][数据]，加密后 = [0x01][12 字节 iv][密文]
  relayBinary(peerId, buf, offset) {
    return this.relayQueue(peerId, async () => {
      // 等发送缓冲降下来再发，避免大文件把内存顶爆
      while (this.mqtt?.online && this.mqtt.bufferedAmount() > RELAY_HIGH) {
        await new Promise((r) => setTimeout(r, 10));
      }
      if (!this.mqtt?.online) throw new Error('网络已断开');
      const plain = new Uint8Array(4 + buf.byteLength);
      new DataView(plain.buffer).setUint32(0, offset);
      plain.set(new Uint8Array(buf), 4);
      const iv = crypto.getRandomValues(new Uint8Array(12));
      const ct = await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, this.cipher.key, plain);
      const out = new Uint8Array(1 + 12 + ct.byteLength);
      out[0] = RELAY_MAGIC;
      out.set(iv, 1);
      out.set(new Uint8Array(ct), 13);
      if (!this.mqtt.publish(this.relayTopic(peerId), out)) throw new Error('中继发送失败');
    });
  }

  async relayDecrypt(payload) {
    try {
      const iv = payload.subarray(1, 13);
      const ct = payload.subarray(13);
      return await crypto.subtle.decrypt({ name: 'AES-GCM', iv }, this.cipher.key, ct);
    } catch {
      return null;
    }
  }

  /* ---------------- 连接管理 ---------------- */

  isInitiator(peerId) {
    return this.me.id < peerId;
  }

  conn(peerId) {
    let c = this.conns.get(peerId);
    if (!c) {
      c = new Conn(this, peerId);
      this.conns.set(peerId, c);
    }
    return c;
  }

  dial(peerId) {
    this.conn(peerId).dial();
  }

  // 只在没有进行中的连接（或连接已失败）时才发起，避免反复重建打断正在协商的连接
  kickDial(peerId, force = false) {
    if (this.relayOnly) return;
    const c = this.conn(peerId);
    if (c.isOpen()) return;
    const st = c.pc?.connectionState || '';
    if (!force && c.pc && st !== 'failed' && st !== 'closed') return;
    c.dial();
  }

  dropPeer(peerId) {
    const c = this.conns.get(peerId);
    if (c) {
      c.close();
      this.conns.delete(peerId);
    }
    this.peers.delete(peerId);
    this.failTransfers(peerId);
    this.emitPeers();
  }

  failTransfers(peerId, p2pOnly = false) {
    for (const tr of this.transfers.values()) {
      if (tr.peerId !== peerId) continue;
      if (p2pOnly && tr.via === 'relay') continue; // 中继传输不受点对点断开影响
      if (tr.status === 'waiting' || tr.status === 'sending' || tr.status === 'receiving') {
        tr.status = 'failed';
        tr.error = '对方已离线或连接中断';
        this.emitTransfer(tr);
      }
    }
    const cur = this.incomingByPeer.get(peerId);
    if (cur && (!p2pOnly || cur.via !== 'relay')) this.incomingByPeer.delete(peerId);
  }

  onChannelClosed(peerId) {
    this.failTransfers(peerId, true);
    this.emitPeers();
  }

  tick() {
    const now = Date.now();
    for (const [id, p] of this.peers) {
      if (now - p.lastSeen > PEER_TTL) {
        this.dropPeer(id);
        continue;
      }
      if (this.relayOnly || !this.isInitiator(id)) continue;
      const c = this.conns.get(id);
      if (c?.isOpen()) continue;
      if (!c || !c.pc) {
        this.kickDial(id);
        continue;
      }
      // 协商中的连接不要打断，只有明显卡住或已失败时才重建；多次失败后放慢重试
      const st = c.pc.connectionState || '';
      const sinceState = now - (c.stateAt || 0);
      const sinceStart = now - c.startedAt;
      const backoff = Math.min(30000, 4000 + (c.attempts - 1) * 4000);
      if (st === 'connecting' && sinceStart < 12000) continue;
      if (st === 'connected' && sinceState < 5000) continue;
      if ((st === 'new' || st === '') && sinceStart < backoff) continue;
      if (st === 'disconnected' && sinceState < 3000) continue;
      this.kickDial(id, true);
    }
  }

  emitPeers() {
    this.hooks.onPeers?.();
  }

  emitTransfer(tr) {
    this.hooks.onTransfer?.(tr);
  }

  touch(tr) {
    const now = performance.now();
    if (now - (tr._emitAt || 0) > 80) {
      tr._emitAt = now;
      this.emitTransfer(tr);
    }
  }

  // 优先用电对点直连；直连迟迟不通就自动改用 MQTT 中继，保证一定能发出去
  async pickTransport(peerId) {
    if (this.relayOnly) return 'relay';
    const c = this.conn(peerId);
    if (c.isOpen()) return 'p2p';
    if (this.isInitiator(peerId)) this.kickDial(peerId);
    else this.signal(peerId, { t: 'wake' });
    const ok = await c.waitOpen(P2P_WAIT);
    return ok && c.isOpen() ? 'p2p' : 'relay';
  }

  // 按这条传输所用的通道发送控制消息
  sendControl(tr, obj) {
    if (tr.via === 'relay') {
      return this.relayJSON(tr.peerId, obj);
    }
    const dc = this.conns.get(tr.peerId)?.dc;
    if (!dc || dc.readyState !== 'open') return false;
    try {
      dc.send(JSON.stringify(obj));
      return true;
    } catch {
      return false;
    }
  }

  /* ---------------- 发送 ---------------- */

  async send(peerId, { text = '', files = [] } = {}) {
    const peer = this.peers.get(peerId);
    if (!peer) throw new Error('设备已离线');
    const via = await this.pickTransport(peerId);

    const items = files.map((file) => ({
      id: uid(),
      name: file.name || '未命名文件',
      size: file.size,
      mime: file.type || 'application/octet-stream',
      kind: kindOf(file),
      file,
    }));
    const total = items.reduce((s, it) => s + it.size, 0);
    const tr = {
      id: uid(),
      dir: 'out',
      peerId,
      peerName: this.labelOf(peerId) || peer.name,
      items,
      text: text || null,
      hasText: !!text,
      total,
      bytes: 0,
      via,
      status: 'waiting',
      createdAt: Date.now(),
    };
    this.transfers.set(tr.id, tr);
    this.emitTransfer(tr);

    const sent = this.sendControl(tr, {
      t: 'req',
      id: tr.id,
      from: { id: this.me.id, name: this.me.name, note: this.me.note },
      text: !!text,
      items: items.map(({ id, name, size, mime, kind }) => ({ id, name, size, mime, kind })),
    });
    if (!sent) {
      tr.status = 'failed';
      tr.error = '连接已断开';
      this.emitTransfer(tr);
      throw new Error('发送失败，请重试');
    }
    return tr;
  }

  pump(tr) {
    const prev = this.sendQueues.get(tr.peerId) || Promise.resolve();
    const run = prev.then(() => this.pumpNow(tr));
    this.sendQueues.set(tr.peerId, run.catch(() => {}));
    return run;
  }

  async pumpNow(tr) {
    const via = tr.via || 'p2p';
    const dc = via === 'p2p' ? this.conns.get(tr.peerId)?.dc : null;
    if (via === 'p2p' && (!dc || dc.readyState !== 'open')) {
      tr.status = 'failed';
      tr.error = '连接已断开';
      this.emitTransfer(tr);
      return;
    }
    const chunkSize = via === 'p2p' ? CHUNK : RELAY_CHUNK;
    try {
      if (tr.text) this.sendControl(tr, { t: 'text', id: tr.id, text: tr.text });
      for (const it of tr.items) {
        this.sendControl(tr, { t: 'start', id: tr.id, item: it.id, chunk: chunkSize });
        const file = it.file;
        let off = 0;
        while (off < file.size) {
          if (via === 'p2p') {
            await this.drain(dc);
            if (dc.readyState !== 'open') throw new Error('连接已断开');
          }
          const end = Math.min(off + chunkSize, file.size);
          const buf = await file.slice(off, end).arrayBuffer();
          if (via === 'p2p') {
            dc.send(buf);
          } else {
            await this.relayBinary(tr.peerId, buf, off);
            await new Promise((r) => setTimeout(r, RELAY_PACE));
          }
          off = end;
          it.sent = off;
        }
      }
      this.sendControl(tr, { t: 'done', id: tr.id });
      tr.pumped = true;
    } catch (e) {
      tr.status = 'failed';
      tr.error = e?.message || '发送失败';
      this.emitTransfer(tr);
    }
  }

  // 等发送缓冲降到低水位，保证内存占用小且吞吐高
  drain(dc) {
    if (dc.bufferedAmount <= HIGH) return Promise.resolve();
    return new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) return;
        done = true;
        dc.removeEventListener('bufferedamountlow', onLow);
        clearInterval(poll);
        resolve();
      };
      const onLow = () => finish();
      dc.addEventListener('bufferedamountlow', onLow);
      const poll = setInterval(() => {
        if (dc.readyState !== 'open' || dc.bufferedAmount <= HIGH) finish();
      }, 30);
    });
  }

  /* ---------------- 接收与协议处理 ---------------- */

  respond(tr, ok) {
    if (!this.sendControl(tr, ok ? { t: 'accept', id: tr.id } : { t: 'reject', id: tr.id })) {
      tr.status = 'failed';
      tr.error = '连接已断开';
      this.emitTransfer(tr);
      return;
    }
    if (ok) {
      tr.status = 'receiving';
      tr.startedAt = Date.now();
      this.incomingByPeer.set(tr.peerId, tr);
    } else {
      tr.status = 'rejected';
    }
    this.emitTransfer(tr);
  }

  onChannelMessage(peerId, data, via) {
    if (typeof data === 'string') {
      let msg;
      try { msg = JSON.parse(data); } catch { return; }
      this.onMsg(peerId, msg, via);
    } else if (via === 'relay') {
      this.onRelayChunk(peerId, data);
    } else {
      this.onBinary(peerId, data);
    }
  }

  onMsg(peerId, msg, via) {
    switch (msg.t) {
      case 'req': {
        if (!msg.id || this.transfers.has(msg.id)) return;
        const items = (msg.items || []).map((it) => ({
          id: it.id,
          name: it.name,
          size: it.size,
          mime: it.mime,
          kind: it.kind || 'file',
          got: 0,
          parts: [],
          chunkMap: null,
          chunkSize: 0,
          finished: false,
          blob: null,
          url: null,
        }));
        const tr = {
          id: msg.id,
          dir: 'in',
          peerId,
          peerName: this.labelOf(peerId) || msg.from?.note || msg.from?.name || '未知设备',
          items,
          text: null,
          hasText: !!msg.text,
          total: items.reduce((s, it) => s + it.size, 0),
          bytes: 0,
          via: via || 'p2p',
          status: 'pending',
          createdAt: Date.now(),
          _cur: null,
        };
        this.transfers.set(tr.id, tr);
        this.hooks.onRequest?.(tr);
        break;
      }
      case 'accept': {
        const tr = this.transfers.get(msg.id);
        if (!tr || tr.dir !== 'out' || tr.status !== 'waiting') return;
        tr.status = 'sending';
        tr.startedAt = Date.now();
        this.emitTransfer(tr);
        this.pump(tr);
        break;
      }
      case 'reject': {
        const tr = this.transfers.get(msg.id);
        if (!tr || tr.dir !== 'out' || tr.status !== 'waiting') return;
        tr.status = 'rejected';
        tr.finishedAt = Date.now();
        this.emitTransfer(tr);
        break;
      }
      case 'text': {
        const tr = this.transfers.get(msg.id);
        if (!tr || tr.dir !== 'in') return;
        tr.text = msg.text;
        this.emitTransfer(tr);
        break;
      }
      case 'start': {
        const tr = this.transfers.get(msg.id);
        if (!tr || tr.dir !== 'in' || tr.status !== 'receiving') return;
        const it = tr.items.find((x) => x.id === msg.item);
        if (!it) return;
        tr._cur = it;
        this.incomingByPeer.set(peerId, tr);
        if (tr.via === 'relay') {
          // 中继模式：按偏移收块，重传时保留已收到的块
          if (!it.chunkMap && !it.finished) {
            it.chunkMap = new Map();
            it.got = 0;
          }
          it.chunkSize = msg.chunk || RELAY_CHUNK;
          if (it.size === 0 && !it.finished) {
            this.finishItem(it);
            it.finished = true;
            tr._cur = null;
          }
        } else {
          it.parts = [];
          it.got = 0;
          if (it.size === 0) {
            this.finishItem(it);
            tr._cur = null;
          }
        }
        break;
      }
      case 'done': {
        const tr = this.transfers.get(msg.id);
        if (!tr || tr.dir !== 'in' || tr.status !== 'receiving') return;
        if (tr.via === 'relay') {
          // 有缺块就让对方补发，补齐后对方会再发一次 done
          let missing = null;
          for (const it of tr.items) {
            if (it.finished) continue;
            if (!this.tryFinishRelayItem(it)) {
              const offs = this.missingOffsets(it);
              if (offs.length && !missing) missing = { item: it.id, offs };
            }
          }
          if (missing && (tr._nacks || 0) < RELAY_MAX_NACK) {
            tr._nacks = (tr._nacks || 0) + 1;
            this.sendControl(tr, { t: 'nack', id: tr.id, item: missing.item, offs: missing.offs });
            return;
          }
          tr._cur = null;
        } else {
          tr._cur = null;
        }
        tr.status = 'done';
        tr.finishedAt = Date.now();
        tr.bytes = tr.total;
        if (this.incomingByPeer.get(peerId) === tr) this.incomingByPeer.delete(peerId);
        this.emitTransfer(tr);
        this.sendControl(tr, { t: 'received', id: tr.id });
        break;
      }
      case 'nack': {
        const tr = this.transfers.get(msg.id);
        if (!tr || tr.dir !== 'out' || tr.status !== 'sending') return;
        const it = tr.items.find((x) => x.id === msg.item);
        if (!it || !it.file) return;
        const offs = Array.isArray(msg.offs) ? msg.offs : [];
        const prev = this.sendQueues.get(tr.peerId) || Promise.resolve();
        const run = prev.then(() => this.resendRelay(tr, it, offs));
        this.sendQueues.set(tr.peerId, run.catch(() => {}));
        break;
      }
      case 'ack': {
        const tr = this.transfers.get(msg.id);
        if (!tr || tr.dir !== 'out' || tr.status !== 'sending') return;
        tr.bytes = Math.max(tr.bytes, Math.min(tr.total, msg.bytes || 0));
        this.touch(tr);
        break;
      }
      case 'received': {
        const tr = this.transfers.get(msg.id);
        if (!tr || tr.dir !== 'out') return;
        tr.status = 'done';
        tr.bytes = tr.total;
        tr.finishedAt = Date.now();
        this.emitTransfer(tr);
        break;
      }
      default:
        break;
    }
  }

  onBinary(peerId, buf) {
    const tr = this.incomingByPeer.get(peerId);
    if (!tr || tr.status !== 'receiving') return;
    const it = tr._cur;
    if (!it) return;
    it.parts.push(buf);
    it.got += buf.byteLength;
    tr.bytes = Math.min(tr.total, tr.bytes + buf.byteLength);
    if (it.got >= it.size) {
      this.finishItem(it);
      tr._cur = null;
    }
    this.touch(tr);
  }

  // 中继模式收块：解密后的明文是 [4 字节偏移][数据]，可以乱序、重复
  onRelayChunk(peerId, buf) {
    const tr = this.incomingByPeer.get(peerId);
    if (!tr || tr.status !== 'receiving' || tr.via !== 'relay') return;
    const it = tr._cur;
    if (!it || !it.chunkMap || buf.byteLength <= 4) return;
    const offset = new DataView(buf).getUint32(0);
    if (it.chunkMap.has(offset)) return;
    const chunk = buf.slice(4);
    it.chunkMap.set(offset, chunk);
    it.got += chunk.byteLength;
    tr.bytes = Math.min(tr.total, tr.bytes + chunk.byteLength);
    this.touch(tr);
  }

  tryFinishRelayItem(it) {
    if (it.finished) return true;
    if (!it.chunkMap || it.got < it.size) return false;
    const offsets = [...it.chunkMap.keys()].sort((a, b) => a - b);
    const parts = [];
    let pos = 0;
    for (const o of offsets) {
      if (o !== pos) return false;
      const c = it.chunkMap.get(o);
      parts.push(c);
      pos += c.byteLength;
    }
    if (pos < it.size) return false;
    it.blob = new Blob(parts, { type: it.mime || '' });
    it.url = URL.createObjectURL(it.blob);
    it.chunkMap = null;
    it.finished = true;
    return true;
  }

  missingOffsets(it) {
    if (!it.chunkMap || it.finished) return [];
    const cs = it.chunkSize || RELAY_CHUNK;
    const out = [];
    for (let pos = 0; pos < it.size; pos += cs) {
      if (!it.chunkMap.has(pos)) out.push(pos);
    }
    return out;
  }

  async resendRelay(tr, it, offs) {
    try {
      this.sendControl(tr, { t: 'start', id: tr.id, item: it.id, chunk: RELAY_CHUNK });
      for (const off of offs) {
        const end = Math.min(off + RELAY_CHUNK, it.file.size);
        const buf = await it.file.slice(off, end).arrayBuffer();
        await this.relayBinary(tr.peerId, buf, off);
        await new Promise((r) => setTimeout(r, RELAY_PACE));
      }
      this.sendControl(tr, { t: 'done', id: tr.id });
    } catch (e) {
      tr.status = 'failed';
      tr.error = e?.message || '发送失败';
      this.emitTransfer(tr);
    }
  }

  finishItem(it) {
    it.blob = new Blob(it.parts, { type: it.mime || '' });
    it.url = URL.createObjectURL(it.blob);
    it.parts = [];
  }

  tickAcks() {
    for (const tr of this.transfers.values()) {
      if (tr.dir !== 'in' || tr.status !== 'receiving') continue;
      if (tr.bytes === tr._acked) continue;
      tr._acked = tr.bytes;
      this.sendControl(tr, { t: 'ack', id: tr.id, bytes: tr.bytes });
      this.emitTransfer(tr);
    }
  }
}
