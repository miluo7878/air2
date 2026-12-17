// 视频通话模块：
// - 信令复用 Net 的加密 MQTT 通道（call-* 消息）
// - 媒体走独立的 RTCPeerConnection，音频 + 视频来自同一个 MediaStream（RTP 时间戳同步，音画一致）
// - 连接中断/失败时自动 ICE 重启重连；协商冲突用「发起方强硬 / 接听方让步」解决，避免报错
// - 摄像头不可用时自动降级为语音通话

import { ICE_SERVERS } from './net.js';

const RING_TIMEOUT = 35000; // 呼叫等待时间
const MAX_RESTARTS = 3;     // 最多重连次数

function cid() {
  if (globalThis.crypto?.randomUUID) return crypto.randomUUID().replace(/-/g, '').slice(0, 12);
  return Math.random().toString(36).slice(2, 10) + Date.now().toString(36);
}

export class Call {
  constructor(net, hooks = {}) {
    this.net = net;
    this.hooks = hooks;
    this.state = { kind: 'idle', peerId: null, peerName: '', callId: null, connectedAt: 0 };
    this.isCaller = false;
    this.callId = null;
    this.peerId = null;
    this.peerName = '';
    this.pc = null;
    this.localStream = null;
    this.remoteStream = null;
    this.incoming = null;     // 正在响铃的来电 { callId, peerId, peerName }
    this.pendingOffer = null; // 媒体还没准备好时先收到的 offer
    this.pendingIce = [];     // 还没应用远端描述时先收到的候选
    this.makingOffer = false;
    this.reconnectAttempts = 0;
    this.ringTimer = 0;
    this.discTimer = 0;
  }

  isBusy() {
    return this.state.kind !== 'idle';
  }

  send(obj) {
    if (!this.peerId || !this.callId) return;
    this.net.signal(this.peerId, { ...obj, callId: obj.callId || this.callId });
  }

  setState(kind, extra = {}) {
    const connectedAt = kind === 'active' ? (this.state.connectedAt || Date.now()) : 0;
    this.state = { kind, peerId: this.peerId, peerName: this.peerName, callId: this.callId, connectedAt, ...extra };
    this.hooks.onState?.(this.state);
  }

  /* ---------------- 本地媒体 ---------------- */

  async ensureMedia() {
    if (this.localStream) return;
    if (!navigator.mediaDevices?.getUserMedia) {
      throw new Error('当前页面无法使用摄像头/麦克风（需要通过 HTTPS 访问）');
    }
    const audio = { echoCancellation: true, noiseSuppression: true, autoGainControl: true };
    const video = { width: { ideal: 1280 }, height: { ideal: 720 }, frameRate: { ideal: 30 } };
    try {
      this.localStream = await navigator.mediaDevices.getUserMedia({ audio, video });
    } catch (e) {
      if (e?.name === 'NotAllowedError' || e?.name === 'SecurityError') {
        throw new Error('需要允许摄像头和麦克风权限');
      }
      // 没有摄像头或被占用：退化为语音通话，避免直接失败
      try {
        this.localStream = await navigator.mediaDevices.getUserMedia({ audio });
        this.hooks.onToast?.('未检测到可用摄像头，已改为语音通话');
      } catch {
        throw new Error('无法打开摄像头或麦克风');
      }
    }
    this.hooks.onLocalStream?.(this.localStream);
  }

  toggleMic() {
    const t = this.localStream?.getAudioTracks()[0];
    if (!t) return null;
    t.enabled = !t.enabled;
    return t.enabled;
  }

  toggleCam() {
    const t = this.localStream?.getVideoTracks()[0];
    if (!t) return null;
    t.enabled = !t.enabled;
    return t.enabled;
  }

  /* ---------------- 发起 / 接听 / 拒绝 / 挂断 ---------------- */

  async startCall(peerId) {
    if (this.isBusy()) {
      this.hooks.onToast?.('当前正在通话中');
      return;
    }
    if (!this.net.peers.has(peerId)) {
      this.hooks.onToast?.('设备已离线');
      return;
    }
    if (!this.net.mqtt?.online) {
      this.hooks.onToast?.('网络未连接，暂时无法发起通话');
      return;
    }
    this.callId = cid();
    this.peerId = peerId;
    this.peerName = this.net.labelOf(peerId) || '对方';
    this.isCaller = true;
    this.setState('outgoing');
    try {
      await this.ensureMedia();
    } catch (e) {
      this.hooks.onToast?.(e?.message || '无法开始通话');
      this.reset();
      return;
    }
    this.send({ t: 'call-invite' });
    clearTimeout(this.ringTimer);
    this.ringTimer = setTimeout(() => {
      if (this.state.kind === 'outgoing') {
        this.send({ t: 'call-cancel' });
        this.hooks.onToast?.('对方无应答');
        this.reset();
      }
    }, RING_TIMEOUT);
  }

  async accept() {
    const inc = this.incoming;
    if (!inc) return;
    clearTimeout(this.ringTimer);
    this.incoming = null;
    this.hooks.onIncomingClosed?.();
    this.callId = inc.callId;
    this.peerId = inc.peerId;
    this.peerName = inc.peerName;
    this.isCaller = false;
    this.setState('connecting');
    this.send({ t: 'call-accept' });
    try {
      await this.ensureMedia();
    } catch (e) {
      this.send({ t: 'call-end' });
      this.hooks.onToast?.(e?.message || '无法接听');
      this.reset();
      return;
    }
    this.ensurePc();
    if (this.pendingOffer) {
      const sdp = this.pendingOffer;
      this.pendingOffer = null;
      this.handleOffer(sdp);
    }
    this.flushPendingIce();
  }

  reject() {
    const inc = this.incoming;
    if (!inc) return;
    clearTimeout(this.ringTimer);
    this.incoming = null;
    this.peerId = inc.peerId;
    this.callId = inc.callId;
    this.send({ t: 'call-reject' });
    this.reset();
  }

  hangup() {
    if (this.incoming) {
      this.reject();
      return;
    }
    if (this.state.kind === 'idle') return;
    this.send({ t: this.state.kind === 'outgoing' ? 'call-cancel' : 'call-end' });
    this.reset();
  }

  reset() {
    clearTimeout(this.ringTimer);
    clearTimeout(this.discTimer);
    if (this.pc) {
      const pc = this.pc;
      this.pc = null;
      pc.ontrack = null;
      pc.onicecandidate = null;
      pc.onconnectionstatechange = null;
      try { pc.close(); } catch {}
    }
    if (this.localStream) {
      for (const t of this.localStream.getTracks()) {
        try { t.stop(); } catch {}
      }
      this.localStream = null;
    }
    this.remoteStream = null;
    this.incoming = null;
    this.pendingOffer = null;
    this.pendingIce = [];
    this.makingOffer = false;
    this.reconnectAttempts = 0;
    this.isCaller = false;
    this.callId = null;
    this.peerId = null;
    this.peerName = '';
    this.state = { kind: 'idle', peerId: null, peerName: '', callId: null, connectedAt: 0 };
    this.hooks.onIncomingClosed?.();
    this.hooks.onLocalStream?.(null);
    this.hooks.onRemoteStream?.(null);
    this.hooks.onState?.(this.state);
  }

  /* ---------------- PeerConnection ---------------- */

  ensurePc() {
    if (this.pc) return this.pc;
    const pc = new RTCPeerConnection({
      iceServers: ICE_SERVERS,
      bundlePolicy: 'max-bundle', // 只用一个传输通道，家庭 NAT 下更容易打通
      iceCandidatePoolSize: 2,
    });
    this.pc = pc;
    if (this.localStream) {
      // 音频、视频放到同一条流里一起发，保证音画同步
      for (const track of this.localStream.getTracks()) pc.addTrack(track, this.localStream);
    }
    pc.onicecandidate = (e) => {
      const c = e.candidate;
      if (!c || this.pc !== pc) return;
      this.send({
        t: 'call-ice',
        c: { candidate: c.candidate, sdpMid: c.sdpMid, sdpMLineIndex: c.sdpMLineIndex, usernameFragment: c.usernameFragment },
      });
    };
    pc.ontrack = (e) => {
      if (this.pc !== pc) return;
      if (e.streams && e.streams[0]) {
        this.remoteStream = e.streams[0];
      } else {
        if (!this.remoteStream) this.remoteStream = new MediaStream();
        this.remoteStream.addTrack(e.track);
      }
      this.hooks.onRemoteStream?.(this.remoteStream);
    };
    pc.onconnectionstatechange = () => {
      if (this.pc !== pc) return;
      this.onConnChange();
    };
    return pc;
  }

  onConnChange() {
    const pc = this.pc;
    if (!pc) return;
    const st = pc.connectionState;
    if (st === 'connected') {
      clearTimeout(this.discTimer);
      this.reconnectAttempts = 0;
      if (this.state.kind !== 'active') this.setState('active');
    } else if (st === 'disconnected') {
      // 给几秒自动恢复的机会，没恢复再重启 ICE
      clearTimeout(this.discTimer);
      this.discTimer = setTimeout(() => {
        if (this.pc && this.pc.connectionState === 'disconnected') this.restart();
      }, 2500);
    } else if (st === 'failed') {
      this.restart();
    }
  }

  // 断线重连：重启 ICE 并重新协商
  restart() {
    if (!this.pc || this.state.kind === 'idle') return;
    if (this.reconnectAttempts >= MAX_RESTARTS) {
      this.hooks.onToast?.('通话连接已断开');
      this.send({ t: 'call-end' });
      this.reset();
      return;
    }
    this.reconnectAttempts++;
    try { this.pc.restartIce?.(); } catch {}
    this.sendOffer(true).catch(() => {});
  }

  async sendOffer(iceRestart = false) {
    const pc = this.ensurePc();
    if (this.makingOffer) return;
    this.makingOffer = true;
    try {
      const offer = await pc.createOffer({ iceRestart });
      if (this.pc !== pc) return;
      if (pc.signalingState !== 'stable') {
        if (this.isCaller) return; // 发起方保持自己的 offer
        // 接听方让步：回滚自己的 offer，接受对方的
        try { await pc.setLocalDescription({ type: 'rollback' }); } catch {}
      }
      await pc.setLocalDescription(offer);
      if (this.pc !== pc) return;
      const d = pc.localDescription;
      this.send({ t: 'call-offer', sdp: { type: d.type, sdp: d.sdp } });
    } finally {
      this.makingOffer = false;
    }
  }

  async handleOffer(sdp) {
    const pc = this.ensurePc();
    try {
      if (this.makingOffer || pc.signalingState !== 'stable') {
        if (this.isCaller) return; // 发起方忽略冲突的 offer
        try { await pc.setLocalDescription({ type: 'rollback' }); } catch {}
      }
      await pc.setRemoteDescription(sdp);
      if (this.pc !== pc) return;
      this.flushPendingIce();
      const answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);
      if (this.pc !== pc) return;
      const d = pc.localDescription;
      this.send({ t: 'call-answer', sdp: { type: d.type, sdp: d.sdp } });
    } catch (e) {
      this.hooks.onToast?.('通话连接失败：' + (e?.message || '未知错误'));
      this.send({ t: 'call-end' });
      this.reset();
    }
  }

  async handleAnswer(sdp) {
    const pc = this.pc;
    if (!pc || pc.signalingState !== 'have-local-offer') return;
    try {
      await pc.setRemoteDescription(sdp);
      this.flushPendingIce();
    } catch {}
  }

  flushPendingIce() {
    if (!this.pc || !this.pc.remoteDescription) return;
    const list = this.pendingIce.splice(0);
    for (const c of list) this.pc.addIceCandidate(c).catch(() => {});
  }

  /* ---------------- 信令处理 ---------------- */

  onSignal(from, msg) {
    if (!msg || typeof msg.t !== 'string' || !msg.t.startsWith('call-')) return;
    try {
      switch (msg.t) {
        case 'call-invite': this.onInvite(from, msg); break;
        case 'call-accept': this.onAccept(from, msg); break;
        case 'call-reject':
          if (this.state.kind === 'outgoing' && msg.callId === this.callId) {
            this.hooks.onToast?.('对方拒绝了通话');
            this.reset();
          }
          break;
        case 'call-busy':
          if (this.state.kind === 'outgoing' && msg.callId === this.callId) {
            this.hooks.onToast?.('对方正在通话中');
            this.reset();
          }
          break;
        case 'call-cancel':
          if (this.incoming && msg.callId === this.incoming.callId) {
            clearTimeout(this.ringTimer);
            this.incoming = null;
            this.hooks.onIncomingClosed?.();
            this.hooks.onToast?.('对方已取消通话');
          }
          break;
        case 'call-end':
          if (this.incoming && msg.callId === this.incoming.callId) {
            clearTimeout(this.ringTimer);
            this.incoming = null;
            this.hooks.onIncomingClosed?.();
          } else if (msg.callId && msg.callId === this.callId) {
            this.hooks.onToast?.('通话已结束');
            this.reset();
          }
          break;
        case 'call-offer':
          if (msg.callId !== this.callId || !msg.sdp) return;
          if (!this.pc) {
            this.pendingOffer = msg.sdp;
            return;
          }
          this.handleOffer(msg.sdp);
          break;
        case 'call-answer':
          if (msg.callId !== this.callId || !msg.sdp) return;
          this.handleAnswer(msg.sdp);
          break;
        case 'call-ice':
          if (msg.callId !== this.callId || !msg.c) return;
          if (!this.pc || !this.pc.remoteDescription) {
            this.pendingIce.push(msg.c);
            return;
          }
          this.pc.addIceCandidate(msg.c).catch(() => {});
          break;
        default:
          break;
      }
    } catch {
      // 信令处理出错不影响页面其它功能
    }
  }

  onInvite(from, msg) {
    const id = msg.callId;
    if (!id) return;
    if (this.incoming && this.incoming.callId === id) return;
    if (this.isBusy() || this.incoming) {
      this.net.signal(from, { t: 'call-busy', callId: id });
      return;
    }
    this.incoming = { callId: id, peerId: from, peerName: this.net.labelOf(from) || '对方' };
    this.hooks.onIncoming?.({ ...this.incoming });
    clearTimeout(this.ringTimer);
    this.ringTimer = setTimeout(() => {
      if (this.incoming && this.incoming.callId === id) {
        this.net.signal(from, { t: 'call-reject', callId: id });
        this.incoming = null;
        this.hooks.onIncomingClosed?.();
        this.hooks.onToast?.('未接听，通话已取消');
      }
    }, RING_TIMEOUT);
  }

  async onAccept(from, msg) {
    if (this.state.kind !== 'outgoing' || msg.callId !== this.callId) return;
    clearTimeout(this.ringTimer);
    this.setState('connecting');
    this.ensurePc();
    await this.sendOffer(false);
    this.flushPendingIce();
  }
}
