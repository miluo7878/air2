// 界面层：设备列表 / 发送面板 / 接收确认 / 传输进度与结果

import { Net } from './net.js';
import { Call } from './call.js';

const $ = (s) => document.querySelector(s);

function h(tag, cls, text) {
  const el = document.createElement(tag);
  if (cls) el.className = cls;
  if (text != null) el.textContent = text;
  return el;
}

/* ---------------- 格式化 ---------------- */

function fmtBytes(n) {
  if (!Number.isFinite(n) || n <= 0) return '0 B';
  if (n < 1024) return Math.round(n) + ' B';
  const units = ['KB', 'MB', 'GB', 'TB'];
  let i = -1;
  do { n /= 1024; i++; } while (n >= 1024 && i < units.length - 1);
  return n.toFixed(n < 10 ? 2 : 1) + ' ' + units[i];
}
const fmtSpeed = (n) => fmtBytes(n) + '/s';

function kindOf(file) {
  if (file.type.startsWith('image/')) return 'image';
  if (file.type.startsWith('video/')) return 'video';
  return 'file';
}
const iconFor = (kind) => (kind === 'image' ? '🖼' : kind === 'video' ? '🎬' : '📄');
const isPhoneName = (name) => /iPhone|iPad|Android|手机/i.test(name);

function defaultName() {
  const ua = navigator.userAgent;
  const os = /iPhone/.test(ua) ? 'iPhone'
    : /iPad/.test(ua) ? 'iPad'
    : /Android/.test(ua) ? 'Android'
    : /Mac OS X/.test(ua) ? 'Mac'
    : /Windows/.test(ua) ? 'Windows'
    : /Linux/.test(ua) ? 'Linux' : '设备';
  const br = /Edg\//.test(ua) ? 'Edge'
    : /OPR\//.test(ua) ? 'Opera'
    : /Chrome\//.test(ua) ? 'Chrome'
    : /Firefox\//.test(ua) ? 'Firefox'
    : /Safari\//.test(ua) ? 'Safari' : '浏览器';
  return `${os}·${br}`;
}

// 同一网址即同一个房间，打开就能互相发现，无需任何配置
const getSecret = () => 'site::' + location.origin + location.pathname;

/* ---------------- 本机存储（设备标识 / 自己的备注 / 给别人的备注） ---------------- */

const LS_ID = 'adw.id';
const LS_NOTE = 'adw.note';
const LS_REMARKS = 'adw.remarks';

function newId() {
  if (crypto.randomUUID) return crypto.randomUUID().replace(/-/g, '').slice(0, 16);
  return (Math.random().toString(36).slice(2, 10) + Date.now().toString(36)).slice(0, 16);
}

function getDeviceId() {
  const forced = new URLSearchParams(location.search).get('dev'); // 便于调试时指定
  if (forced) return forced.slice(0, 16);
  let id = localStorage.getItem(LS_ID);
  if (!id) {
    id = newId();
    localStorage.setItem(LS_ID, id);
  }
  return id;
}

function loadRemarks() {
  try {
    return new Map(Object.entries(JSON.parse(localStorage.getItem(LS_REMARKS) || '{}')));
  } catch {
    return new Map();
  }
}

function saveRemarks(map) {
  localStorage.setItem(LS_REMARKS, JSON.stringify(Object.fromEntries(map)));
}

const getSelfNote = () => localStorage.getItem(LS_NOTE) || '';

/* ---------------- 状态 & 网络 ---------------- */

const state = {
  selectedPeerId: null,
  queue: [],          // { key, file, kind }
  sending: false,
  sendingLabel: '发送中…',
  selfNote: getSelfNote(),   // 自己给自己的备注（别人可见）
  remarks: loadRemarks(),    // 我给其他设备起的备注（仅本机可见）
};

const cards = new Map();   // transferId -> card
const pendingReqs = [];    // 待确认的接收请求
let modalTr = null;

const net = new Net({
  id: getDeviceId(),
  name: defaultName(),
  note: state.selfNote,
  remarks: state.remarks,
  secret: getSecret(),
  relayOnly: new URLSearchParams(location.search).has('relay'), // 调试用：?relay=1 强制走中继
  hooks: {
    onStatus: renderStatus,
    onPeers: renderPeers,
    onRequest: onIncomingRequest,
    onTransfer: onTransferUpdate,
    onCallSignal: (from, msg) => call.onSignal(from, msg),
    onError: (e) => console.warn('[adw]', e),
  },
});

/* ---------------- 视频通话 ---------------- */

let callTimer = 0;

const call = new Call(net, {
  onState: renderCallState,
  onIncoming: onCallIncoming,
  onIncomingClosed: closeCallIncoming,
  onLocalStream: (stream) => {
    const lv = $('#localVideo');
    lv.srcObject = stream;
    if (stream) {
      const p = lv.play?.();
      if (p?.catch) p.catch(() => {});
    }
    updateCallControlButtons();
    updateCallPlaceholder();
  },
  onRemoteStream: (stream) => {
    const rv = $('#remoteVideo');
    rv.srcObject = stream;
    if (stream) {
      const p = rv.play?.();
      if (p?.catch) p.catch(() => {});
    }
    updateCallPlaceholder();
  },
  onToast: (msg) => toast(msg),
});

function onCallIncoming(inc) {
  $('#callFrom').textContent = inc.peerName;
  $('#callModal').classList.remove('hidden');
  // 在别的网页/软件时也弹系统通知
  if ('Notification' in window && Notification.permission === 'granted' && (document.hidden || !document.hasFocus())) {
    try {
      const n = new Notification('视频通话邀请', {
        body: `${inc.peerName} 邀请你视频通话`,
        icon: FAVICON_DEFAULT,
        tag: 'adw-call-' + inc.callId,
      });
      n.onclick = () => {
        try { window.focus(); } catch {}
        n.close();
      };
    } catch {}
  }
}

function closeCallIncoming() {
  $('#callModal').classList.add('hidden');
}

function renderCallState(st) {
  const overlay = $('#callOverlay');
  clearInterval(callTimer);
  callTimer = 0;
  if (st.kind === 'idle') {
    overlay.classList.add('hidden');
    closeCallIncoming();
    updateSendUI();
    return;
  }
  overlay.classList.remove('hidden');
  const status = $('#callStatus');
  if (st.kind === 'outgoing') {
    status.textContent = `正在呼叫 ${st.peerName}…`;
  } else if (st.kind === 'connecting') {
    status.textContent = '正在连接…';
  } else if (st.kind === 'active') {
    const tick = () => {
      const sec = Math.max(0, Math.floor((Date.now() - st.connectedAt) / 1000));
      const mm = String(Math.floor(sec / 60)).padStart(2, '0');
      const ss = String(sec % 60).padStart(2, '0');
      status.textContent = `通话中 ${mm}:${ss}`;
    };
    tick();
    callTimer = setInterval(tick, 500);
    const rv = $('#remoteVideo');
    if (rv.srcObject) {
      const p = rv.play?.();
      if (p?.catch) p.catch(() => {});
    }
  }
  const lv = $('#localVideo');
  lv.style.display = call.localStream ? '' : 'none';
  updateCallControlButtons();
  updateCallPlaceholder();
  updateSendUI();
}

function updateCallPlaceholder() {
  const ph = $('#callPlaceholder');
  const st = call.state;
  if (st.kind === 'idle') {
    ph.classList.add('hidden');
    return;
  }
  const hasVideo = !!call.remoteStream && call.remoteStream.getVideoTracks().length > 0;
  if (st.kind === 'active' && hasVideo) {
    ph.classList.add('hidden');
    return;
  }
  ph.classList.remove('hidden');
  const icon = ph.querySelector('span');
  if (st.kind === 'outgoing') {
    icon.textContent = '📹';
    $('#callPlaceholderText').textContent = `等待 ${st.peerName} 接听…`;
  } else if (st.kind === 'connecting') {
    icon.textContent = '📞';
    $('#callPlaceholderText').textContent = '正在建立画面连接…';
  } else {
    icon.textContent = '📞';
    $('#callPlaceholderText').textContent = '对方未开启摄像头';
  }
}

function updateCallControlButtons() {
  const micTrack = call.localStream?.getAudioTracks()[0];
  const camTrack = call.localStream?.getVideoTracks()[0];
  const micOn = !micTrack || micTrack.enabled;
  const camOn = !camTrack || camTrack.enabled;
  const micBtn = $('#micBtn');
  const camBtn = $('#camBtn');
  micBtn.dataset.off = micOn ? 'false' : 'true';
  camBtn.dataset.off = camOn ? 'false' : 'true';
  micBtn.title = micOn ? '关闭麦克风' : '打开麦克风';
  camBtn.title = camOn ? '关闭摄像头' : '打开摄像头';
  camBtn.style.display = call.localStream && !camTrack ? 'none' : '';
}

/* ---------------- 状态栏 ---------------- */

function renderStatus(s) {
  const pill = $('#netStatus');
  const text = $('#netStatusText');
  if (s === 'online') {
    pill.dataset.tone = 'ok';
    text.textContent = '在线 · 可被发现';
  } else if (s === 'connecting') {
    pill.dataset.tone = 'wait';
    text.textContent = '连接中…';
  } else {
    pill.dataset.tone = 'bad';
    text.textContent = '离线，重连中…';
  }
}

/* ---------------- 附近设备 ---------------- */

function renderPeers() {
  const list = [...net.peers.values()].sort((a, b) => net.labelOf(a.id).localeCompare(net.labelOf(b.id), 'zh'));
  const nameCount = {};
  for (const p of list) {
    const label = net.labelOf(p.id);
    nameCount[label] = (nameCount[label] || 0) + 1;
  }

  // 附近只有一台设备时自动选中，少点一步
  if (state.selectedPeerId && !net.peers.has(state.selectedPeerId)) {
    state.selectedPeerId = null;
  }
  if (!state.selectedPeerId && list.length === 1) {
    state.selectedPeerId = list[0].id;
  }

  const box = $('#peersList');
  box.innerHTML = '';
  for (const p of list) {
    const conn = net.conns.get(p.id);
    const open = !!conn?.isOpen();
    const connecting = !!conn?.pc && !open;
    const label = net.labelOf(p.id) || p.name;

    const card = h('div', 'peer');
    card.dataset.id = p.id;
    if (state.selectedPeerId === p.id) card.classList.add('selected');
    card.title = `默认名称：${p.name}` + (state.remarks.get(p.id) ? `\n对方自己的备注：${p.note || '（无）'}` : '');
    card.append(h('span', 'peer-avatar', isPhoneName(p.name) ? '📱' : '💻'));

    const info = h('div', 'peer-info');
    info.append(h('div', 'peer-name', label + (nameCount[label] > 1 ? ` (${p.id.slice(0, 4)})` : '')));
    const st = h('span', 'peer-state');
    st.dataset.tone = open ? 'ok' : 'wait';
    const pcState = conn?.pc?.connectionState;
    const p2pBad = !!conn?.pc && !open && (pcState === 'failed' || pcState === 'disconnected' || pcState === 'closed');
    const stateText = open ? '已就绪 · 可即时传输'
      : connecting ? (p2pBad ? '直连不通 · 将自动走中继' : '连接中…')
      : '在线';
    st.append(h('i'), h('span', null, stateText));
    info.append(st);

    const edit = h('button', 'peer-edit', '✎');
    edit.title = '给 TA 加个备注（只有自己能看到）';
    edit.onclick = (e) => {
      e.stopPropagation();
      editRemark(p);
    };

    card.append(info, edit, h('span', 'peer-check', '✓'));
    card.onclick = () => selectPeer(p.id);
    box.append(card);
  }

  $('#peersCount').textContent = String(list.length);
  $('#peersEmpty').classList.toggle('hidden', list.length > 0);
  refreshTarget();
}

function selectPeer(id) {
  state.selectedPeerId = state.selectedPeerId === id ? null : id;
  renderPeers();
}

function editRemark(p) {
  const cur = state.remarks.get(p.id) || '';
  const v = prompt(`给「${net.labelOf(p.id) || p.name}」加个备注（只有你自己能看到）\n留空可清除备注`, cur);
  if (v == null) return;
  const remark = v.trim().slice(0, 24);
  if (remark) state.remarks.set(p.id, remark);
  else state.remarks.delete(p.id);
  saveRemarks(state.remarks);
  net.setRemark(p.id, remark);
}

function refreshTarget() {
  const p = state.selectedPeerId ? net.peers.get(state.selectedPeerId) : null;
  $('#targetName').textContent = p ? (net.labelOf(p.id) || p.name) : '未选择设备';
  updateSendUI();
}

/* ---------------- 发送面板 ---------------- */

function updateSendUI() {
  const hasContent = !!$('#textInput').value.trim() || state.queue.length > 0;
  const btn = $('#sendBtn');
  btn.disabled = !state.selectedPeerId || !hasContent || state.sending;
  btn.textContent = state.sending ? state.sendingLabel : '发送';

  const callBtn = $('#callBtn');
  if (callBtn) {
    const busy = call.isBusy();
    callBtn.disabled = !state.selectedPeerId || busy;
    callBtn.querySelector('span').textContent = busy ? '通话中' : '视频通话';
  }
}

function renderQueue() {
  const box = $('#queue');
  box.innerHTML = '';
  for (const q of state.queue) {
    const row = h('div', 'q-item');
    row.append(h('span', 'q-ico', iconFor(q.kind)));
    row.append(h('span', 'q-name', q.file.name || '未命名文件'));
    row.append(h('span', 'q-size', fmtBytes(q.file.size)));
    const rm = h('button', 'q-remove', '×');
    rm.title = '移除';
    rm.onclick = () => {
      state.queue = state.queue.filter((x) => x !== q);
      renderQueue();
    };
    row.append(rm);
    box.append(row);
  }
  updateSendUI();
}

function addFiles(files) {
  let added = 0;
  for (const f of files) {
    state.queue.push({ key: Math.random().toString(36).slice(2, 9), file: f, kind: kindOf(f) });
    added++;
  }
  if (added) renderQueue();
}

async function doSend() {
  if (!state.selectedPeerId || state.sending) return;
  const peerId = state.selectedPeerId;
  const peerName = net.labelOf(peerId) || '对方';
  const text = $('#textInput').value.trim();
  const files = state.queue.map((q) => q.file);
  if (!text && !files.length) return;

  state.sending = true;
  state.sendingLabel = net.conns.get(peerId)?.isOpen() ? '发送中…' : '正在连接…';
  updateSendUI();
  const labelTimer = setTimeout(() => {
    if (state.sending && state.sendingLabel === '正在连接…') {
      state.sendingLabel = '发送中…';
      updateSendUI();
    }
  }, 500);

  try {
    await net.send(peerId, { text, files });
    state.queue = [];
    $('#textInput').value = '';
    renderQueue();
    toast(`已向 ${peerName} 发起传输，等待对方接收`);
  } catch (e) {
    toast(e?.message || '发送失败');
  } finally {
    clearTimeout(labelTimer);
    state.sending = false;
    updateSendUI();
  }
}

/* ---------------- 接收确认 ---------------- */

function onIncomingRequest(tr) {
  pendingReqs.push(tr);
  if (!modalTr) showNextRequest();
  updateBadge();
  notifyIncoming(tr);
}

function showNextRequest() {
  const tr = pendingReqs.shift();
  if (!tr || tr.status !== 'pending') {
    if (tr) return showNextRequest();
    modalTr = null;
    $('#requestModal').classList.add('hidden');
    updateBadge();
    return;
  }
  modalTr = tr;
  $('#reqFrom').textContent = tr.peerName;
  const ul = $('#reqItems');
  ul.innerHTML = '';
  if (tr.hasText) ul.append(reqRow('💬', '文字消息', '接收后可查看'));
  for (const it of tr.items) ul.append(reqRow(iconFor(it.kind), it.name, fmtBytes(it.size)));
  $('#requestModal').classList.remove('hidden');
  updateBadge();
}

function reqRow(icon, name, sub) {
  const li = h('li');
  li.append(h('span', 'ri', icon), h('b', null, name), h('small', null, sub));
  return li;
}

function answerRequest(ok) {
  const tr = modalTr;
  if (!tr) return;
  net.respond(tr, ok);
  showNextRequest();
  updateBadge();
}

/* ---------------- 传输卡片 ---------------- */

function summaryOf(tr) {
  const n = { text: 0, image: 0, video: 0, file: 0 };
  if (tr.text || tr.hasText) n.text = 1;
  for (const it of tr.items) n[it.kind] = (n[it.kind] || 0) + 1;
  const parts = [];
  if (n.text) parts.push('文字');
  if (n.image) parts.push(n.image + ' 张照片');
  if (n.video) parts.push(n.video + ' 个视频');
  if (n.file) parts.push(n.file + ' 个文件');
  return parts.join(' · ') || '内容';
}

function createCard(tr) {
  const el = h('div', 'card transfer');
  el.dataset.dir = tr.dir;
  el.innerHTML = `
    <div class="t-head">
      <div class="t-ico ${tr.dir}">${tr.dir === 'out' ? '↑' : '↓'}</div>
      <div class="t-titles">
        <div class="t-title"></div>
        <div class="t-sub"></div>
      </div>
      <div class="t-status"></div>
    </div>
    <div class="t-bar"><i></i></div>
    <div class="t-meta"></div>
    <div class="t-items"></div>`;
  return {
    el,
    title: el.querySelector('.t-title'),
    sub: el.querySelector('.t-sub'),
    status: el.querySelector('.t-status'),
    barWrap: el.querySelector('.t-bar'),
    bar: el.querySelector('.t-bar i'),
    meta: el.querySelector('.t-meta'),
    items: el.querySelector('.t-items'),
    renderedItems: false,
    sample: null,
    speed: 0,
  };
}

function onTransferUpdate(tr) {
  if (tr.dir === 'in' && tr.status === 'pending') return; // 还没确认的请求由弹窗处理
  let card = cards.get(tr.id);
  if (!card) {
    card = createCard(tr);
    cards.set(tr.id, card);
    $('#transfers').prepend(card.el);
    $('#transfersEmpty').classList.add('hidden');
  }
  updateCard(card, tr);
}

function updateCard(card, tr) {
  const active = tr.status === 'sending' || tr.status === 'receiving';
  let pct = 0;
  if (tr.total > 0) pct = Math.max(0, Math.min(100, (tr.bytes / tr.total) * 100));
  else pct = tr.status === 'done' ? 100 : active ? 35 : 0;

  let statusText = '';
  let tone = 'go';
  switch (tr.status) {
    case 'waiting': statusText = '等待接收…'; tone = 'wait'; break;
    case 'sending': statusText = `传输中 ${Math.floor(pct)}%`; tone = 'go'; break;
    case 'receiving': statusText = `接收中 ${Math.floor(pct)}%`; tone = 'go'; break;
    case 'done': statusText = tr.dir === 'in' ? '已接收' : '已送达'; tone = 'ok'; break;
    case 'rejected': statusText = tr.dir === 'in' ? '已拒绝' : '对方已拒绝'; tone = 'bad'; break;
    default: statusText = '失败'; tone = 'bad';
  }

  card.title.textContent = (tr.dir === 'out' ? '发送给 ' : '来自 ') + tr.peerName;
  card.sub.textContent = summaryOf(tr) + (tr.via === 'relay' ? ' · 中继' : '');
  card.status.textContent = statusText;
  card.status.dataset.tone = tone;
  card.bar.style.width = pct.toFixed(1) + '%';
  card.barWrap.dataset.tone = tone;

  // 速度采样（平滑一下，避免数字乱跳）
  const now = performance.now();
  if (active) {
    if (!card.sample) card.sample = { t: now, bytes: tr.bytes };
    const dt = (now - card.sample.t) / 1000;
    if (dt >= 0.35) {
      const inst = Math.max(0, (tr.bytes - card.sample.bytes) / dt);
      card.speed = card.speed ? card.speed * 0.55 + inst * 0.45 : inst;
      card.sample = { t: now, bytes: tr.bytes };
    }
  }

  let meta = '';
  if (tr.status === 'done') {
    const dur = ((tr.finishedAt || Date.now()) - (tr.startedAt || tr.createdAt)) / 1000;
    if (tr.total > 0) {
      const avg = dur > 0.05 ? tr.total / dur : 0;
      meta = `${fmtBytes(tr.total)} · 用时 ${dur.toFixed(1)}s` + (avg ? ` · 平均 ${fmtSpeed(avg)}` : '');
    } else {
      meta = `用时 ${dur.toFixed(2)}s`;
    }
  } else if (active && tr.total > 0) {
    const eta = card.speed > 0 ? (tr.total - tr.bytes) / card.speed : 0;
    meta = `${fmtBytes(tr.bytes)} / ${fmtBytes(tr.total)}`;
    if (card.speed > 0) meta += ` · ${fmtSpeed(card.speed)}`;
    if (eta > 0.05) meta += ` · 剩余 ${eta < 10 ? eta.toFixed(1) : Math.round(eta)}s`;
  } else if (active) {
    meta = '正在发送…';
  } else if (tr.status === 'waiting') {
    meta = (tr.total > 0 ? fmtBytes(tr.total) + ' · ' : '') + '等待对方点击“接收”';
  } else if (tr.status === 'failed') {
    meta = tr.error || '连接中断或对方已离线';
  } else if (tr.status === 'rejected') {
    meta = tr.dir === 'out' ? '对方拒绝了本次传输' : '已拒绝';
  }
  card.meta.textContent = meta;

  if (tr.status === 'done' && !card.renderedItems) {
    card.renderedItems = true;
    renderItems(card.items, tr);
  }
}

function renderItems(container, tr) {
  container.innerHTML = '';

  if (tr.text) {
    const bubble = h('div', 'bubble');
    bubble.append(h('div', 'bubble-text', tr.text));
    const copy = h('button', 'mini', '复制');
    copy.onclick = () => {
      const p = navigator.clipboard?.writeText(tr.text);
      if (p) p.then(() => toast('已复制文字'), () => toast('复制失败'));
    };
    bubble.append(copy);
    container.append(bubble);
  }

  const thumbs = [];
  for (const it of tr.items) {
    const url = it.url || (it.file ? (it.url = URL.createObjectURL(it.file)) : '');
    if (it.kind === 'image' && url) {
      const wrap = h('div', 'thumb-wrap');
      const a = h('a', 'thumb');
      a.href = url;
      a.target = '_blank';
      a.rel = 'noopener';
      a.title = it.name;
      const img = h('img');
      img.src = url;
      img.alt = it.name;
      a.append(img);
      const dl = h('a', 'thumb-dl', '下载');
      dl.href = url;
      dl.download = it.name;
      wrap.append(a, dl);
      thumbs.push(wrap);
      continue;
    }

    if (it.kind === 'video' && url) {
      const v = h('video', 'vid');
      v.src = url;
      v.controls = true;
      v.preload = 'metadata';
      v.playsInline = true;
      container.append(v);
    }

    const row = h('div', 'filerow');
    row.append(h('span', 'fi', iconFor(it.kind)));
    const info = h('div', 'finfo');
    info.append(h('b', null, it.name), h('small', null, fmtBytes(it.size)));
    const dl = h('a', 'dl', url ? '下载' : '不可用');
    if (url) {
      dl.href = url;
      dl.download = it.name;
    }
    row.append(info, dl);
    container.append(row);
  }

  if (thumbs.length) {
    const grid = h('div', 'thumbs');
    grid.append(...thumbs);
    container.prepend(grid);
  }
}

/* ---------------- 新消息提醒（系统通知 + 标签页红点） ---------------- */

const FAVICON_LINK = document.querySelector('link[rel="icon"]');
const FAVICON_DEFAULT = FAVICON_LINK.href;
const faviconCache = new Map();

// 画一个带红色数字角标的图标：黑白 Logo + 未接收数量
function makeBadgeFavicon(count) {
  const c = document.createElement('canvas');
  c.width = 64;
  c.height = 64;
  const g = c.getContext('2d');
  const r = 16;
  g.fillStyle = '#111';
  g.beginPath();
  g.moveTo(r, 0);
  g.arcTo(64, 0, 64, 64, r);
  g.arcTo(64, 64, 0, 64, r);
  g.arcTo(0, 64, 0, 0, r);
  g.arcTo(0, 0, 64, 0, r);
  g.closePath();
  g.fill();

  g.strokeStyle = '#fff';
  g.lineCap = 'round';
  g.lineWidth = 4.5;
  g.beginPath(); g.arc(32, 32, 12, Math.PI * 0.72, Math.PI * 1.28); g.stroke();
  g.beginPath(); g.arc(32, 32, 12, -Math.PI * 0.28, Math.PI * 0.28); g.stroke();
  g.globalAlpha = 0.5;
  g.beginPath(); g.arc(32, 32, 21, Math.PI * 0.72, Math.PI * 1.28); g.stroke();
  g.beginPath(); g.arc(32, 32, 21, -Math.PI * 0.28, Math.PI * 0.28); g.stroke();
  g.globalAlpha = 1;
  g.fillStyle = '#fff';
  g.beginPath(); g.arc(32, 32, 5, 0, Math.PI * 2); g.fill();

  // 右上角红色角标 + 数字
  g.fillStyle = '#ff3b30';
  g.beginPath(); g.arc(47, 17, 15, 0, Math.PI * 2); g.fill();
  g.strokeStyle = '#fff';
  g.lineWidth = 3;
  g.beginPath(); g.arc(47, 17, 14, 0, Math.PI * 2); g.stroke();
  g.fillStyle = '#fff';
  g.textAlign = 'center';
  g.textBaseline = 'middle';
  const label = count > 99 ? '99+' : String(count);
  g.font = `700 ${label.length > 2 ? 14 : 21}px -apple-system, Arial, sans-serif`;
  g.fillText(label, 47, 17.5);
  return c.toDataURL('image/png');
}

function pendingCount() {
  let n = 0;
  if (modalTr && modalTr.status === 'pending') n++;
  for (const t of pendingReqs) if (t.status === 'pending') n++;
  return n;
}

// 更新标签页标题与图标上的未接收数量（红点）
function updateBadge() {
  const n = pendingCount();
  document.title = n > 0 ? `(${n}) 隔空投送` : '隔空投送 · AirDrop Web';
  if (n <= 0) {
    if (FAVICON_LINK.href !== FAVICON_DEFAULT) FAVICON_LINK.href = FAVICON_DEFAULT;
    return;
  }
  if (!faviconCache.has(n)) faviconCache.set(n, makeBadgeFavicon(n));
  FAVICON_LINK.href = faviconCache.get(n);
}

// 不在当前页面（别的标签页 / 软件）时弹系统通知
function notifyIncoming(tr) {
  if (!('Notification' in window) || Notification.permission !== 'granted') return;
  if (!document.hidden && document.hasFocus()) return;
  try {
    const n = new Notification('新的隔空投送', {
      body: `${tr.peerName} 发来${summaryOf(tr)}`,
      icon: FAVICON_DEFAULT,
      tag: 'adw-req-' + tr.id,
    });
    n.onclick = () => {
      try { window.focus(); } catch {}
      n.close();
    };
  } catch {}
}

function updateNotifyUI() {
  const state = $('#notifyState');
  const sw = $('#notifySwitch');
  if (!('Notification' in window)) {
    state.textContent = '当前浏览器不支持系统通知，将只在标签页图标显示红点数量';
    sw.dataset.on = 'denied';
    return;
  }
  const p = Notification.permission;
  if (p === 'granted') {
    sw.dataset.on = 'true';
    state.textContent = '已开启：切到别的网页或软件时会弹出提醒';
  } else if (p === 'denied') {
    sw.dataset.on = 'denied';
    state.textContent = '已被浏览器禁止，请在地址栏的站点设置里允许通知';
  } else {
    sw.dataset.on = 'false';
    state.textContent = '点击开启，切到别的网页或软件时会弹出提醒';
  }
}

function setupNotify() {
  $('#notifyBtn').addEventListener('click', () => {
    if (!('Notification' in window)) {
      toast('当前浏览器不支持系统通知，将使用标签页红点提醒');
      return;
    }
    if (Notification.permission === 'granted') {
      toast('系统通知已开启');
      updateNotifyUI();
      return;
    }
    if (Notification.permission === 'denied') {
      toast('已被浏览器禁止，请在站点设置里允许通知');
      updateNotifyUI();
      return;
    }
    Notification.requestPermission().then((p) => {
      updateNotifyUI();
      toast(p === 'granted' ? '系统通知已开启' : '未开启系统通知，标签页仍会显示红点数量');
    }).catch(() => {});
  });
}

/* ---------------- 设置（界面风格） ---------------- */

const LS_THEME = 'adw.theme';
const getTheme = () => (localStorage.getItem(LS_THEME) === 'min' ? 'min' : 'normal');

function markThemeOptions(theme) {
  for (const btn of document.querySelectorAll('.theme-option')) {
    const on = btn.dataset.themeOpt === theme;
    btn.classList.toggle('selected', on);
    btn.setAttribute('aria-pressed', on ? 'true' : 'false');
  }
}

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  localStorage.setItem(LS_THEME, theme);
  markThemeOptions(theme);
}

function openSettings() {
  markThemeOptions(getTheme());
  updateNotifyUI();
  $('#settingsModal').classList.remove('hidden');
}

function closeSettings() {
  $('#settingsModal').classList.add('hidden');
}

/* ---------------- 提示 ---------------- */

function toast(msg, ms = 2600) {
  const el = h('div', 'toast', msg);
  $('#toasts').append(el);
  setTimeout(() => {
    el.classList.add('out');
    setTimeout(() => el.remove(), 320);
  }, ms);
}

/* ---------------- 事件绑定 ---------------- */

function bindEvents() {
  $('#textInput').addEventListener('input', updateSendUI);
  $('#sendBtn').addEventListener('click', doSend);
  $('#acceptBtn').addEventListener('click', () => answerRequest(true));
  $('#rejectBtn').addEventListener('click', () => answerRequest(false));
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (!$('#settingsModal').classList.contains('hidden')) {
      closeSettings();
      return;
    }
    if (!$('#callModal').classList.contains('hidden')) {
      call.reject();
      return;
    }
    if (modalTr) answerRequest(false);
  });

  // 视频通话
  $('#callBtn').addEventListener('click', () => {
    if (!state.selectedPeerId) return;
    call.startCall(state.selectedPeerId);
  });
  $('#callAcceptBtn').addEventListener('click', () => {
    closeCallIncoming();
    call.accept();
  });
  $('#callRejectBtn').addEventListener('click', () => call.reject());
  $('#hangupBtn').addEventListener('click', () => call.hangup());
  $('#micBtn').addEventListener('click', () => {
    const on = call.toggleMic();
    if (on === null) toast('没有可用的麦克风');
    updateCallControlButtons();
  });
  $('#camBtn').addEventListener('click', () => {
    const on = call.toggleCam();
    if (on === null) toast('没有可用的摄像头');
    updateCallControlButtons();
  });
  window.addEventListener('pagehide', () => call.hangup());

  // 设置
  $('#settingsBtn').addEventListener('click', openSettings);
  $('#settingsClose').addEventListener('click', closeSettings);
  $('#settingsModal').addEventListener('click', (e) => {
    if (e.target === $('#settingsModal')) closeSettings();
  });
  for (const btn of document.querySelectorAll('.theme-option')) {
    btn.addEventListener('click', () => applyTheme(btn.dataset.themeOpt === 'min' ? 'min' : 'normal'));
  }

  // 选择文件
  const filePick = $('#filePick');
  const accepts = { image: 'image/*', video: 'video/*', file: '' };
  for (const btn of document.querySelectorAll('.pick')) {
    btn.addEventListener('click', () => {
      filePick.accept = accepts[btn.dataset.kind] ?? '';
      filePick.value = '';
      filePick.click();
    });
  }
  filePick.addEventListener('change', () => {
    if (filePick.files?.length) addFiles(filePick.files);
    filePick.value = '';
  });

  // 拖拽添加
  const overlay = $('#dropOverlay');
  let dragDepth = 0;
  const hasFiles = (e) => !!e.dataTransfer && Array.from(e.dataTransfer.types || []).includes('Files');
  window.addEventListener('dragenter', (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    dragDepth++;
    overlay.classList.remove('hidden');
  });
  window.addEventListener('dragover', (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
  });
  window.addEventListener('dragleave', (e) => {
    if (!hasFiles(e)) return;
    dragDepth = Math.max(0, dragDepth - 1);
    if (!dragDepth) overlay.classList.add('hidden');
  });
  window.addEventListener('drop', (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    dragDepth = 0;
    overlay.classList.add('hidden');
    if (e.dataTransfer.files?.length) addFiles(e.dataTransfer.files);
  });

  // 粘贴图片/文件
  window.addEventListener('paste', (e) => {
    const files = e.clipboardData?.files;
    if (files?.length) {
      e.preventDefault();
      addFiles(files);
      toast('已添加粘贴的文件');
    }
  });

  // 给自己的设备加备注（其他人打开页面时会看到这个名字）
  $('#meBtn').addEventListener('click', () => {
    const v = prompt('给自己的设备加个备注（其他设备上会显示这个名字）\n留空则使用默认名称', state.selfNote);
    if (v == null) return;
    const note = v.trim().slice(0, 24);
    state.selfNote = note;
    if (note) localStorage.setItem(LS_NOTE, note);
    else localStorage.removeItem(LS_NOTE);
    net.setSelfNote(note);
    updateMeLabel();
  });
}

function updateMeLabel() {
  $('#meName').textContent = net.me.note || net.me.name;
  $('#meAvatar').textContent = isPhoneName(net.me.name) ? '📱' : '💻';
}

/* ---------------- 启动 ---------------- */

function boot() {
  markThemeOptions(getTheme());
  updateMeLabel();
  renderStatus('connecting');
  renderQueue();
  renderPeers();
  bindEvents();
  setupNotify();
  updateNotifyUI();
  updateBadge();
  // 用户可能在浏览器地址栏里改了通知权限，回到页面时同步一下状态
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) updateNotifyUI();
  });

  net.start().then(() => {
    if (!net.mqtt?.online) renderStatus('connecting');
  }).catch((e) => {
    $('#netStatus').dataset.tone = 'bad';
    $('#netStatusText').textContent = '无法启动';
    toast(e?.message || '初始化失败，请通过 HTTPS 或 localhost 打开', 5000);
  });
}

boot();
