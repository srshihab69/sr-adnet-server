'use strict';
try { require('dotenv').config(); } catch (_) {}

const express = require('express');
const admin = require('firebase-admin');

const DAY_MS = 86400000;
const CFG = {
  PORT: Number(process.env.PORT) || 3000,
  TG_DELAY_MS: Math.min(500, Math.max(300, Number(process.env.TG_DELAY_MS) || 400)),
  TRACK_INTERVAL_MS: 90 * 1000,
  CHANNEL_CHECK_INTERVAL_MS: 120 * 1000,
  ONLINE_WINDOW_MS: 3 * 60 * 1000,
  TZ: 'Asia/Dhaka',
  DEFAULT_RATE_PER_1K: 20,
  LOG_CHAT_ID: (process.env.LOG_CHAT_ID || '').trim(),
  INCLUDE_TITLE: String(process.env.POST_INCLUDE_TITLE || 'true').toLowerCase() !== 'false',
  DAYS_ONLY_MIN_PER_DAY: Number(process.env.DAYS_ONLY_MIN_REWARD_PER_DAY_BDT) || 0,
  UA: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
};

const state = {
  botToken: '',
  botId: null,
  botUsername: '',
  rate: CFG.DEFAULT_RATE_PER_1K,
  mtActive: false,
  mtConfigured: false,
  mtError: null,
  activeBroadcasts: 0,
  lastSyncAt: 0,
  lastRunAt: 0,
  lastDurationMs: 0,
  lastError: null,
  lastCycleStats: {
    checked: 0,
    updated: 0,
    completed: 0,
    failed: 0,
    botLostDetected: 0,
    reposted: 0,
    errors: 0,
  },
  onlinePublishers: 0,
  chanLastRunAt: 0,
  chanLastSyncAt: 0,
  chanLastDurationMs: 0,
  chanLastError: null,
  chanLastCycleStats: {
    onlineUsers: 0,
    freeChecked: 0,
    botLostDetected: 0,
    restored: 0,
    membersUpdated: 0,
    errors: 0,
  },
};

const mt = { client: null, lib: null };
const W = {
  tracker: { isRunning: false, timer: null },
  chanCheck: { isRunning: false, timer: null },
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const r2 = (n) => Math.round((Number(n) || 0) * 100) / 100;
const esc = (s) => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const stripHtml = (s) => String(s || '')
  .replace(/<[^>]*>/g, '')
  .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&');

function scrub(msg) {
  let m = String((msg && msg.message) || msg || '');
  if (state.botToken) m = m.split(state.botToken).join('<token>');
  return m;
}
function log(level, msg, extra) {
  const line = `[${new Date().toISOString()}] [${level}] ${msg}${extra ? ' ' + scrub(extra) : ''}`;
  (level === 'ERROR' ? console.error : console.log)(line);
}
const dateStr = (ts) => new Intl.DateTimeFormat('en-CA', { timeZone: CFG.TZ }).format(new Date(ts || Date.now()));
const dhakaTimeStr = (ts) => new Intl.DateTimeFormat('en-GB', {
  timeZone: CFG.TZ,
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
}).format(new Date(ts || Date.now()));

function initFirebase() {
  if (!process.env.FIREBASE_SERVICE_ACCOUNT) throw new Error('FIREBASE_SERVICE_ACCOUNT env var is missing');
  if (!process.env.RTDB_URL) throw new Error('RTDB_URL env var is missing');
  let sa;
  try { sa = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT); }
  catch (e) { throw new Error('FIREBASE_SERVICE_ACCOUNT is not valid JSON: ' + e.message); }
  if (sa.private_key) sa.private_key = sa.private_key.replace(/\\n/g, '\n');
  admin.initializeApp({ credential: admin.credential.cert(sa), databaseURL: process.env.RTDB_URL });
}
initFirebase();
const fs = admin.firestore();
const rtdb = admin.database();
const FV = admin.firestore.FieldValue;

rtdb.ref('platform_settings/botToken').on('value', (snap) => {
  const v = snap.val();
  const t = (typeof v === 'string' && v.trim()) || process.env.BOT_TOKEN || '';
  if (t !== state.botToken) {
    state.botToken = t;
    state.botId = null;
    state.botUsername = '';
    log('INFO', t ? 'Bot token loaded/updated' : 'Bot token is empty');
  }
}, (e) => log('ERROR', 'botToken listener failed:', e));

rtdb.ref('platform_settings/publisherRatePer1K').on('value', (snap) => {
  const n = Number(snap.val());
  state.rate = n > 0 ? n : CFG.DEFAULT_RATE_PER_1K;
}, (e) => log('ERROR', 'rate listener failed:', e));

async function genCode(prefix) {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  for (let i = 0; i < 8; i++) {
    let s = '';
    for (let k = 0; k < 6; k++) s += chars[Math.floor(Math.random() * chars.length)];
    const code = `${prefix}-${s}`;
    const tr = await rtdb.ref(`id_registry/${code}`).transaction((cur) => (cur ? undefined : { prefix, createdAt: Date.now() }));
    if (tr.committed) return code;
  }
  throw new Error('Could not allocate unique code');
}

let lastActivityTs = 0;
async function logActivity(title, desc, icon, color) {
  try {
    let ts = Date.now();
    if (ts <= lastActivityTs) ts = lastActivityTs + 1;
    lastActivityTs = ts;
    await rtdb.ref(`network_activities/${ts}`).set({ title, desc, time: 'Just now', icon: icon || 'campaign', color: color || '#2563eb', timestamp: ts });
  } catch (e) { log('WARN', 'activity log failed:', e); }
}

async function notify(uid, title, message, adId) {
  if (!uid) return;
  try {
    const now = Date.now();
    await rtdb.ref(`notifications/${uid}`).push({ title, message, date: dateStr(now), read: false, timestamp: now, ...(adId ? { adId } : {}) });
  } catch (e) { log('WARN', `notify ${uid} failed:`, e); }
}

async function creditPublisherWallet(uid, amount) {
  const res = await rtdb.ref(`publishers/${uid}/wallet`).transaction((w) => {
    w = (w && typeof w === 'object') ? w : {};
    return {
      ...w,
      balance: r2((Number(w.balance) || 0) + amount),
      totalEarnings: r2((Number(w.totalEarnings) || 0) + amount),
      pendingEarnings: Number(w.pendingEarnings) || 0,
      referralEarnings: Number(w.referralEarnings) || 0,
    };
  });
  if (!res.committed) throw new Error(`Wallet transaction not committed for ${uid}`);
  return res.snapshot.val();
}

async function creditAdvertiserWallet(uid, amount) {
  const res = await rtdb.ref(`users/${uid}/wallet`).transaction((w) => {
    w = (w && typeof w === 'object') ? w : {};
    return { ...w, balance: r2((Number(w.balance) || 0) + amount) };
  });
  if (!res.committed) throw new Error(`Advertiser wallet transaction not committed for ${uid}`);
}

async function claimTransition(ref, expected, updates) {
  const exp = Array.isArray(expected) ? expected : [expected];
  return fs.runTransaction(async (tx) => {
    const s = await tx.get(ref);
    if (!s.exists || !exp.includes(s.data().status)) return false;
    tx.update(ref, updates);
    return true;
  });
}

let tgChain = Promise.resolve();
function tgCall(method, params) {
  const run = async () => {
    if (!state.botToken) throw new Error('Bot token not loaded');
    const attempt = async () => {
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), 25000);
      try {
        const res = await fetch(`https://api.telegram.org/bot${state.botToken}/${method}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(params || {}),
          signal: ctl.signal,
        });
        const data = await res.json().catch(() => ({}));
        if (!data.ok) {
          const e = new Error(data.description || `HTTP ${res.status}`);
          e.code = data.error_code || res.status;
          e.retryAfter = data.parameters && data.parameters.retry_after;
          throw e;
        }
        return data.result;
      } finally { clearTimeout(timer); }
    };
    try {
      try { return await attempt(); }
      catch (e) {
        if (e.code === 429 && e.retryAfter) { await sleep((e.retryAfter + 1) * 1000); return await attempt(); }
        throw e;
      }
    } finally { await sleep(CFG.TG_DELAY_MS); }
  };
  const p = tgChain.then(run);
  tgChain = p.catch(() => {});
  return p;
}

function tgCallForm(method, buildFormData) {
  const run = async () => {
    if (!state.botToken) throw new Error('Bot token not loaded');
    const attempt = async () => {
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), 30000);
      try {
        const res = await fetch(`https://api.telegram.org/bot${state.botToken}/${method}`, {
          method: 'POST',
          body: buildFormData(),
          signal: ctl.signal,
        });
        const data = await res.json().catch(() => ({}));
        if (!data.ok) {
          const e = new Error(data.description || `HTTP ${res.status}`);
          e.code = data.error_code || res.status;
          e.retryAfter = data.parameters && data.parameters.retry_after;
          throw e;
        }
        return data.result;
      } finally { clearTimeout(timer); }
    };
    try {
      try { return await attempt(); }
      catch (e) {
        if (e.code === 429 && e.retryAfter) { await sleep((e.retryAfter + 1) * 1000); return await attempt(); }
        throw e;
      }
    } finally { await sleep(CFG.TG_DELAY_MS); }
  };
  const p = tgChain.then(run);
  tgChain = p.catch(() => {});
  return p;
}

async function tgDelete(chatId, messageId) {
  try { await tgCall('deleteMessage', { chat_id: chatId, message_id: messageId }); return { ok: true }; }
  catch (e) {
    if (/message to delete not found|message can't be deleted|MESSAGE_ID_INVALID/i.test(e.message)) return { ok: true, gone: true };
    return { ok: false, error: e };
  }
}

async function tgPin(chatId, messageId) {
  try { await tgCall('pinChatMessage', { chat_id: chatId, message_id: messageId, disable_notification: true }); }
  catch (e) {}
}

function truncateHtml(html, max) {
  html = String(html || '');
  if (html.length <= max) return html;
  const budget = max - 1;
  const stack = [];
  let out = '';
  let i = 0;
  const closers = (st) => st.slice().reverse().map((n) => `</${n}>`).join('');
  while (i < html.length) {
    let chunk;
    let newStack = stack;
    if (html[i] === '<') {
      const end = html.indexOf('>', i);
      if (end === -1) break;
      chunk = html.slice(i, end + 1);
      const m = /^<(\/?)([a-zA-Z][\w-]*)/.exec(chunk);
      if (m) {
        const name = m[2].toLowerCase();
        if (m[1] === '/') { const idx = stack.lastIndexOf(name); newStack = idx >= 0 ? stack.slice(0, idx) : stack; }
        else if (!/\/>$/.test(chunk)) newStack = [...stack, name];
      }
    } else if (html[i] === '&') {
      const m = /^&(#\d+|#x[0-9a-fA-F]+|\w+);/.exec(html.slice(i, i + 12));
      chunk = m ? m[0] : '&';
    } else chunk = html[i];
    if (out.length + chunk.length + closers(newStack).length > budget) break;
    out += chunk;
    if (newStack !== stack) { stack.length = 0; stack.push(...newStack); }
    i += chunk.length;
  }
  return out + '\u2026' + closers(stack);
}

function buildHtmlBody(ad) {
  const parts = [];
  const title = String(ad.title || '').trim();
  const desc = String(ad.desc || '').trim();
  if (title && CFG.INCLUDE_TITLE) parts.push(`<b>${esc(title)}</b>`);
  if (desc) parts.push(ad.parse_mode && String(ad.parse_mode).toUpperCase() !== 'HTML' ? esc(desc) : desc);
  return parts.join('\n\n');
}

function buildReplyMarkup(ad) {
  try {
    if (ad.reply_markup) {
      const rm = typeof ad.reply_markup === 'string' ? JSON.parse(ad.reply_markup) : ad.reply_markup;
      if (rm && Array.isArray(rm.inline_keyboard) && rm.inline_keyboard.length) return rm;
    }
  } catch (_) {}
  if (ad.hasButton && ad.button && ad.button.text && /^(https?:\/\/|tg:\/\/)/i.test(String(ad.button.url || ''))) {
    return { inline_keyboard: [[{ text: String(ad.button.text).slice(0, 60), url: String(ad.button.url) }]] };
  }
  return null;
}

async function sendAd(chatId, ad) {
  const markup = buildReplyMarkup(ad);
  const html = buildHtmlBody(ad) || esc(ad.title || 'Advertisement');
  const banner = String(ad.bannerUrl || '').trim();
  const withFallback = async (method, base, field, text) => {
    try { return await tgCall(method, { ...base, [field]: text, parse_mode: 'HTML' }); }
    catch (e) {
      if (/can't parse entities|unsupported start tag|can't find end|unexpected end tag/i.test(e.message)) {
        return tgCall(method, { ...base, [field]: stripHtml(text) });
      }
      throw e;
    }
  };
  const dataMatch = /^data:image\/([a-zA-Z0-9+.-]+);base64,(.+)$/i.exec(banner);
  if (dataMatch) {
    const extRaw = dataMatch[1].toLowerCase();
    const mime = `image/${extRaw === 'jpg' ? 'jpeg' : extRaw}`;
    const buf = Buffer.from(dataMatch[2], 'base64');
    const capHtml = truncateHtml(html, 1020);
    const makeFd = (useHtml) => {
      const fd = new FormData();
      fd.append('chat_id', String(chatId));
      fd.append('photo', new Blob([buf], { type: mime }), `banner.${extRaw}`);
      fd.append('caption', useHtml ? capHtml : stripHtml(capHtml));
      if (useHtml) fd.append('parse_mode', 'HTML');
      if (markup) fd.append('reply_markup', JSON.stringify(markup));
      return fd;
    };
    try {
      const m = await tgCallForm('sendPhoto', () => makeFd(true));
      return m.message_id;
    } catch (e) {
      if (/can't parse entities|unsupported start tag|can't find end|unexpected end tag/i.test(e.message)) {
        const m = await tgCallForm('sendPhoto', () => makeFd(false));
        return m.message_id;
      }
      if (!/IMAGE_PROCESS_FAILED|PHOTO_|photo/i.test(e.message)) throw e;
      log('WARN', `Base64 banner rejected, falling back to text: ${scrub(e)}`);
    }
  } else if (/^https?:\/\//i.test(banner)) {
    try {
      const m = await withFallback('sendPhoto', { chat_id: chatId, photo: banner, ...(markup ? { reply_markup: markup } : {}) }, 'caption', truncateHtml(html, 1020));
      return m.message_id;
    } catch (e) {
      if (!/wrong file identifier|failed to get HTTP URL content|wrong type of the web page content|IMAGE_PROCESS_FAILED|PHOTO_|photo/i.test(e.message)) throw e;
      log('WARN', `Banner rejected by Telegram, falling back to text: ${scrub(e)}`);
    }
  }
  const m = await withFallback('sendMessage', { chat_id: chatId, ...(markup ? { reply_markup: markup } : {}) }, 'text', truncateHtml(html, 4000));
  return m.message_id;
}

function pubUsername(ch) {
  let u = String((ch && ch.username) || '').trim();
  if (!u || /^-?\d+$/.test(u)) return null;
  u = u.replace(/^https?:\/\/t\.me\//i, '').replace(/^@/, '').split(/[/?]/)[0];
  return /^[A-Za-z][A-Za-z0-9_]{3,31}$/.test(u) ? u : null;
}

const shouldPin = (ch, mode) => (mode === 'Smart AI' ? ch && ch.aiAutoPin === true : ch && ch.selfAutoPin === true);

function normTracking(t, ad) {
  t = t || {}; ad = ad || {};
  const valid = ['days_only', 'views_only', 'daily_views', 'duration_total_views'];
  const mode = valid.includes(t.mode) ? t.mode : (ad.packageType === 'views' ? 'views_only' : 'days_only');
  const hasDaysLimit = typeof t.hasDaysLimit === 'boolean' ? t.hasDaysLimit : mode !== 'views_only';
  let days = Number(t.days) || 0;
  if (!days && mode === 'days_only') days = Number(ad.packageValue) || 1;
  if (!days && hasDaysLimit) days = 1;
  const dailyViews = Number(t.dailyViews) || 0;
  const totalViews = Number(t.totalViews) || (mode === 'views_only' ? Number(ad.packageValue) || 0 : 0);
  return { mode, days, dailyViews, totalViews, hasDaysLimit };
}

function targetViewsOf(tr, bc) {
  if (bc && Number(bc.targetViews) > 0) return Number(bc.targetViews);
  if (tr.totalViews > 0) return tr.totalViews;
  if (tr.dailyViews > 0 && tr.days > 0) return tr.dailyViews * tr.days;
  return 0;
}

function nextRepostOf(bc, tr) {
  if (!tr.hasDaysLimit) return 0;
  return Number(bc.nextRepostAt) || ((Number(bc.lastRepostAt) || Number(bc.timestamp) || Date.now()) + DAY_MS);
}

function computeEarned(bc, tr, total) {
  if (tr.mode === 'days_only') {
    if (total > 0) return r2((total / 1000) * state.rate);
    return r2(Math.max(0, Number(bc.estReward) || 0));
  }
  const target = targetViewsOf(tr, bc);
  const eff = target > 0 ? Math.min(total, target) : total;
  return r2((eff / 1000) * state.rate);
}

function isComplete(bc, tr, total, now) {
  const daysDone = tr.hasDaysLimit && tr.days > 0 && (Number(bc.currentCycleDay) || 1) >= tr.days && now >= nextRepostOf(bc, tr);
  const viewsDone = targetViewsOf(tr, bc) > 0 && total >= targetViewsOf(tr, bc);
  if (tr.mode === 'views_only') return viewsDone;
  if (tr.mode === 'days_only') return daysDone;
  return daysDone || (tr.totalViews > 0 && total >= tr.totalViews);
}

function progressRatio(bc, tr, total, now) {
  const target = targetViewsOf(tr, bc);
  if (target > 0) return total / target;
  if (tr.hasDaysLimit && tr.days > 0) return (now - (Number(bc.timestamp) || now)) / (tr.days * DAY_MS);
  return 0;
}

function parseCount(str) {
  const s = String(str || '').trim().replace(/[,\s]/g, '');
  const m = /^([\d.]+)([KkMm])?$/.exec(s);
  if (!m) return null;
  let n = parseFloat(m[1]);
  if (!Number.isFinite(n)) return null;
  if (m[2]) n *= /k/i.test(m[2]) ? 1e3 : 1e6;
  return Math.round(n);
}

async function fetchEmbed(username, msgId) {
  const url = `https://t.me/${encodeURIComponent(username)}/${msgId}?embed=1`;
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), 15000);
  try {
    const res = await fetch(url, { headers: { 'User-Agent': CFG.UA, Accept: 'text/html', 'Accept-Language': 'en' }, signal: ctl.signal, redirect: 'follow' });
    if (!res.ok) return { status: 'unknown' };
    const html = await res.text();
    if (/class="[^"]*tgme_widget_message_error|Post not found/i.test(html)) return { status: 'deleted' };
    const m = /class="tgme_widget_message_views">([^<]*)</i.exec(html);
    if (m) { const v = parseCount(m[1]); if (v !== null) return { status: 'ok', views: v }; }
    if (/tgme_widget_message_text|tgme_widget_message_photo|tgme_widget_message_bubble|tgme_widget_message_footer/.test(html)) return { status: 'ok', views: 0 };
    return { status: 'unknown' };
  } catch (_) { return { status: 'unknown' }; }
  finally { clearTimeout(timer); }
}

async function initMtproto() {
  const { TG_API_ID, TG_API_HASH, TG_SESSION_STRING } = process.env;
  state.mtConfigured = Boolean(TG_API_ID && TG_API_HASH && TG_SESSION_STRING);
  if (!state.mtConfigured) { log('INFO', 'MTProto not configured (private-channel views disabled)'); return; }
  try {
    const lib = require('telegram');
    const { StringSession } = require('telegram/sessions');
    const client = new lib.TelegramClient(new StringSession(TG_SESSION_STRING), Number(TG_API_ID), TG_API_HASH, { connectionRetries: 5 });
    await client.connect();
    if (!(await client.checkAuthorization())) throw new Error('MTProto session is not authorized');
    await client.getDialogs({ limit: 500 });
    mt.client = client; mt.lib = lib; state.mtActive = true; state.mtError = null;
    log('INFO', 'MTProto active');
  } catch (e) {
    state.mtActive = false;
    state.mtError = scrub(e);
    log('ERROR', 'MTProto init failed (continuing without it):', e);
  }
}

async function mtProbe(chatId, msgId, isChannel) {
  const { Api } = mt.lib;
  const key = Number(chatId);
  let msgs;
  try { msgs = await mt.client.getMessages(key, { ids: [msgId] }); }
  catch (e) { await mt.client.getDialogs({ limit: 500 }).catch(() => {}); msgs = await mt.client.getMessages(key, { ids: [msgId] }); }
  const m = msgs && msgs[0];
  if (!m || m instanceof Api.MessageEmpty) return { exists: false, views: isChannel ? 0 : null };
  let views = typeof m.views === 'number' ? m.views : null;
  if (isChannel) {
    try {
      const peer = await mt.client.getInputEntity(key);
      const r = await mt.client.invoke(new Api.messages.GetMessagesViews({ peer, id: [msgId], increment: false }));
      const v = r && r.views && r.views[0] && r.views[0].views;
      if (typeof v === 'number') views = v;
    } catch (_) {}
  }
  return { exists: true, views };
}

async function forwardProbe(chatId, msgId) {
  if (!CFG.LOG_CHAT_ID) return { exists: null, views: null };
  try {
    const fwd = await tgCall('forwardMessage', { chat_id: CFG.LOG_CHAT_ID, from_chat_id: chatId, message_id: msgId, disable_notification: true });
    if (fwd && fwd.message_id) await tgDelete(CFG.LOG_CHAT_ID, fwd.message_id);
    return { exists: true, views: null };
  } catch (e) {
    if (/message to forward not found|MESSAGE_ID_INVALID/i.test(e.message)) return { exists: false, views: null };
    return { exists: null, views: null };
  }
}

async function probeOnce(bc, ch) {
  const isChannel = ch.type !== 'Group';
  const user = pubUsername(ch);
  if (isChannel && user) {
    const r = await fetchEmbed(user, bc.telegramMessageId);
    if (r.status === 'deleted') return { exists: false, views: null };
    if (r.status === 'ok') return { exists: true, views: r.views };
    return { exists: null, views: null };
  }
  if (state.mtActive) {
    try { return await mtProbe(bc.chatId, bc.telegramMessageId, isChannel); }
    catch (e) { log('WARN', `MTProto probe failed for ${bc.id}:`, e); return { exists: null, views: null }; }
  }
  return forwardProbe(bc.chatId, bc.telegramMessageId);
}

async function probePost(bc, ch) {
  let r = await probeOnce(bc, ch);
  if (r.exists === false) {
    await sleep(2500);
    const r2c = await probeOnce(bc, ch);
    if (r2c.exists !== false) r = r2c;
  }
  return r;
}

function botLostError(e) {
  return /not enough rights|have no rights|chat not found|bot was kicked|not a member|CHAT_WRITE_FORBIDDEN|bot is not a member|CHAT_ADMIN_REQUIRED|PEER_ID_INVALID|forbidden/i.test(String(e && e.message ? e.message : e)) || (e && e.code === 403);
}

async function markBotLost(chatId, channelDocId, ch, publisherId, name, reason) {
  try {
    if (channelDocId) await fs.collection('channels').doc(channelDocId).update({ botHasAdmin: false });
    if (chatId) await rtdb.ref(`channel_registry/${chatId}`).update({ botHasAdmin: false });
  } catch (e) { log('WARN', 'markBotLost write failed:', e); }
  if (!ch || ch.botHasAdmin !== false) {
    await notify(
      publisherId,
      'Bot Admin Access Removed',
      `Administrator access for the bot was removed in "${name || chatId}". ${reason || 'Please re-add the bot as an administrator with Post and Delete permissions to continue receiving ads.'}`
    );
  }
}

function makeCtx() {
  const chCache = new Map();
  const adCache = new Map();
  return {
    async getChannel(id) {
      if (!id) return null;
      if (!chCache.has(id)) { const s = await fs.collection('channels').doc(id).get(); chCache.set(id, s.exists ? { id: s.id, ...s.data() } : null); }
      return chCache.get(id);
    },
    async getAd(id) {
      if (!id) return null;
      if (!adCache.has(id)) { const s = await fs.collection('ads').doc(id).get(); adCache.set(id, s.exists ? { id: s.id, ...s.data() } : null); }
      return adCache.get(id);
    },
  };
}

async function ensureBotIdentity() {
  if (state.botId) return state.botId;
  const me = await tgCall('getMe', {});
  state.botId = me.id;
  state.botUsername = me.username || '';
  return state.botId;
}

async function checkChatBotAdmin(chatId, ch, duringCampaign) {
  const key = String(chatId);
  try {
    const botId = await ensureBotIdentity();
    const m = await tgCall('getChatMember', { chat_id: chatId, user_id: botId });
    if (!m || !['administrator', 'creator'].includes(m.status)) {
      return {
        ok: false,
        reason: duringCampaign
          ? 'The bot was removed from administrator rights during an active campaign.'
          : 'The bot was removed from administrator rights.',
      };
    }
    if (m.status === 'administrator') {
      const isGroup = ch && ch.type === 'Group';
      if (!isGroup && (m.can_post_messages === false || m.can_delete_messages === false)) {
        return {
          ok: false,
          reason: duringCampaign
            ? 'Required channel administrator permissions (Post or Delete Messages) were revoked for the bot during an active campaign.'
            : 'Required channel administrator permissions (Post or Delete Messages) are disabled for the bot.',
        };
      }
      if (isGroup && m.can_delete_messages === false) {
        return {
          ok: false,
          reason: duringCampaign
            ? 'Required group administrator permission (Delete Messages) was revoked for the bot during an active campaign.'
            : 'Required group administrator permission (Delete Messages) is disabled for the bot.',
        };
      }
    }
    return { ok: true };
  } catch (e) {
    if (botLostError(e)) {
      return {
        ok: false,
        reason: duringCampaign
          ? 'The bot was kicked or removed from the channel/group during an active campaign.'
          : 'The bot was kicked or removed from the channel/group.',
      };
    }
    log('WARN', `Admin check skipped for ${key}:`, e);
    return { ok: true, transientError: true };
  }
}

async function failBroadcast(bc, ad, total, now, customReason) {
  const reason = customReason || 'The sponsored post was deleted early by the publisher before campaign completion.';
  const bcRef = fs.collection('broadcast_orders').doc(bc.id);
  const claimed = await claimTransition(bcRef, 'Broadcasting', {
    status: 'Failed',
    failReason: reason,
    postDeleted: true,
    deletedAt: now,
    deliveredViews: total,
    estReward: 0,
    rewardCredited: false,
  });
  if (!claimed) return false;

  log('WARN', `Campaign failed: order=${bc.id} (${bc.adCode || 'N/A'}) reason="${reason}"`);
  await notify(
    bc.publisherId,
    'Campaign Policy Violation',
    `Your campaign "${bc.title || bc.adCode}" was terminated: ${reason} No reward was credited.`,
    bc.adId
  );
  await logActivity(
    'Campaign Terminated',
    `${bc.title || bc.adCode} was terminated (${reason})`,
    'warning',
    '#ef4444'
  );

  if (!ad) return true;

  const tr = normTracking(bc.tracking || ad.tracking, ad);
  const ratio = progressRatio(bc, tr, total, now);
  const adRef = fs.collection('ads').doc(ad.id);

  if (ratio < 0.2 && (ad.retryCount || 0) < 1) {
    const ok = await claimTransition(adRef, 'ACTIVE', {
      status: 'PROCESSING',
      retryCount: 1,
      deliveredCount: 0,
      failReason: reason,
      assignedPublisherId: FV.delete(),
      assignedPublisherName: FV.delete(),
      assignedChannelId: FV.delete(),
      telegramMessageId: FV.delete(),
      publishedAt: FV.delete(),
    });
    if (ok) {
      await notify(
        ad.userId,
        'Campaign Reassigned',
        `Your campaign "${ad.title || ad.adCode}" was interrupted (${reason}) and has been returned to the queue for another publisher.`,
        ad.id
      );
    }
    return true;
  }

  const ok = await claimTransition(adRef, 'ACTIVE', {
    status: 'FAILED',
    deliveredCount: total,
    failReason: reason,
    failedAt: now,
  });
  if (!ok) return true;

  const amount = r2(ad.amount);
  if (!ad.isFreeReferralAd && amount > 0) {
    let credited = false;
    for (let i = 0; i < 3 && !credited; i++) {
      try { await creditAdvertiserWallet(ad.userId, amount); credited = true; }
      catch (e) { log('WARN', `Refund attempt ${i + 1} failed for ${ad.id}:`, e); await sleep(1000 * (i + 1)); }
    }
    if (credited) {
      try {
        const trxCode = await genCode('TRX');
        await fs.collection('transactions').doc(`refund_${ad.id}`).set({
          userId: ad.userId,
          advertiserId: ad.advertiserId || '',
          userName: ad.userName || '',
          type: 'Ad Refund',
          gateway: 'Wallet Credit',
          amount,
          trxCode,
          referenceHash: ad.adCode || '',
          status: 'Completed',
          date: dateStr(now),
          timestamp: now,
        });
      } catch (e) { log('ERROR', `Refund ledger write failed for ${ad.id}:`, e); }
      await notify(
        ad.userId,
        'Campaign Failed - Refunded',
        `Your campaign "${ad.title || ad.adCode}" could not be completed (${reason}). $${amount.toFixed(2)} has been refunded to your wallet.`,
        ad.id
      );
    } else {
      log('ERROR', `REFUND NOT CREDITED for ad ${ad.id} (${amount} USD) - manual action required`);
    }
  } else {
    await notify(
      ad.userId,
      'Campaign Failed',
      `Your campaign "${ad.title || ad.adCode}" could not be completed (${reason}).`,
      ad.id
    );
  }
  return true;
}

async function completeBroadcast(bc, ad, tr, total, now, alreadyDeleted) {
  const pubId = bc.publisherId;
  if (!pubId) { log('ERROR', `Order ${bc.id} has no publisherId, cannot complete`); return; }
  const reward = computeEarned(bc, tr, total);
  let finalReward = 0;
  let ours = false;

  if (reward > 0) {
    const markerRef = rtdb.ref(`publishers/${pubId}/credited_broadcasts/${bc.id}`);
    const tr1 = await markerRef.transaction((cur) => (cur ? undefined : { credited: true, amount: reward, timestamp: now, by: 'cloud-worker' }));
    const marker = tr1.snapshot.val() || {};
    if (tr1.committed) {
      try { await creditPublisherWallet(pubId, reward); ours = true; finalReward = reward; }
      catch (e) { await markerRef.remove().catch(() => {}); throw e; }
    } else {
      finalReward = Number(marker.amount) || 0;
      ours = marker.by === 'cloud-worker';
    }
  }

  const b = fs.batch();
  b.update(fs.collection('broadcast_orders').doc(bc.id), {
    status: 'Completed',
    rewardCredited: true,
    creditedAt: now,
    completedAt: now,
    deliveredViews: total,
    ...(finalReward > 0 ? { estReward: finalReward } : {}),
  });
  if (ad) b.update(fs.collection('ads').doc(ad.id), { status: 'COMPLETED', deliveredCount: total, completedAt: now });
  if (bc.channelId) {
    const chRef = fs.collection('channels').doc(bc.channelId);
    if ((await chRef.get()).exists) b.update(chRef, { viewsCount: FV.increment(total), ...(ours ? { totalEarnings: FV.increment(finalReward) } : {}) });
  }
  await b.commit();
  log('INFO', `Completed order ${bc.id} (${bc.adCode}) views=${total} reward=${finalReward}`);

  try {
    const chSnap = bc.channelId ? await fs.collection('channels').doc(bc.channelId).get() : null;
    const chData = chSnap && chSnap.exists ? chSnap.data() : null;
    if (alreadyDeleted) {
      await fs.collection('broadcast_orders').doc(bc.id).update({ postDeleted: true, deletedAt: now });
    } else if (chData && chData.autoDelete === true && !bc.postDeleted) {
      const d = await tgDelete(bc.chatId, bc.telegramMessageId);
      if (d.ok) await fs.collection('broadcast_orders').doc(bc.id).update({ postDeleted: true, deletedAt: Date.now() });
      else log('WARN', `Auto-delete failed for ${bc.id}:`, d.error);
    }
  } catch (e) { log('WARN', `Auto-delete step failed for ${bc.id}:`, e); }

  if (ad) {
    await notify(
      ad.userId,
      'Campaign Completed',
      `Your campaign "${ad.title || ad.adCode}" finished successfully with ${total.toLocaleString('en-US')} verified views.`,
      ad.id
    );
  }
  await notify(
    pubId,
    'Reward Credited',
    `৳${finalReward.toFixed(2)} has been credited to your balance for completing "${bc.title || bc.adCode}".`,
    bc.adId
  );
  await logActivity('Campaign Completed', `${bc.title || bc.adCode} delivered ${total.toLocaleString('en-US')} views`, 'check_circle', '#10b981');
}

async function repostCycle(bc, ad, ch, tr, msgViews, now, total) {
  if (!ad) { log('WARN', `Cannot repost order ${bc.id}: ad ${bc.adId} missing`); return false; }
  const bcRef = fs.collection('broadcast_orders').doc(bc.id);
  const newOffset = (Number(bc.cycleViewsOffset) || 0) + msgViews;
  const nextDay = (Number(bc.currentCycleDay) || 1) + 1;

  let newMsgId;
  try {
    newMsgId = await sendAd(bc.chatId, ad);
  } catch (e) {
    if (botLostError(e)) {
      const reason = 'The bot could not repost the multi-day campaign because administrator rights were revoked.';
      await markBotLost(String(bc.chatId), bc.channelId, ch, bc.publisherId, bc.channelName, reason);
      await failBroadcast(bc, ad, total, now, reason);
      return false;
    }
    throw e;
  }

  try {
    await bcRef.update({ telegramMessageId: newMsgId, currentCycleDay: nextDay, cycleViewsOffset: newOffset, lastRepostAt: now, nextRepostAt: now + DAY_MS });
  } catch (e) {
    await tgDelete(bc.chatId, newMsgId);
    throw e;
  }
  await tgDelete(bc.chatId, bc.telegramMessageId);
  if (shouldPin(ch, bc.modeUsed)) await tgPin(bc.chatId, newMsgId);
  await fs.collection('ads').doc(ad.id).update({ telegramMessageId: newMsgId }).catch(() => {});
  await notify(
    bc.publisherId,
    'Ad Reposted',
    `Day ${nextDay} of ${tr.days} for "${bc.title || bc.adCode}" has been reposted automatically.`,
    bc.adId
  );
  log('INFO', `Reposted order ${bc.id} day ${nextDay}/${tr.days}`);
  return true;
}

async function processBroadcast(doc, ctx, stats) {
  const bc = { id: doc.id, ...doc.data() };
  if (bc.status !== 'Broadcasting') return;
  if (!bc.chatId || !bc.telegramMessageId) {
    log('WARN', `Order ${bc.id} missing chatId/telegramMessageId`);
    return;
  }

  stats.checked++;
  const now = Date.now();
  const chDoc = await ctx.getChannel(bc.channelId);
  const ch = chDoc || { type: 'Channel', username: '', chatId: bc.chatId };
  const ad = await ctx.getAd(bc.adId);
  const tr = normTracking(bc.tracking || (ad && ad.tracking), ad || bc);

  const adminCheck = await checkChatBotAdmin(bc.chatId, chDoc, true);
  if (!adminCheck.ok) {
    stats.botLostDetected++;
    await markBotLost(String(bc.chatId), bc.channelId, chDoc, bc.publisherId, bc.channelName, adminCheck.reason);
    const failed = await failBroadcast(bc, ad, Number(bc.deliveredViews) || 0, now, adminCheck.reason);
    if (failed) stats.failed++;
    return;
  }

  const probe = await probePost(bc, ch);
  const offset = Number(bc.cycleViewsOffset) || 0;
  const prevMsgViews = Math.max(0, (Number(bc.deliveredViews) || 0) - offset);
  let msgViews = prevMsgViews;
  if (probe.exists !== false && typeof probe.views === 'number') msgViews = Math.max(prevMsgViews, probe.views);
  const total = offset + msgViews;

  if (probe.exists === false) {
    if (isComplete(bc, tr, total, now)) {
      await completeBroadcast(bc, ad, tr, total, now, true);
      stats.completed++;
      return;
    }
    const failed = await failBroadcast(
      bc,
      ad,
      total,
      now,
      'The sponsored post was deleted early by the publisher before campaign completion.'
    );
    if (failed) stats.failed++;
    return;
  }

  const earned = computeEarned(bc, tr, total);
  if ((Number(bc.deliveredViews) || 0) !== total || r2(bc.estReward) !== earned) {
    const b = fs.batch();
    b.update(fs.collection('broadcast_orders').doc(bc.id), { deliveredViews: total, estReward: earned });
    if (ad && (Number(ad.deliveredCount) || 0) !== total) b.update(fs.collection('ads').doc(ad.id), { deliveredCount: total });
    await b.commit();
    bc.deliveredViews = total;
    bc.estReward = earned;
    if (ad) ad.deliveredCount = total;
    stats.updated++;
  }

  if (isComplete(bc, tr, total, now)) {
    await completeBroadcast(bc, ad, tr, total, now, false);
    stats.completed++;
    return;
  }

  if (tr.hasDaysLimit && (Number(bc.currentCycleDay) || 1) < tr.days && now >= nextRepostOf(bc, tr)) {
    const okRepost = await repostCycle(bc, ad, chDoc, tr, msgViews, now, total);
    if (okRepost) stats.reposted++;
    else stats.failed++;
  }
}

async function runTracker() {
  if (W.tracker.isRunning) return;
  W.tracker.isRunning = true;
  const startedAt = Date.now();
  state.lastRunAt = startedAt;
  const stats = {
    checked: 0,
    updated: 0,
    completed: 0,
    failed: 0,
    botLostDetected: 0,
    reposted: 0,
    errors: 0,
  };
  try {
    if (!state.botToken) {
      state.lastError = 'Bot token is not loaded in RTDB or environment variables.';
      log('WARN', 'Tracker skipped: bot token not loaded');
      return;
    }
    const snap = await fs.collection('broadcast_orders').where('status', '==', 'Broadcasting').get();
    state.activeBroadcasts = snap.size;
    const ctx = makeCtx();
    for (const doc of snap.docs) {
      try {
        await processBroadcast(doc, ctx, stats);
      } catch (e) {
        stats.errors++;
        state.lastError = scrub(e);
        log('ERROR', `Tracker failed for order ${doc.id}:`, e);
      }
      await sleep(300);
    }
    state.lastSyncAt = Date.now();
    if (stats.errors === 0) state.lastError = null;
    state.lastCycleStats = stats;
  } catch (e) {
    stats.errors++;
    state.lastError = scrub(e);
    state.lastCycleStats = stats;
    log('ERROR', 'Tracker cycle failed:', e);
  } finally {
    state.lastDurationMs = Date.now() - startedAt;
    W.tracker.isRunning = false;
  }
}

async function runOnlineChannelMonitor() {
  if (W.chanCheck.isRunning) return;
  W.chanCheck.isRunning = true;
  const startedAt = Date.now();
  state.chanLastRunAt = startedAt;
  const stats = {
    onlineUsers: 0,
    freeChecked: 0,
    botLostDetected: 0,
    restored: 0,
    membersUpdated: 0,
    errors: 0,
  };

  try {
    if (!state.botToken) {
      state.chanLastError = 'Bot token is not loaded in RTDB or environment variables.';
      return;
    }

    const pubsSnap = await rtdb.ref('publishers_list').once('value');
    const pubsVal = pubsSnap.val() || {};
    const now = Date.now();
    const onlinePubIds = Object.keys(pubsVal).filter((uid) => {
      const lastAct = Number((pubsVal[uid] && pubsVal[uid].lastActive) || 0);
      return lastAct > 0 && (now - lastAct) <= CFG.ONLINE_WINDOW_MS;
    });

    state.onlinePublishers = onlinePubIds.length;
    stats.onlineUsers = onlinePubIds.length;

    if (onlinePubIds.length === 0) {
      state.chanLastSyncAt = Date.now();
      state.chanLastError = null;
      state.chanLastCycleStats = stats;
      return;
    }

    const activeSnap = await fs.collection('broadcast_orders').where('status', '==', 'Broadcasting').get();
    const busyIds = new Set();
    const busyChats = new Set();
    activeSnap.forEach((d) => {
      const b = d.data();
      if (b.channelId) busyIds.add(b.channelId);
      if (b.chatId) busyChats.add(String(b.chatId));
    });

    const onlineChannels = [];
    for (let i = 0; i < onlinePubIds.length; i += 10) {
      const chunk = onlinePubIds.slice(i, i + 10);
      const chSnap = await fs.collection('channels').where('publisherId', 'in', chunk).get();
      chSnap.forEach((docSnap) => {
        const ch = { id: docSnap.id, ...docSnap.data() };
        if ((ch.status || 'Connected') !== 'Connected') return;
        if (!ch.chatId) return;
        if (busyIds.has(ch.id) || busyChats.has(String(ch.chatId))) return;
        onlineChannels.push(ch);
      });
    }

    for (const ch of onlineChannels) {
      try {
        stats.freeChecked++;
        const res = await checkChatBotAdmin(ch.chatId, ch, false);
        if (res.transientError) continue;

        if (!res.ok) {
          if (ch.botHasAdmin !== false) stats.botLostDetected++;
          await markBotLost(String(ch.chatId), ch.id, ch, ch.publisherId, ch.name, res.reason);
        } else {
          const updates = {};
          if (ch.botHasAdmin === false) updates.botHasAdmin = true;

          try {
            const cnt = await tgCall('getChatMemberCount', { chat_id: ch.chatId });
            if (typeof cnt === 'number' && cnt !== Number(ch.membersCount || 0)) {
              updates.membersCount = cnt;
              stats.membersUpdated++;
            }
          } catch (_) {}

          if (Object.keys(updates).length > 0) {
            await fs.collection('channels').doc(ch.id).update(updates);
          }

          if (ch.botHasAdmin === false) {
            stats.restored++;
            await rtdb.ref(`channel_registry/${ch.chatId}`).update({ botHasAdmin: true }).catch(() => {});
            await notify(
              ch.publisherId,
              'Bot Admin Access Restored',
              `Administrator access for the bot has been verified in "${ch.name || ch.chatId}". Your property is active again.`
            );
          }
        }
      } catch (e) {
        stats.errors++;
        state.chanLastError = scrub(e);
        log('WARN', `Free channel check failed for ${ch.id}:`, e);
      }
      await sleep(250);
    }

    state.chanLastSyncAt = Date.now();
    if (stats.errors === 0) state.chanLastError = null;
    state.chanLastCycleStats = stats;
  } catch (e) {
    stats.errors++;
    state.chanLastError = scrub(e);
    state.chanLastCycleStats = stats;
    log('ERROR', 'Online channel monitor cycle failed:', e);
  } finally {
    state.chanLastDurationMs = Date.now() - startedAt;
    W.chanCheck.isRunning = false;
  }
}

const app = express();
app.disable('x-powered-by');

app.get(['/', '/health'], (req, res) => {
  res.status(200).json({
    ok: true,
    mode: 'TRACKER_ONLY',
    uptimeSeconds: Math.round(process.uptime()),
    activeBroadcasts: state.activeBroadcasts,
    onlinePublishers: state.onlinePublishers,
    botTokenLoaded: !!state.botToken,
    mtprotoActive: state.mtActive,
    lastSyncAt: state.lastSyncAt ? new Date(state.lastSyncAt).toISOString() : null,
  });
});

app.get('/check-api', async (req, res) => {
  const problems = [];
  let firestoreOk = false;
  let firestoreError = null;
  let rtdbOk = false;
  let rtdbError = null;
  let botApiOk = false;
  let botApiError = null;

  try {
    const snap = await Promise.race([
      fs.collection('broadcast_orders').where('status', '==', 'Broadcasting').limit(1).get(),
      new Promise((_, rej) => setTimeout(() => rej(new Error('Firestore check timed out')), 7000)),
    ]);
    firestoreOk = Boolean(snap);
  } catch (e) {
    firestoreError = scrub(e);
    problems.push(`Firestore error: ${firestoreError}`);
  }

  try {
    await Promise.race([
      rtdb.ref('platform_settings/publisherRatePer1K').once('value'),
      new Promise((_, rej) => setTimeout(() => rej(new Error('RTDB check timed out')), 7000)),
    ]);
    rtdbOk = true;
  } catch (e) {
    rtdbError = scrub(e);
    problems.push(`Realtime Database error: ${rtdbError}`);
  }

  if (!state.botToken) {
    botApiError = 'Bot token is not configured in RTDB or BOT_TOKEN environment variable.';
    problems.push(botApiError);
  } else {
    try {
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), 7000);
      try {
        const tgRes = await fetch(`https://api.telegram.org/bot${state.botToken}/getMe`, { signal: ctl.signal });
        const tgJson = await tgRes.json().catch(() => ({}));
        if (tgJson && tgJson.ok && tgJson.result) {
          botApiOk = true;
          state.botId = tgJson.result.id;
          state.botUsername = tgJson.result.username || '';
        } else {
          botApiError = (tgJson && tgJson.description) || `Telegram API returned HTTP ${tgRes.status}`;
          problems.push(`Telegram Bot API error: ${botApiError}`);
        }
      } finally {
        clearTimeout(timer);
      }
    } catch (e) {
      botApiError = scrub(e);
      problems.push(`Telegram Bot API unreachable: ${botApiError}`);
    }
  }

  if (state.mtConfigured && !state.mtActive) {
    problems.push(`MTProto is configured but inactive: ${state.mtError || 'Unknown connection error'}`);
  }

  const now = Date.now();
  const trackerStale = state.lastRunAt > 0 && (now - state.lastRunAt) > (CFG.TRACK_INTERVAL_MS * 3) && !W.tracker.isRunning;
  if (trackerStale) {
    problems.push(`Tracker loop appears delayed (last run was ${Math.round((now - state.lastRunAt) / 1000)}s ago).`);
  }
  if (state.lastError) {
    problems.push(`Last tracker error: ${state.lastError}`);
  }

  const chanStale = state.chanLastRunAt > 0 && (now - state.chanLastRunAt) > (CFG.CHANNEL_CHECK_INTERVAL_MS * 3) && !W.chanCheck.isRunning;
  if (chanStale) {
    problems.push(`Channel monitor loop appears delayed (last run was ${Math.round((now - state.chanLastRunAt) / 1000)}s ago).`);
  }
  if (state.chanLastError) {
    problems.push(`Last channel monitor error: ${state.chanLastError}`);
  }

  const allOk = problems.length === 0;
  res.status(allOk ? 200 : 503).json({
    ok: allOk,
    status: allOk ? 'HEALTHY' : 'ISSUE_DETECTED',
    message: allOk
      ? 'All systems are live and operating normally.'
      : `Detected ${problems.length} issue(s) requiring attention.`,
    mode: 'TRACKER_ONLY',
    autoPublishEnabled: false,
    serverTimeUtc: new Date(now).toISOString(),
    serverTimeDhaka: dhakaTimeStr(now),
    uptimeSeconds: Math.round(process.uptime()),
    checks: {
      firebase: {
        ok: firestoreOk && rtdbOk,
        firestoreOk,
        firestoreError,
        rtdbOk,
        rtdbError,
      },
      telegramBot: {
        ok: botApiOk,
        tokenLoaded: !!state.botToken,
        botId: state.botId,
        botUsername: state.botUsername ? `@${state.botUsername}` : null,
        error: botApiError,
      },
      mtproto: {
        configured: state.mtConfigured,
        active: state.mtActive,
        error: state.mtError,
      },
      trackerWorker: {
        runningNow: W.tracker.isRunning,
        intervalSeconds: Math.round(CFG.TRACK_INTERVAL_MS / 1000),
        adminCheckIntervalSeconds: Math.round(CFG.TRACK_INTERVAL_MS / 1000),
        activeBroadcasts: state.activeBroadcasts,
        lastRunAt: state.lastRunAt ? new Date(state.lastRunAt).toISOString() : null,
        lastSyncAt: state.lastSyncAt ? new Date(state.lastSyncAt).toISOString() : null,
        lastDurationMs: state.lastDurationMs,
        lastCycleStats: state.lastCycleStats,
        lastError: state.lastError,
      },
      channelMonitorWorker: {
        runningNow: W.chanCheck.isRunning,
        intervalSeconds: Math.round(CFG.CHANNEL_CHECK_INTERVAL_MS / 1000),
        onlineWindowSeconds: Math.round(CFG.ONLINE_WINDOW_MS / 1000),
        onlinePublishers: state.onlinePublishers,
        lastRunAt: state.chanLastRunAt ? new Date(state.chanLastRunAt).toISOString() : null,
        lastSyncAt: state.chanLastSyncAt ? new Date(state.chanLastSyncAt).toISOString() : null,
        lastDurationMs: state.chanLastDurationMs,
        lastCycleStats: state.chanLastCycleStats,
        lastError: state.chanLastError,
      },
      config: {
        ratePer1KBDT: state.rate,
        logChatConfigured: !!CFG.LOG_CHAT_ID,
      },
    },
    problems,
  });
});

const server = app.listen(CFG.PORT, '0.0.0.0', () => log('INFO', `HTTP server listening on :${CFG.PORT}`));

(async () => {
  await initMtproto();
  W.tracker.timer = setInterval(runTracker, CFG.TRACK_INTERVAL_MS);
  W.chanCheck.timer = setInterval(runOnlineChannelMonitor, CFG.CHANNEL_CHECK_INTERVAL_MS);
  setTimeout(runTracker, 10000);
  setTimeout(runOnlineChannelMonitor, 18000);
  log('INFO', 'Tracker (90s) and online channel monitor (120s) scheduled');
})();

async function shutdown(sig) {
  log('INFO', `${sig} received, shutting down`);
  clearInterval(W.tracker.timer);
  clearInterval(W.chanCheck.timer);
  const force = setTimeout(() => process.exit(0), 10000);
  try { if (mt.client) await mt.client.disconnect(); } catch (_) {}
  server.close(() => { clearTimeout(force); process.exit(0); });
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('unhandledRejection', (e) => log('ERROR', 'unhandledRejection:', e));
process.on('uncaughtException', (e) => log('ERROR', 'uncaughtException:', e));vv'use strict';
try { require('dotenv').config(); } catch (_) {}

const express = require('express');
const admin = require('firebase-admin');

const DAY_MS = 86400000;
const CFG = {
  PORT: Number(process.env.PORT) || 3000,
  TG_DELAY_MS: Math.min(500, Math.max(300, Number(process.env.TG_DELAY_MS) || 400)),
  TRACK_INTERVAL_MS: 90 * 1000,
  CHANNEL_CHECK_INTERVAL_MS: 120 * 1000,
  ONLINE_WINDOW_MS: 3 * 60 * 1000,
  TZ: 'Asia/Dhaka',
  DEFAULT_RATE_PER_1K: 20,
  LOG_CHAT_ID: (process.env.LOG_CHAT_ID || '').trim(),
  INCLUDE_TITLE: String(process.env.POST_INCLUDE_TITLE || 'true').toLowerCase() !== 'false',
  DAYS_ONLY_MIN_PER_DAY: Number(process.env.DAYS_ONLY_MIN_REWARD_PER_DAY_BDT) || 0,
  UA: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
};

const state = {
  botToken: '',
  botId: null,
  botUsername: '',
  rate: CFG.DEFAULT_RATE_PER_1K,
  mtActive: false,
  mtConfigured: false,
  mtError: null,
  activeBroadcasts: 0,
  lastSyncAt: 0,
  lastRunAt: 0,
  lastDurationMs: 0,
  lastError: null,
  lastCycleStats: {
    checked: 0,
    updated: 0,
    completed: 0,
    failed: 0,
    botLostDetected: 0,
    reposted: 0,
    errors: 0,
  },
  onlinePublishers: 0,
  chanLastRunAt: 0,
  chanLastSyncAt: 0,
  chanLastDurationMs: 0,
  chanLastError: null,
  chanLastCycleStats: {
    onlineUsers: 0,
    freeChecked: 0,
    botLostDetected: 0,
    restored: 0,
    membersUpdated: 0,
    errors: 0,
  },
};

const mt = { client: null, lib: null };
const W = {
  tracker: { isRunning: false, timer: null },
  chanCheck: { isRunning: false, timer: null },
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const r2 = (n) => Math.round((Number(n) || 0) * 100) / 100;
const esc = (s) => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const stripHtml = (s) => String(s || '')
  .replace(/<[^>]*>/g, '')
  .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&');

function scrub(msg) {
  let m = String((msg && msg.message) || msg || '');
  if (state.botToken) m = m.split(state.botToken).join('<token>');
  return m;
}
function log(level, msg, extra) {
  const line = `[${new Date().toISOString()}] [${level}] ${msg}${extra ? ' ' + scrub(extra) : ''}`;
  (level === 'ERROR' ? console.error : console.log)(line);
}
const dateStr = (ts) => new Intl.DateTimeFormat('en-CA', { timeZone: CFG.TZ }).format(new Date(ts || Date.now()));
const dhakaTimeStr = (ts) => new Intl.DateTimeFormat('en-GB', {
  timeZone: CFG.TZ,
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
}).format(new Date(ts || Date.now()));

function initFirebase() {
  if (!process.env.FIREBASE_SERVICE_ACCOUNT) throw new Error('FIREBASE_SERVICE_ACCOUNT env var is missing');
  if (!process.env.RTDB_URL) throw new Error('RTDB_URL env var is missing');
  let sa;
  try { sa = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT); }
  catch (e) { throw new Error('FIREBASE_SERVICE_ACCOUNT is not valid JSON: ' + e.message); }
  if (sa.private_key) sa.private_key = sa.private_key.replace(/\\n/g, '\n');
  admin.initializeApp({ credential: admin.credential.cert(sa), databaseURL: process.env.RTDB_URL });
}
initFirebase();
const fs = admin.firestore();
const rtdb = admin.database();
const FV = admin.firestore.FieldValue;

rtdb.ref('platform_settings/botToken').on('value', (snap) => {
  const v = snap.val();
  const t = (typeof v === 'string' && v.trim()) || process.env.BOT_TOKEN || '';
  if (t !== state.botToken) {
    state.botToken = t;
    state.botId = null;
    state.botUsername = '';
    log('INFO', t ? 'Bot token loaded/updated' : 'Bot token is empty');
  }
}, (e) => log('ERROR', 'botToken listener failed:', e));

rtdb.ref('platform_settings/publisherRatePer1K').on('value', (snap) => {
  const n = Number(snap.val());
  state.rate = n > 0 ? n : CFG.DEFAULT_RATE_PER_1K;
}, (e) => log('ERROR', 'rate listener failed:', e));

async function genCode(prefix) {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  for (let i = 0; i < 8; i++) {
    let s = '';
    for (let k = 0; k < 6; k++) s += chars[Math.floor(Math.random() * chars.length)];
    const code = `${prefix}-${s}`;
    const tr = await rtdb.ref(`id_registry/${code}`).transaction((cur) => (cur ? undefined : { prefix, createdAt: Date.now() }));
    if (tr.committed) return code;
  }
  throw new Error('Could not allocate unique code');
}

let lastActivityTs = 0;
async function logActivity(title, desc, icon, color) {
  try {
    let ts = Date.now();
    if (ts <= lastActivityTs) ts = lastActivityTs + 1;
    lastActivityTs = ts;
    await rtdb.ref(`network_activities/${ts}`).set({ title, desc, time: 'Just now', icon: icon || 'campaign', color: color || '#2563eb', timestamp: ts });
  } catch (e) { log('WARN', 'activity log failed:', e); }
}

async function notify(uid, title, message, adId) {
  if (!uid) return;
  try {
    const now = Date.now();
    await rtdb.ref(`notifications/${uid}`).push({ title, message, date: dateStr(now), read: false, timestamp: now, ...(adId ? { adId } : {}) });
  } catch (e) { log('WARN', `notify ${uid} failed:`, e); }
}

async function creditPublisherWallet(uid, amount) {
  const res = await rtdb.ref(`publishers/${uid}/wallet`).transaction((w) => {
    w = (w && typeof w === 'object') ? w : {};
    return {
      ...w,
      balance: r2((Number(w.balance) || 0) + amount),
      totalEarnings: r2((Number(w.totalEarnings) || 0) + amount),
      pendingEarnings: Number(w.pendingEarnings) || 0,
      referralEarnings: Number(w.referralEarnings) || 0,
    };
  });
  if (!res.committed) throw new Error(`Wallet transaction not committed for ${uid}`);
  return res.snapshot.val();
}

async function creditAdvertiserWallet(uid, amount) {
  const res = await rtdb.ref(`users/${uid}/wallet`).transaction((w) => {
    w = (w && typeof w === 'object') ? w : {};
    return { ...w, balance: r2((Number(w.balance) || 0) + amount) };
  });
  if (!res.committed) throw new Error(`Advertiser wallet transaction not committed for ${uid}`);
}

async function claimTransition(ref, expected, updates) {
  const exp = Array.isArray(expected) ? expected : [expected];
  return fs.runTransaction(async (tx) => {
    const s = await tx.get(ref);
    if (!s.exists || !exp.includes(s.data().status)) return false;
    tx.update(ref, updates);
    return true;
  });
}

let tgChain = Promise.resolve();
function tgCall(method, params) {
  const run = async () => {
    if (!state.botToken) throw new Error('Bot token not loaded');
    const attempt = async () => {
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), 25000);
      try {
        const res = await fetch(`https://api.telegram.org/bot${state.botToken}/${method}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(params || {}),
          signal: ctl.signal,
        });
        const data = await res.json().catch(() => ({}));
        if (!data.ok) {
          const e = new Error(data.description || `HTTP ${res.status}`);
          e.code = data.error_code || res.status;
          e.retryAfter = data.parameters && data.parameters.retry_after;
          throw e;
        }
        return data.result;
      } finally { clearTimeout(timer); }
    };
    try {
      try { return await attempt(); }
      catch (e) {
        if (e.code === 429 && e.retryAfter) { await sleep((e.retryAfter + 1) * 1000); return await attempt(); }
        throw e;
      }
    } finally { await sleep(CFG.TG_DELAY_MS); }
  };
  const p = tgChain.then(run);
  tgChain = p.catch(() => {});
  return p;
}

function tgCallForm(method, buildFormData) {
  const run = async () => {
    if (!state.botToken) throw new Error('Bot token not loaded');
    const attempt = async () => {
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), 30000);
      try {
        const res = await fetch(`https://api.telegram.org/bot${state.botToken}/${method}`, {
          method: 'POST',
          body: buildFormData(),
          signal: ctl.signal,
        });
        const data = await res.json().catch(() => ({}));
        if (!data.ok) {
          const e = new Error(data.description || `HTTP ${res.status}`);
          e.code = data.error_code || res.status;
          e.retryAfter = data.parameters && data.parameters.retry_after;
          throw e;
        }
        return data.result;
      } finally { clearTimeout(timer); }
    };
    try {
      try { return await attempt(); }
      catch (e) {
        if (e.code === 429 && e.retryAfter) { await sleep((e.retryAfter + 1) * 1000); return await attempt(); }
        throw e;
      }
    } finally { await sleep(CFG.TG_DELAY_MS); }
  };
  const p = tgChain.then(run);
  tgChain = p.catch(() => {});
  return p;
}

async function tgDelete(chatId, messageId) {
  try { await tgCall('deleteMessage', { chat_id: chatId, message_id: messageId }); return { ok: true }; }
  catch (e) {
    if (/message to delete not found|message can't be deleted|MESSAGE_ID_INVALID/i.test(e.message)) return { ok: true, gone: true };
    return { ok: false, error: e };
  }
}

async function tgPin(chatId, messageId) {
  try { await tgCall('pinChatMessage', { chat_id: chatId, message_id: messageId, disable_notification: true }); }
  catch (e) {}
}

function truncateHtml(html, max) {
  html = String(html || '');
  if (html.length <= max) return html;
  const budget = max - 1;
  const stack = [];
  let out = '';
  let i = 0;
  const closers = (st) => st.slice().reverse().map((n) => `</${n}>`).join('');
  while (i < html.length) {
    let chunk;
    let newStack = stack;
    if (html[i] === '<') {
      const end = html.indexOf('>', i);
      if (end === -1) break;
      chunk = html.slice(i, end + 1);
      const m = /^<(\/?)([a-zA-Z][\w-]*)/.exec(chunk);
      if (m) {
        const name = m[2].toLowerCase();
        if (m[1] === '/') { const idx = stack.lastIndexOf(name); newStack = idx >= 0 ? stack.slice(0, idx) : stack; }
        else if (!/\/>$/.test(chunk)) newStack = [...stack, name];
      }
    } else if (html[i] === '&') {
      const m = /^&(#\d+|#x[0-9a-fA-F]+|\w+);/.exec(html.slice(i, i + 12));
      chunk = m ? m[0] : '&';
    } else chunk = html[i];
    if (out.length + chunk.length + closers(newStack).length > budget) break;
    out += chunk;
    if (newStack !== stack) { stack.length = 0; stack.push(...newStack); }
    i += chunk.length;
  }
  return out + '\u2026' + closers(stack);
}

function buildHtmlBody(ad) {
  const parts = [];
  const title = String(ad.title || '').trim();
  const desc = String(ad.desc || '').trim();
  if (title && CFG.INCLUDE_TITLE) parts.push(`<b>${esc(title)}</b>`);
  if (desc) parts.push(ad.parse_mode && String(ad.parse_mode).toUpperCase() !== 'HTML' ? esc(desc) : desc);
  return parts.join('\n\n');
}

function buildReplyMarkup(ad) {
  try {
    if (ad.reply_markup) {
      const rm = typeof ad.reply_markup === 'string' ? JSON.parse(ad.reply_markup) : ad.reply_markup;
      if (rm && Array.isArray(rm.inline_keyboard) && rm.inline_keyboard.length) return rm;
    }
  } catch (_) {}
  if (ad.hasButton && ad.button && ad.button.text && /^(https?:\/\/|tg:\/\/)/i.test(String(ad.button.url || ''))) {
    return { inline_keyboard: [[{ text: String(ad.button.text).slice(0, 60), url: String(ad.button.url) }]] };
  }
  return null;
}

async function sendAd(chatId, ad) {
  const markup = buildReplyMarkup(ad);
  const html = buildHtmlBody(ad) || esc(ad.title || 'Advertisement');
  const banner = String(ad.bannerUrl || '').trim();
  const withFallback = async (method, base, field, text) => {
    try { return await tgCall(method, { ...base, [field]: text, parse_mode: 'HTML' }); }
    catch (e) {
      if (/can't parse entities|unsupported start tag|can't find end|unexpected end tag/i.test(e.message)) {
        return tgCall(method, { ...base, [field]: stripHtml(text) });
      }
      throw e;
    }
  };
  const dataMatch = /^data:image\/([a-zA-Z0-9+.-]+);base64,(.+)$/i.exec(banner);
  if (dataMatch) {
    const extRaw = dataMatch[1].toLowerCase();
    const mime = `image/${extRaw === 'jpg' ? 'jpeg' : extRaw}`;
    const buf = Buffer.from(dataMatch[2], 'base64');
    const capHtml = truncateHtml(html, 1020);
    const makeFd = (useHtml) => {
      const fd = new FormData();
      fd.append('chat_id', String(chatId));
      fd.append('photo', new Blob([buf], { type: mime }), `banner.${extRaw}`);
      fd.append('caption', useHtml ? capHtml : stripHtml(capHtml));
      if (useHtml) fd.append('parse_mode', 'HTML');
      if (markup) fd.append('reply_markup', JSON.stringify(markup));
      return fd;
    };
    try {
      const m = await tgCallForm('sendPhoto', () => makeFd(true));
      return m.message_id;
    } catch (e) {
      if (/can't parse entities|unsupported start tag|can't find end|unexpected end tag/i.test(e.message)) {
        const m = await tgCallForm('sendPhoto', () => makeFd(false));
        return m.message_id;
      }
      if (!/IMAGE_PROCESS_FAILED|PHOTO_|photo/i.test(e.message)) throw e;
      log('WARN', `Base64 banner rejected, falling back to text: ${scrub(e)}`);
    }
  } else if (/^https?:\/\//i.test(banner)) {
    try {
      const m = await withFallback('sendPhoto', { chat_id: chatId, photo: banner, ...(markup ? { reply_markup: markup } : {}) }, 'caption', truncateHtml(html, 1020));
      return m.message_id;
    } catch (e) {
      if (!/wrong file identifier|failed to get HTTP URL content|wrong type of the web page content|IMAGE_PROCESS_FAILED|PHOTO_|photo/i.test(e.message)) throw e;
      log('WARN', `Banner rejected by Telegram, falling back to text: ${scrub(e)}`);
    }
  }
  const m = await withFallback('sendMessage', { chat_id: chatId, ...(markup ? { reply_markup: markup } : {}) }, 'text', truncateHtml(html, 4000));
  return m.message_id;
}

function pubUsername(ch) {
  let u = String((ch && ch.username) || '').trim();
  if (!u || /^-?\d+$/.test(u)) return null;
  u = u.replace(/^https?:\/\/t\.me\//i, '').replace(/^@/, '').split(/[/?]/)[0];
  return /^[A-Za-z][A-Za-z0-9_]{3,31}$/.test(u) ? u : null;
}

const shouldPin = (ch, mode) => (mode === 'Smart AI' ? ch && ch.aiAutoPin === true : ch && ch.selfAutoPin === true);

function normTracking(t, ad) {
  t = t || {}; ad = ad || {};
  const valid = ['days_only', 'views_only', 'daily_views', 'duration_total_views'];
  const mode = valid.includes(t.mode) ? t.mode : (ad.packageType === 'views' ? 'views_only' : 'days_only');
  const hasDaysLimit = typeof t.hasDaysLimit === 'boolean' ? t.hasDaysLimit : mode !== 'views_only';
  let days = Number(t.days) || 0;
  if (!days && mode === 'days_only') days = Number(ad.packageValue) || 1;
  if (!days && hasDaysLimit) days = 1;
  const dailyViews = Number(t.dailyViews) || 0;
  const totalViews = Number(t.totalViews) || (mode === 'views_only' ? Number(ad.packageValue) || 0 : 0);
  return { mode, days, dailyViews, totalViews, hasDaysLimit };
}

function targetViewsOf(tr, bc) {
  if (bc && Number(bc.targetViews) > 0) return Number(bc.targetViews);
  if (tr.totalViews > 0) return tr.totalViews;
  if (tr.dailyViews > 0 && tr.days > 0) return tr.dailyViews * tr.days;
  return 0;
}

function nextRepostOf(bc, tr) {
  if (!tr.hasDaysLimit) return 0;
  return Number(bc.nextRepostAt) || ((Number(bc.lastRepostAt) || Number(bc.timestamp) || Date.now()) + DAY_MS);
}

function computeEarned(bc, tr, total) {
  if (tr.mode === 'days_only') {
    if (total > 0) return r2((total / 1000) * state.rate);
    return r2(Math.max(0, Number(bc.estReward) || 0));
  }
  const target = targetViewsOf(tr, bc);
  const eff = target > 0 ? Math.min(total, target) : total;
  return r2((eff / 1000) * state.rate);
}

function isComplete(bc, tr, total, now) {
  const daysDone = tr.hasDaysLimit && tr.days > 0 && (Number(bc.currentCycleDay) || 1) >= tr.days && now >= nextRepostOf(bc, tr);
  const viewsDone = targetViewsOf(tr, bc) > 0 && total >= targetViewsOf(tr, bc);
  if (tr.mode === 'views_only') return viewsDone;
  if (tr.mode === 'days_only') return daysDone;
  return daysDone || (tr.totalViews > 0 && total >= tr.totalViews);
}

function progressRatio(bc, tr, total, now) {
  const target = targetViewsOf(tr, bc);
  if (target > 0) return total / target;
  if (tr.hasDaysLimit && tr.days > 0) return (now - (Number(bc.timestamp) || now)) / (tr.days * DAY_MS);
  return 0;
}

function parseCount(str) {
  const s = String(str || '').trim().replace(/[,\s]/g, '');
  const m = /^([\d.]+)([KkMm])?$/.exec(s);
  if (!m) return null;
  let n = parseFloat(m[1]);
  if (!Number.isFinite(n)) return null;
  if (m[2]) n *= /k/i.test(m[2]) ? 1e3 : 1e6;
  return Math.round(n);
}

async function fetchEmbed(username, msgId) {
  const url = `https://t.me/${encodeURIComponent(username)}/${msgId}?embed=1`;
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), 15000);
  try {
    const res = await fetch(url, { headers: { 'User-Agent': CFG.UA, Accept: 'text/html', 'Accept-Language': 'en' }, signal: ctl.signal, redirect: 'follow' });
    if (!res.ok) return { status: 'unknown' };
    const html = await res.text();
    if (/class="[^"]*tgme_widget_message_error|Post not found/i.test(html)) return { status: 'deleted' };
    const m = /class="tgme_widget_message_views">([^<]*)</i.exec(html);
    if (m) { const v = parseCount(m[1]); if (v !== null) return { status: 'ok', views: v }; }
    if (/tgme_widget_message_text|tgme_widget_message_photo|tgme_widget_message_bubble|tgme_widget_message_footer/.test(html)) return { status: 'ok', views: 0 };
    return { status: 'unknown' };
  } catch (_) { return { status: 'unknown' }; }
  finally { clearTimeout(timer); }
}

async function initMtproto() {
  const { TG_API_ID, TG_API_HASH, TG_SESSION_STRING } = process.env;
  state.mtConfigured = Boolean(TG_API_ID && TG_API_HASH && TG_SESSION_STRING);
  if (!state.mtConfigured) { log('INFO', 'MTProto not configured (private-channel views disabled)'); return; }
  try {
    const lib = require('telegram');
    const { StringSession } = require('telegram/sessions');
    const client = new lib.TelegramClient(new StringSession(TG_SESSION_STRING), Number(TG_API_ID), TG_API_HASH, { connectionRetries: 5 });
    await client.connect();
    if (!(await client.checkAuthorization())) throw new Error('MTProto session is not authorized');
    await client.getDialogs({ limit: 500 });
    mt.client = client; mt.lib = lib; state.mtActive = true; state.mtError = null;
    log('INFO', 'MTProto active');
  } catch (e) {
    state.mtActive = false;
    state.mtError = scrub(e);
    log('ERROR', 'MTProto init failed (continuing without it):', e);
  }
}

async function mtProbe(chatId, msgId, isChannel) {
  const { Api } = mt.lib;
  const key = Number(chatId);
  let msgs;
  try { msgs = await mt.client.getMessages(key, { ids: [msgId] }); }
  catch (e) { await mt.client.getDialogs({ limit: 500 }).catch(() => {}); msgs = await mt.client.getMessages(key, { ids: [msgId] }); }
  const m = msgs && msgs[0];
  if (!m || m instanceof Api.MessageEmpty) return { exists: false, views: isChannel ? 0 : null };
  let views = typeof m.views === 'number' ? m.views : null;
  if (isChannel) {
    try {
      const peer = await mt.client.getInputEntity(key);
      const r = await mt.client.invoke(new Api.messages.GetMessagesViews({ peer, id: [msgId], increment: false }));
      const v = r && r.views && r.views[0] && r.views[0].views;
      if (typeof v === 'number') views = v;
    } catch (_) {}
  }
  return { exists: true, views };
}

async function forwardProbe(chatId, msgId) {
  if (!CFG.LOG_CHAT_ID) return { exists: null, views: null };
  try {
    const fwd = await tgCall('forwardMessage', { chat_id: CFG.LOG_CHAT_ID, from_chat_id: chatId, message_id: msgId, disable_notification: true });
    if (fwd && fwd.message_id) await tgDelete(CFG.LOG_CHAT_ID, fwd.message_id);
    return { exists: true, views: null };
  } catch (e) {
    if (/message to forward not found|MESSAGE_ID_INVALID/i.test(e.message)) return { exists: false, views: null };
    return { exists: null, views: null };
  }
}

async function probeOnce(bc, ch) {
  const isChannel = ch.type !== 'Group';
  const user = pubUsername(ch);
  if (isChannel && user) {
    const r = await fetchEmbed(user, bc.telegramMessageId);
    if (r.status === 'deleted') return { exists: false, views: null };
    if (r.status === 'ok') return { exists: true, views: r.views };
    return { exists: null, views: null };
  }
  if (state.mtActive) {
    try { return await mtProbe(bc.chatId, bc.telegramMessageId, isChannel); }
    catch (e) { log('WARN', `MTProto probe failed for ${bc.id}:`, e); return { exists: null, views: null }; }
  }
  return forwardProbe(bc.chatId, bc.telegramMessageId);
}

async function probePost(bc, ch) {
  let r = await probeOnce(bc, ch);
  if (r.exists === false) {
    await sleep(2500);
    const r2c = await probeOnce(bc, ch);
    if (r2c.exists !== false) r = r2c;
  }
  return r;
}

function botLostError(e) {
  return /not enough rights|have no rights|chat not found|bot was kicked|not a member|CHAT_WRITE_FORBIDDEN|bot is not a member|CHAT_ADMIN_REQUIRED|PEER_ID_INVALID|forbidden/i.test(String(e && e.message ? e.message : e)) || (e && e.code === 403);
}

async function markBotLost(chatId, channelDocId, ch, publisherId, name, reason) {
  try {
    if (channelDocId) await fs.collection('channels').doc(channelDocId).update({ botHasAdmin: false });
    if (chatId) await rtdb.ref(`channel_registry/${chatId}`).update({ botHasAdmin: false });
  } catch (e) { log('WARN', 'markBotLost write failed:', e); }
  if (!ch || ch.botHasAdmin !== false) {
    await notify(
      publisherId,
      'Bot Admin Access Removed',
      `Administrator access for the bot was removed in "${name || chatId}". ${reason || 'Please re-add the bot as an administrator with Post and Delete permissions to continue receiving ads.'}`
    );
  }
}

function makeCtx() {
  const chCache = new Map();
  const adCache = new Map();
  return {
    async getChannel(id) {
      if (!id) return null;
      if (!chCache.has(id)) { const s = await fs.collection('channels').doc(id).get(); chCache.set(id, s.exists ? { id: s.id, ...s.data() } : null); }
      return chCache.get(id);
    },
    async getAd(id) {
      if (!id) return null;
      if (!adCache.has(id)) { const s = await fs.collection('ads').doc(id).get(); adCache.set(id, s.exists ? { id: s.id, ...s.data() } : null); }
      return adCache.get(id);
    },
  };
}

async function ensureBotIdentity() {
  if (state.botId) return state.botId;
  const me = await tgCall('getMe', {});
  state.botId = me.id;
  state.botUsername = me.username || '';
  return state.botId;
}

async function checkChatBotAdmin(chatId, ch, duringCampaign) {
  const key = String(chatId);
  try {
    const botId = await ensureBotIdentity();
    const m = await tgCall('getChatMember', { chat_id: chatId, user_id: botId });
    if (!m || !['administrator', 'creator'].includes(m.status)) {
      return {
        ok: false,
        reason: duringCampaign
          ? 'The bot was removed from administrator rights during an active campaign.'
          : 'The bot was removed from administrator rights.',
      };
    }
    if (m.status === 'administrator') {
      const isGroup = ch && ch.type === 'Group';
      if (!isGroup && (m.can_post_messages === false || m.can_delete_messages === false)) {
        return {
          ok: false,
          reason: duringCampaign
            ? 'Required channel administrator permissions (Post or Delete Messages) were revoked for the bot during an active campaign.'
            : 'Required channel administrator permissions (Post or Delete Messages) are disabled for the bot.',
        };
      }
      if (isGroup && m.can_delete_messages === false) {
        return {
          ok: false,
          reason: duringCampaign
            ? 'Required group administrator permission (Delete Messages) was revoked for the bot during an active campaign.'
            : 'Required group administrator permission (Delete Messages) is disabled for the bot.',
        };
      }
    }
    return { ok: true };
  } catch (e) {
    if (botLostError(e)) {
      return {
        ok: false,
        reason: duringCampaign
          ? 'The bot was kicked or removed from the channel/group during an active campaign.'
          : 'The bot was kicked or removed from the channel/group.',
      };
    }
    log('WARN', `Admin check skipped for ${key}:`, e);
    return { ok: true, transientError: true };
  }
}

async function failBroadcast(bc, ad, total, now, customReason) {
  const reason = customReason || 'The sponsored post was deleted early by the publisher before campaign completion.';
  const bcRef = fs.collection('broadcast_orders').doc(bc.id);
  const claimed = await claimTransition(bcRef, 'Broadcasting', {
    status: 'Failed',
    failReason: reason,
    postDeleted: true,
    deletedAt: now,
    deliveredViews: total,
    estReward: 0,
    rewardCredited: false,
  });
  if (!claimed) return false;

  log('WARN', `Campaign failed: order=${bc.id} (${bc.adCode || 'N/A'}) reason="${reason}"`);
  await notify(
    bc.publisherId,
    'Campaign Policy Violation',
    `Your campaign "${bc.title || bc.adCode}" was terminated: ${reason} No reward was credited.`,
    bc.adId
  );
  await logActivity(
    'Campaign Terminated',
    `${bc.title || bc.adCode} was terminated (${reason})`,
    'warning',
    '#ef4444'
  );

  if (!ad) return true;

  const tr = normTracking(bc.tracking || ad.tracking, ad);
  const ratio = progressRatio(bc, tr, total, now);
  const adRef = fs.collection('ads').doc(ad.id);

  if (ratio < 0.2 && (ad.retryCount || 0) < 1) {
    const ok = await claimTransition(adRef, 'ACTIVE', {
      status: 'PROCESSING',
      retryCount: 1,
      deliveredCount: 0,
      failReason: reason,
      assignedPublisherId: FV.delete(),
      assignedPublisherName: FV.delete(),
      assignedChannelId: FV.delete(),
      telegramMessageId: FV.delete(),
      publishedAt: FV.delete(),
    });
    if (ok) {
      await notify(
        ad.userId,
        'Campaign Reassigned',
        `Your campaign "${ad.title || ad.adCode}" was interrupted (${reason}) and has been returned to the queue for another publisher.`,
        ad.id
      );
    }
    return true;
  }

  const ok = await claimTransition(adRef, 'ACTIVE', {
    status: 'FAILED',
    deliveredCount: total,
    failReason: reason,
    failedAt: now,
  });
  if (!ok) return true;

  const amount = r2(ad.amount);
  if (!ad.isFreeReferralAd && amount > 0) {
    let credited = false;
    for (let i = 0; i < 3 && !credited; i++) {
      try { await creditAdvertiserWallet(ad.userId, amount); credited = true; }
      catch (e) { log('WARN', `Refund attempt ${i + 1} failed for ${ad.id}:`, e); await sleep(1000 * (i + 1)); }
    }
    if (credited) {
      try {
        const trxCode = await genCode('TRX');
        await fs.collection('transactions').doc(`refund_${ad.id}`).set({
          userId: ad.userId,
          advertiserId: ad.advertiserId || '',
          userName: ad.userName || '',
          type: 'Ad Refund',
          gateway: 'Wallet Credit',
          amount,
          trxCode,
          referenceHash: ad.adCode || '',
          status: 'Completed',
          date: dateStr(now),
          timestamp: now,
        });
      } catch (e) { log('ERROR', `Refund ledger write failed for ${ad.id}:`, e); }
      await notify(
        ad.userId,
        'Campaign Failed - Refunded',
        `Your campaign "${ad.title || ad.adCode}" could not be completed (${reason}). $${amount.toFixed(2)} has been refunded to your wallet.`,
        ad.id
      );
    } else {
      log('ERROR', `REFUND NOT CREDITED for ad ${ad.id} (${amount} USD) - manual action required`);
    }
  } else {
    await notify(
      ad.userId,
      'Campaign Failed',
      `Your campaign "${ad.title || ad.adCode}" could not be completed (${reason}).`,
      ad.id
    );
  }
  return true;
}

async function completeBroadcast(bc, ad, tr, total, now, alreadyDeleted) {
  const pubId = bc.publisherId;
  if (!pubId) { log('ERROR', `Order ${bc.id} has no publisherId, cannot complete`); return; }
  const reward = computeEarned(bc, tr, total);
  let finalReward = 0;
  let ours = false;

  if (reward > 0) {
    const markerRef = rtdb.ref(`publishers/${pubId}/credited_broadcasts/${bc.id}`);
    const tr1 = await markerRef.transaction((cur) => (cur ? undefined : { credited: true, amount: reward, timestamp: now, by: 'cloud-worker' }));
    const marker = tr1.snapshot.val() || {};
    if (tr1.committed) {
      try { await creditPublisherWallet(pubId, reward); ours = true; finalReward = reward; }
      catch (e) { await markerRef.remove().catch(() => {}); throw e; }
    } else {
      finalReward = Number(marker.amount) || 0;
      ours = marker.by === 'cloud-worker';
    }
  }

  const b = fs.batch();
  b.update(fs.collection('broadcast_orders').doc(bc.id), {
    status: 'Completed',
    rewardCredited: true,
    creditedAt: now,
    completedAt: now,
    deliveredViews: total,
    ...(finalReward > 0 ? { estReward: finalReward } : {}),
  });
  if (ad) b.update(fs.collection('ads').doc(ad.id), { status: 'COMPLETED', deliveredCount: total, completedAt: now });
  if (bc.channelId) {
    const chRef = fs.collection('channels').doc(bc.channelId);
    if ((await chRef.get()).exists) b.update(chRef, { viewsCount: FV.increment(total), ...(ours ? { totalEarnings: FV.increment(finalReward) } : {}) });
  }
  await b.commit();
  log('INFO', `Completed order ${bc.id} (${bc.adCode}) views=${total} reward=${finalReward}`);

  try {
    const chSnap = bc.channelId ? await fs.collection('channels').doc(bc.channelId).get() : null;
    const chData = chSnap && chSnap.exists ? chSnap.data() : null;
    if (alreadyDeleted) {
      await fs.collection('broadcast_orders').doc(bc.id).update({ postDeleted: true, deletedAt: now });
    } else if (chData && chData.autoDelete === true && !bc.postDeleted) {
      const d = await tgDelete(bc.chatId, bc.telegramMessageId);
      if (d.ok) await fs.collection('broadcast_orders').doc(bc.id).update({ postDeleted: true, deletedAt: Date.now() });
      else log('WARN', `Auto-delete failed for ${bc.id}:`, d.error);
    }
  } catch (e) { log('WARN', `Auto-delete step failed for ${bc.id}:`, e); }

  if (ad) {
    await notify(
      ad.userId,
      'Campaign Completed',
      `Your campaign "${ad.title || ad.adCode}" finished successfully with ${total.toLocaleString('en-US')} verified views.`,
      ad.id
    );
  }
  await notify(
    pubId,
    'Reward Credited',
    `৳${finalReward.toFixed(2)} has been credited to your balance for completing "${bc.title || bc.adCode}".`,
    bc.adId
  );
  await logActivity('Campaign Completed', `${bc.title || bc.adCode} delivered ${total.toLocaleString('en-US')} views`, 'check_circle', '#10b981');
}

async function repostCycle(bc, ad, ch, tr, msgViews, now, total) {
  if (!ad) { log('WARN', `Cannot repost order ${bc.id}: ad ${bc.adId} missing`); return false; }
  const bcRef = fs.collection('broadcast_orders').doc(bc.id);
  const newOffset = (Number(bc.cycleViewsOffset) || 0) + msgViews;
  const nextDay = (Number(bc.currentCycleDay) || 1) + 1;

  let newMsgId;
  try {
    newMsgId = await sendAd(bc.chatId, ad);
  } catch (e) {
    if (botLostError(e)) {
      const reason = 'The bot could not repost the multi-day campaign because administrator rights were revoked.';
      await markBotLost(String(bc.chatId), bc.channelId, ch, bc.publisherId, bc.channelName, reason);
      await failBroadcast(bc, ad, total, now, reason);
      return false;
    }
    throw e;
  }

  try {
    await bcRef.update({ telegramMessageId: newMsgId, currentCycleDay: nextDay, cycleViewsOffset: newOffset, lastRepostAt: now, nextRepostAt: now + DAY_MS });
  } catch (e) {
    await tgDelete(bc.chatId, newMsgId);
    throw e;
  }
  await tgDelete(bc.chatId, bc.telegramMessageId);
  if (shouldPin(ch, bc.modeUsed)) await tgPin(bc.chatId, newMsgId);
  await fs.collection('ads').doc(ad.id).update({ telegramMessageId: newMsgId }).catch(() => {});
  await notify(
    bc.publisherId,
    'Ad Reposted',
    `Day ${nextDay} of ${tr.days} for "${bc.title || bc.adCode}" has been reposted automatically.`,
    bc.adId
  );
  log('INFO', `Reposted order ${bc.id} day ${nextDay}/${tr.days}`);
  return true;
}

async function processBroadcast(doc, ctx, stats) {
  const bc = { id: doc.id, ...doc.data() };
  if (bc.status !== 'Broadcasting') return;
  if (!bc.chatId || !bc.telegramMessageId) {
    log('WARN', `Order ${bc.id} missing chatId/telegramMessageId`);
    return;
  }

  stats.checked++;
  const now = Date.now();
  const chDoc = await ctx.getChannel(bc.channelId);
  const ch = chDoc || { type: 'Channel', username: '', chatId: bc.chatId };
  const ad = await ctx.getAd(bc.adId);
  const tr = normTracking(bc.tracking || (ad && ad.tracking), ad || bc);

  const adminCheck = await checkChatBotAdmin(bc.chatId, chDoc, true);
  if (!adminCheck.ok) {
    stats.botLostDetected++;
    await markBotLost(String(bc.chatId), bc.channelId, chDoc, bc.publisherId, bc.channelName, adminCheck.reason);
    const failed = await failBroadcast(bc, ad, Number(bc.deliveredViews) || 0, now, adminCheck.reason);
    if (failed) stats.failed++;
    return;
  }

  const probe = await probePost(bc, ch);
  const offset = Number(bc.cycleViewsOffset) || 0;
  const prevMsgViews = Math.max(0, (Number(bc.deliveredViews) || 0) - offset);
  let msgViews = prevMsgViews;
  if (probe.exists !== false && typeof probe.views === 'number') msgViews = Math.max(prevMsgViews, probe.views);
  const total = offset + msgViews;

  if (probe.exists === false) {
    if (isComplete(bc, tr, total, now)) {
      await completeBroadcast(bc, ad, tr, total, now, true);
      stats.completed++;
      return;
    }
    const failed = await failBroadcast(
      bc,
      ad,
      total,
      now,
      'The sponsored post was deleted early by the publisher before campaign completion.'
    );
    if (failed) stats.failed++;
    return;
  }

  const earned = computeEarned(bc, tr, total);
  if ((Number(bc.deliveredViews) || 0) !== total || r2(bc.estReward) !== earned) {
    const b = fs.batch();
    b.update(fs.collection('broadcast_orders').doc(bc.id), { deliveredViews: total, estReward: earned });
    if (ad && (Number(ad.deliveredCount) || 0) !== total) b.update(fs.collection('ads').doc(ad.id), { deliveredCount: total });
    await b.commit();
    bc.deliveredViews = total;
    bc.estReward = earned;
    if (ad) ad.deliveredCount = total;
    stats.updated++;
  }

  if (isComplete(bc, tr, total, now)) {
    await completeBroadcast(bc, ad, tr, total, now, false);
    stats.completed++;
    return;
  }

  if (tr.hasDaysLimit && (Number(bc.currentCycleDay) || 1) < tr.days && now >= nextRepostOf(bc, tr)) {
    const okRepost = await repostCycle(bc, ad, chDoc, tr, msgViews, now, total);
    if (okRepost) stats.reposted++;
    else stats.failed++;
  }
}

async function runTracker() {
  if (W.tracker.isRunning) return;
  W.tracker.isRunning = true;
  const startedAt = Date.now();
  state.lastRunAt = startedAt;
  const stats = {
    checked: 0,
    updated: 0,
    completed: 0,
    failed: 0,
    botLostDetected: 0,
    reposted: 0,
    errors: 0,
  };
  try {
    if (!state.botToken) {
      state.lastError = 'Bot token is not loaded in RTDB or environment variables.';
      log('WARN', 'Tracker skipped: bot token not loaded');
      return;
    }
    const snap = await fs.collection('broadcast_orders').where('status', '==', 'Broadcasting').get();
    state.activeBroadcasts = snap.size;
    const ctx = makeCtx();
    for (const doc of snap.docs) {
      try {
        await processBroadcast(doc, ctx, stats);
      } catch (e) {
        stats.errors++;
        state.lastError = scrub(e);
        log('ERROR', `Tracker failed for order ${doc.id}:`, e);
      }
      await sleep(300);
    }
    state.lastSyncAt = Date.now();
    if (stats.errors === 0) state.lastError = null;
    state.lastCycleStats = stats;
  } catch (e) {
    stats.errors++;
    state.lastError = scrub(e);
    state.lastCycleStats = stats;
    log('ERROR', 'Tracker cycle failed:', e);
  } finally {
    state.lastDurationMs = Date.now() - startedAt;
    W.tracker.isRunning = false;
  }
}

async function runOnlineChannelMonitor() {
  if (W.chanCheck.isRunning) return;
  W.chanCheck.isRunning = true;
  const startedAt = Date.now();
  state.chanLastRunAt = startedAt;
  const stats = {
    onlineUsers: 0,
    freeChecked: 0,
    botLostDetected: 0,
    restored: 0,
    membersUpdated: 0,
    errors: 0,
  };

  try {
    if (!state.botToken) {
      state.chanLastError = 'Bot token is not loaded in RTDB or environment variables.';
      return;
    }

    const pubsSnap = await rtdb.ref('publishers_list').once('value');
    const pubsVal = pubsSnap.val() || {};
    const now = Date.now();
    const onlinePubIds = Object.keys(pubsVal).filter((uid) => {
      const lastAct = Number((pubsVal[uid] && pubsVal[uid].lastActive) || 0);
      return lastAct > 0 && (now - lastAct) <= CFG.ONLINE_WINDOW_MS;
    });

    state.onlinePublishers = onlinePubIds.length;
    stats.onlineUsers = onlinePubIds.length;

    if (onlinePubIds.length === 0) {
      state.chanLastSyncAt = Date.now();
      state.chanLastError = null;
      state.chanLastCycleStats = stats;
      return;
    }

    const activeSnap = await fs.collection('broadcast_orders').where('status', '==', 'Broadcasting').get();
    const busyIds = new Set();
    const busyChats = new Set();
    activeSnap.forEach((d) => {
      const b = d.data();
      if (b.channelId) busyIds.add(b.channelId);
      if (b.chatId) busyChats.add(String(b.chatId));
    });

    const onlineChannels = [];
    for (let i = 0; i < onlinePubIds.length; i += 10) {
      const chunk = onlinePubIds.slice(i, i + 10);
      const chSnap = await fs.collection('channels').where('publisherId', 'in', chunk).get();
      chSnap.forEach((docSnap) => {
        const ch = { id: docSnap.id, ...docSnap.data() };
        if ((ch.status || 'Connected') !== 'Connected') return;
        if (!ch.chatId) return;
        if (busyIds.has(ch.id) || busyChats.has(String(ch.chatId))) return;
        onlineChannels.push(ch);
      });
    }

    for (const ch of onlineChannels) {
      try {
        stats.freeChecked++;
        const res = await checkChatBotAdmin(ch.chatId, ch, false);
        if (res.transientError) continue;

        if (!res.ok) {
          if (ch.botHasAdmin !== false) stats.botLostDetected++;
          await markBotLost(String(ch.chatId), ch.id, ch, ch.publisherId, ch.name, res.reason);
        } else {
          const updates = {};
          if (ch.botHasAdmin === false) updates.botHasAdmin = true;

          try {
            const cnt = await tgCall('getChatMemberCount', { chat_id: ch.chatId });
            if (typeof cnt === 'number' && cnt !== Number(ch.membersCount || 0)) {
              updates.membersCount = cnt;
              stats.membersUpdated++;
            }
          } catch (_) {}

          if (Object.keys(updates).length > 0) {
            await fs.collection('channels').doc(ch.id).update(updates);
          }

          if (ch.botHasAdmin === false) {
            stats.restored++;
            await rtdb.ref(`channel_registry/${ch.chatId}`).update({ botHasAdmin: true }).catch(() => {});
            await notify(
              ch.publisherId,
              'Bot Admin Access Restored',
              `Administrator access for the bot has been verified in "${ch.name || ch.chatId}". Your property is active again.`
            );
          }
        }
      } catch (e) {
        stats.errors++;
        state.chanLastError = scrub(e);
        log('WARN', `Free channel check failed for ${ch.id}:`, e);
      }
      await sleep(250);
    }

    state.chanLastSyncAt = Date.now();
    if (stats.errors === 0) state.chanLastError = null;
    state.chanLastCycleStats = stats;
  } catch (e) {
    stats.errors++;
    state.chanLastError = scrub(e);
    state.chanLastCycleStats = stats;
    log('ERROR', 'Online channel monitor cycle failed:', e);
  } finally {
    state.chanLastDurationMs = Date.now() - startedAt;
    W.chanCheck.isRunning = false;
  }
}

const app = express();
app.disable('x-powered-by');

app.get(['/', '/health'], (req, res) => {
  res.status(200).json({
    ok: true,
    mode: 'TRACKER_ONLY',
    uptimeSeconds: Math.round(process.uptime()),
    activeBroadcasts: state.activeBroadcasts,
    onlinePublishers: state.onlinePublishers,
    botTokenLoaded: !!state.botToken,
    mtprotoActive: state.mtActive,
    lastSyncAt: state.lastSyncAt ? new Date(state.lastSyncAt).toISOString() : null,
  });
});

app.get('/check-api', async (req, res) => {
  const problems = [];
  let firestoreOk = false;
  let firestoreError = null;
  let rtdbOk = false;
  let rtdbError = null;
  let botApiOk = false;
  let botApiError = null;

  try {
    const snap = await Promise.race([
      fs.collection('broadcast_orders').where('status', '==', 'Broadcasting').limit(1).get(),
      new Promise((_, rej) => setTimeout(() => rej(new Error('Firestore check timed out')), 7000)),
    ]);
    firestoreOk = Boolean(snap);
  } catch (e) {
    firestoreError = scrub(e);
    problems.push(`Firestore error: ${firestoreError}`);
  }

  try {
    await Promise.race([
      rtdb.ref('platform_settings/publisherRatePer1K').once('value'),
      new Promise((_, rej) => setTimeout(() => rej(new Error('RTDB check timed out')), 7000)),
    ]);
    rtdbOk = true;
  } catch (e) {
    rtdbError = scrub(e);
    problems.push(`Realtime Database error: ${rtdbError}`);
  }

  if (!state.botToken) {
    botApiError = 'Bot token is not configured in RTDB or BOT_TOKEN environment variable.';
    problems.push(botApiError);
  } else {
    try {
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), 7000);
      try {
        const tgRes = await fetch(`https://api.telegram.org/bot${state.botToken}/getMe`, { signal: ctl.signal });
        const tgJson = await tgRes.json().catch(() => ({}));
        if (tgJson && tgJson.ok && tgJson.result) {
          botApiOk = true;
          state.botId = tgJson.result.id;
          state.botUsername = tgJson.result.username || '';
        } else {
          botApiError = (tgJson && tgJson.description) || `Telegram API returned HTTP ${tgRes.status}`;
          problems.push(`Telegram Bot API error: ${botApiError}`);
        }
      } finally {
        clearTimeout(timer);
      }
    } catch (e) {
      botApiError = scrub(e);
      problems.push(`Telegram Bot API unreachable: ${botApiError}`);
    }
  }

  if (state.mtConfigured && !state.mtActive) {
    problems.push(`MTProto is configured but inactive: ${state.mtError || 'Unknown connection error'}`);
  }

  const now = Date.now();
  const trackerStale = state.lastRunAt > 0 && (now - state.lastRunAt) > (CFG.TRACK_INTERVAL_MS * 3) && !W.tracker.isRunning;
  if (trackerStale) {
    problems.push(`Tracker loop appears delayed (last run was ${Math.round((now - state.lastRunAt) / 1000)}s ago).`);
  }
  if (state.lastError) {
    problems.push(`Last tracker error: ${state.lastError}`);
  }

  const chanStale = state.chanLastRunAt > 0 && (now - state.chanLastRunAt) > (CFG.CHANNEL_CHECK_INTERVAL_MS * 3) && !W.chanCheck.isRunning;
  if (chanStale) {
    problems.push(`Channel monitor loop appears delayed (last run was ${Math.round((now - state.chanLastRunAt) / 1000)}s ago).`);
  }
  if (state.chanLastError) {
    problems.push(`Last channel monitor error: ${state.chanLastError}`);
  }

  const allOk = problems.length === 0;
  res.status(allOk ? 200 : 503).json({
    ok: allOk,
    status: allOk ? 'HEALTHY' : 'ISSUE_DETECTED',
    message: allOk
      ? 'All systems are live and operating normally.'
      : `Detected ${problems.length} issue(s) requiring attention.`,
    mode: 'TRACKER_ONLY',
    autoPublishEnabled: false,
    serverTimeUtc: new Date(now).toISOString(),
    serverTimeDhaka: dhakaTimeStr(now),
    uptimeSeconds: Math.round(process.uptime()),
    checks: {
      firebase: {
        ok: firestoreOk && rtdbOk,
        firestoreOk,
        firestoreError,
        rtdbOk,
        rtdbError,
      },
      telegramBot: {
        ok: botApiOk,
        tokenLoaded: !!state.botToken,
        botId: state.botId,
        botUsername: state.botUsername ? `@${state.botUsername}` : null,
        error: botApiError,
      },
      mtproto: {
        configured: state.mtConfigured,
        active: state.mtActive,
        error: state.mtError,
      },
      trackerWorker: {
        runningNow: W.tracker.isRunning,
        intervalSeconds: Math.round(CFG.TRACK_INTERVAL_MS / 1000),
        adminCheckIntervalSeconds: Math.round(CFG.TRACK_INTERVAL_MS / 1000),
        activeBroadcasts: state.activeBroadcasts,
        lastRunAt: state.lastRunAt ? new Date(state.lastRunAt).toISOString() : null,
        lastSyncAt: state.lastSyncAt ? new Date(state.lastSyncAt).toISOString() : null,
        lastDurationMs: state.lastDurationMs,
        lastCycleStats: state.lastCycleStats,
        lastError: state.lastError,
      },
      channelMonitorWorker: {
        runningNow: W.chanCheck.isRunning,
        intervalSeconds: Math.round(CFG.CHANNEL_CHECK_INTERVAL_MS / 1000),
        onlineWindowSeconds: Math.round(CFG.ONLINE_WINDOW_MS / 1000),
        onlinePublishers: state.onlinePublishers,
        lastRunAt: state.chanLastRunAt ? new Date(state.chanLastRunAt).toISOString() : null,
        lastSyncAt: state.chanLastSyncAt ? new Date(state.chanLastSyncAt).toISOString() : null,
        lastDurationMs: state.chanLastDurationMs,
        lastCycleStats: state.chanLastCycleStats,
        lastError: state.chanLastError,
      },
      config: {
        ratePer1KBDT: state.rate,
        logChatConfigured: !!CFG.LOG_CHAT_ID,
      },
    },
    problems,
  });
});

const server = app.listen(CFG.PORT, '0.0.0.0', () => log('INFO', `HTTP server listening on :${CFG.PORT}`));

(async () => {
  await initMtproto();
  W.tracker.timer = setInterval(runTracker, CFG.TRACK_INTERVAL_MS);
  W.chanCheck.timer = setInterval(runOnlineChannelMonitor, CFG.CHANNEL_CHECK_INTERVAL_MS);
  setTimeout(runTracker, 10000);
  setTimeout(runOnlineChannelMonitor, 18000);
  log('INFO', 'Tracker (90s) and online channel monitor (120s) scheduled');
})();

async function shutdown(sig) {
  log('INFO', `${sig} received, shutting down`);
  clearInterval(W.tracker.timer);
  clearInterval(W.chanCheck.timer);
  const force = setTimeout(() => process.exit(0), 10000);
  try { if (mt.client) await mt.client.disconnect(); } catch (_) {}
  server.close(() => { clearTimeout(force); process.exit(0); });
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('unhandledRejection', (e) => log('ERROR', 'unhandledRejection:', e));
process.on('uncaughtException', (e) => log('ERROR', 'uncaughtException:', e));
