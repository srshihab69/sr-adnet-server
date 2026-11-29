'use strict';
try { require('dotenv').config(); } catch (_) {}

const express = require('express');
const admin = require('firebase-admin');

const DAY_MS = 86400000;
const CFG = {
  PORT: Number(process.env.PORT) || 3000,
  TG_DELAY_MS: Math.min(500, Math.max(300, Number(process.env.TG_DELAY_MS) || 400)),
  AI_INTERVAL_MS: 60 * 1000,
  TRACK_INTERVAL_MS: 90 * 1000,
  ADMIN_CHECK_MS: Number(process.env.BOT_ADMIN_CHECK_MS) || 30 * 60 * 1000,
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
  rate: CFG.DEFAULT_RATE_PER_1K,
  mtActive: false,
  activeBroadcasts: 0,
  lastSyncAt: 0,
  adminCheckAt: new Map(),
};
const mt = { client: null, lib: null };
const W = {
  ai: { isRunning: false, timer: null },
  tracker: { isRunning: false, timer: null },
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
function dhakaHour(ts) {
  const h = parseInt(new Intl.DateTimeFormat('en-GB', { timeZone: CFG.TZ, hour: '2-digit', hourCycle: 'h23' }).format(new Date(ts || Date.now())), 10);
  return Number.isFinite(h) ? h % 24 : 0;
}
const shuffle = (a) => { for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const escRe = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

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
    log('INFO', t ? 'Bot token loaded/updated' : 'Bot token is empty (set RTDB platform_settings/botToken or BOT_TOKEN)');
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
  if (!res.committed) throw new Error(`wallet transaction not committed for ${uid}`);
  return res.snapshot.val();
}
async function creditAdvertiserWallet(uid, amount) {
  const res = await rtdb.ref(`users/${uid}/wallet`).transaction((w) => {
    w = (w && typeof w === 'object') ? w : {};
    return { ...w, balance: r2((Number(w.balance) || 0) + amount) };
  });
  if (!res.committed) throw new Error(`advertiser wallet transaction not committed for ${uid}`);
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
function chatTarget(ch) {
  const id = String((ch && ch.chatId) || '').trim();
  if (id) return id;
  const u = pubUsername(ch);
  return u ? `@${u}` : null;
}
function platformMatches(platform, type) {
  const p = String(platform || '').toUpperCase();
  if (p.includes('&') || (p.includes('CHANNEL') && p.includes('GROUP'))) return true;
  if (p.includes('GROUP')) return type === 'Group';
  if (p.includes('CHANNEL')) return type === 'Channel';
  return type === 'Channel';
}
function viewEligible(ch) {
  if (ch.type !== 'Channel') return false;
  return !!pubUsername(ch) || state.mtActive;
}
const NICHES = {
  'Tech & Crypto': ['tech', 'crypto', 'bitcoin', 'btc', 'eth', 'blockchain', 'nft', 'token', 'airdrop', 'web3', 'trading', 'binance', 'defi', 'wallet', 'software', 'coding', 'developer', 'ai', 'vpn', 'hosting', 'gadget', 'bot', 'earn'],
  'Apps & Games': ['app', 'apps', 'game', 'games', 'gaming', 'apk', 'android', 'ios', 'download', 'install', 'mod', 'pubg', 'free fire', 'ludo', 'esports', 'mobile', 'play store'],
  'Offers & Shopping': ['offer', 'discount', 'sale', 'shop', 'shopping', 'deal', 'coupon', 'promo', 'cashback', 'buy', 'order', 'price', 'delivery', 'store', 'voucher', 'daraz', 'off', 'bundle'],
};
function nicheMatches(ch, ad) {
  const niche = ch.aiNiche || 'All Safe Ads';
  const kws = NICHES[niche];
  if (!kws) return true;
  const text = `${ad.title || ''} ${stripHtml(ad.desc || '')}`.toLowerCase();
  return kws.some((k) => new RegExp(`\\b${escRe(k)}`, 'i').test(text));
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
  if (!(TG_API_ID && TG_API_HASH && TG_SESSION_STRING)) { log('INFO', 'MTProto not configured (private-channel views disabled)'); return; }
  try {
    const lib = require('telegram');
    const { StringSession } = require('telegram/sessions');
    const client = new lib.TelegramClient(new StringSession(TG_SESSION_STRING), Number(TG_API_ID), TG_API_HASH, { connectionRetries: 5 });
    await client.connect();
    if (!(await client.checkAuthorization())) throw new Error('session is not authorised');
    await client.getDialogs({ limit: 500 });
    mt.client = client; mt.lib = lib; state.mtActive = true;
    log('INFO', 'MTProto active');
  } catch (e) {
    state.mtActive = false;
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
  const isChannel = ch.type === 'Channel';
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
  return /not enough rights|have no rights|chat not found|bot was kicked|not a member|CHAT_WRITE_FORBIDDEN|bot is not a member|CHAT_ADMIN_REQUIRED/i.test(e.message) || e.code === 403;
}
async function markBotLost(chatId, channelDocId, ch, publisherId, name) {
  try {
    if (channelDocId) await fs.collection('channels').doc(channelDocId).update({ botHasAdmin: false });
    if (chatId) await rtdb.ref(`channel_registry/${chatId}`).update({ botHasAdmin: false });
  } catch (e) { log('WARN', 'markBotLost write failed:', e); }
  if (!ch || ch.botHasAdmin !== false) {
    await notify(publisherId, 'Bot Removed ⚠️', `The bot is no longer an admin in "${name || chatId}". Re-add it as admin to keep receiving ads.`);
  }
}

async function publishAdToChannel(ad, ch) {
  const target = chatTarget(ch);
  const adRef = fs.collection('ads').doc(ad.id);

  const claimed = await fs.runTransaction(async (tx) => {
    const s = await tx.get(adRef);
    if (!s.exists || s.data().status !== 'PROCESSING') return false;
    const busy = await tx.get(fs.collection('broadcast_orders').where('channelId', '==', ch.id).where('status', '==', 'Broadcasting').limit(1));
    if (!busy.empty) return false;
    tx.update(adRef, { status: 'ACTIVE', assignedPublisherId: ch.publisherId || '', assignedPublisherName: ch.publisherName || '', assignedChannelId: String(target) });
    return true;
  });
  if (!claimed) return { ok: false, reason: 'claim-lost' };

  const rollback = () => adRef.update({
    status: 'PROCESSING',
    assignedPublisherId: FV.delete(), assignedPublisherName: FV.delete(), assignedChannelId: FV.delete(),
    telegramMessageId: FV.delete(), publishedAt: FV.delete(),
  }).catch((e) => log('ERROR', `ROLLBACK FAILED for ad ${ad.id}:`, e));

  let msgId;
  try { msgId = await sendAd(target, ad); }
  catch (e) {
    log('WARN', `Post failed ad=${ad.id} chat=${target}: ${scrub(e)}`);
    await rollback();
    if (botLostError(e)) await markBotLost(String(target), ch.id, ch, ch.publisherId, ch.name);
    return { ok: false, reason: 'telegram', botLost: botLostError(e) };
  }

  const now = Date.now();
  const tracking = normTracking(ad.tracking, ad);
  const targetViews = targetViewsOf(tracking, null);
  const estReward = tracking.mode === 'days_only' && targetViews === 0
    ? r2(tracking.days * CFG.DAYS_ONLY_MIN_PER_DAY)
    : r2((targetViews / 1000) * state.rate);
  const bcRef = fs.collection('broadcast_orders').doc();
  const bcData = {
    adId: ad.id, adCode: ad.adCode || '', title: ad.title || '', desc: ad.desc || '', bannerUrl: ad.bannerUrl || '',
    publisherId: ch.publisherId || '', publisherCode: ch.publisherCode || '', publisherName: ch.publisherName || '',
    channelId: ch.id, channelCode: ch.channelCode || '', chatId: String(target), channelName: ch.name || '',
    modeUsed: 'Smart AI', targetViews, deliveredViews: 0, estReward,
    status: 'Broadcasting', rewardCredited: false, postDeleted: false,
    telegramMessageId: msgId, tracking,
    currentCycleDay: 1, cycleViewsOffset: 0, lastRepostAt: now,
    nextRepostAt: tracking.hasDaysLimit ? now + DAY_MS : null,
    failReason: '', date: dateStr(now), timestamp: now,
  };
  let saved = false;
  for (let i = 0; i < 3 && !saved; i++) {
    try {
      const b = fs.batch();
      b.set(bcRef, bcData);
      b.update(adRef, { telegramMessageId: msgId, publishedAt: now, deliveredCount: 0 });
      b.update(fs.collection('channels').doc(ch.id), { postsCount: FV.increment(1) });
      await b.commit();
      saved = true;
    } catch (e) { log('WARN', `Order persist attempt ${i + 1} failed:`, e); await sleep(1000 * (i + 1)); }
  }
  if (!saved) {
    await tgDelete(target, msgId);
    await rollback();
    return { ok: false, reason: 'persist' };
  }

  if (ch.aiAutoPin === true) await tgPin(target, msgId);
  await notify(ad.userId, 'Campaign Live 🚀', `Your ad "${ad.title || ad.adCode}" is now live on ${ch.name || 'a channel'}.`, ad.id);
  await notify(ch.publisherId, 'New Ad Published', `Smart AI posted "${ad.title || ad.adCode}" to ${ch.name || 'your channel'}.`, ad.id);
  await logActivity('New Campaign Live', `${ad.title || ad.adCode} is now live on ${ch.name || 'a channel'}`, 'campaign', '#2563eb');
  log('INFO', `Published ad ${ad.adCode || ad.id} -> ${ch.name || target} (msg ${msgId})`);
  return { ok: true };
}

async function runAiPublisher() {
  if (W.ai.isRunning) return;
  W.ai.isRunning = true;
  try {
    if (!state.botToken) return;
    const adsSnap = await fs.collection('ads').where('status', '==', 'PROCESSING').get();
    if (adsSnap.empty) return;

    const [chSnap, activeSnap] = await Promise.all([
      fs.collection('channels').where('status', '==', 'Connected').get(),
      fs.collection('broadcast_orders').where('status', '==', 'Broadcasting').get(),
    ]);
    state.activeBroadcasts = activeSnap.size;
    const busy = new Set();
    activeSnap.forEach((d) => { const b = d.data(); if (b.channelId) busy.add('id:' + b.channelId); if (b.chatId) busy.add('chat:' + b.chatId); });

    const channels = chSnap.docs.map((d) => ({ id: d.id, ...d.data() })).filter((c) =>
      (c.publishMode === 'ai' || c.publishMode === 'admin') &&
      c.botHasAdmin !== false && c.receiveAds !== false && chatTarget(c) && c.publisherId);

    const quietNow = dhakaHour() >= 0 && dhakaHour() <= 6;
    const ads = adsSnap.docs.map((d) => ({ id: d.id, ...d.data() })).sort((a, b) => (a.timestamp || 0) - (b.timestamp || 0));

    for (const ad of ads) {
      try {
        const tracking = normTracking(ad.tracking, ad);
        const needsViews = tracking.mode !== 'days_only';

        let excluded = new Set();
        if ((ad.retryCount || 0) > 0) {
          const failed = await fs.collection('broadcast_orders').where('adId', '==', ad.id).get();
          failed.forEach((d) => { const b = d.data(); if (b.status === 'Failed' && b.channelId) excluded.add(b.channelId); });
        }
        const ownerPub = String(ad.userId || '').replace(/^TG_/, 'PUB_');

        const candidates = channels.filter((c) =>
          !busy.has('id:' + c.id) && !busy.has('chat:' + chatTarget(c)) &&
          !excluded.has(c.id) && c.publisherId !== ownerPub &&
          platformMatches(ad.platform, c.type) &&
          (!needsViews || viewEligible(c)) &&
          !(c.aiQuietHours !== false && quietNow) &&
          nicheMatches(c, ad));
        if (!candidates.length) continue;

        shuffle(candidates).sort((a, b) => (a.postsCount || 0) - (b.postsCount || 0));

        for (const ch of candidates.slice(0, 3)) {
          const res = await publishAdToChannel(ad, ch);
          if (res.ok) { busy.add('id:' + ch.id); busy.add('chat:' + chatTarget(ch)); state.activeBroadcasts++; break; }
          if (res.reason === 'claim-lost') break;
          if (res.botLost) ch.botHasAdmin = false;
        }
      } catch (e) { log('ERROR', `AI worker failed for ad ${ad.id}:`, e); }
    }
  } catch (e) { log('ERROR', 'AI worker cycle failed:', e); }
  finally { W.ai.isRunning = false; }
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

async function checkBotAdmin(bc, ch) {
  const key = String(bc.chatId);
  if (Date.now() - (state.adminCheckAt.get(key) || 0) < CFG.ADMIN_CHECK_MS) return;
  state.adminCheckAt.set(key, Date.now());
  try {
    const me = await tgCall('getMe', {});
    state.botId = me.id;
    const m = await tgCall('getChatMember', { chat_id: bc.chatId, user_id: me.id });
    if (m.status === 'administrator' || m.status === 'creator') return;
    await markBotLost(key, bc.channelId, ch, bc.publisherId, bc.channelName);
  } catch (e) {
    if (/chat not found|bot was kicked|not a member|PEER_ID_INVALID|forbidden/i.test(e.message) || e.code === 403) {
      await markBotLost(key, bc.channelId, ch, bc.publisherId, bc.channelName);
    } else log('WARN', `Admin check skipped for ${key}:`, e);
  }
}

async function failBroadcast(bc, ad, total, now) {
  const bcRef = fs.collection('broadcast_orders').doc(bc.id);
  const claimed = await claimTransition(bcRef, 'Broadcasting', {
    status: 'Failed', failReason: 'Post deleted early by publisher', postDeleted: true, deletedAt: now, deliveredViews: total, rewardCredited: false,
  });
  if (!claimed) return;
  log('WARN', `Early deletion: order ${bc.id} (${bc.adCode})`);
  await notify(bc.publisherId, 'Policy Violation ⚠️', `You deleted the ad "${bc.title || bc.adCode}" before the campaign finished. No reward will be credited.`, bc.adId);
  await logActivity('Campaign Interrupted', `${bc.title || bc.adCode} was removed early by the publisher`, 'warning', '#ef4444');
  if (!ad) return;

  const tr = normTracking(bc.tracking || ad.tracking, ad);
  const ratio = progressRatio(bc, tr, total, now);
  const adRef = fs.collection('ads').doc(ad.id);

  if (ratio < 0.2 && (ad.retryCount || 0) < 1) {
    const ok = await claimTransition(adRef, 'ACTIVE', {
      status: 'PROCESSING', retryCount: 1, deliveredCount: 0,
      assignedPublisherId: FV.delete(), assignedPublisherName: FV.delete(), assignedChannelId: FV.delete(),
      telegramMessageId: FV.delete(), publishedAt: FV.delete(),
    });
    if (ok) await notify(ad.userId, 'Campaign Reassigned', `Your ad "${ad.title || ad.adCode}" was interrupted and is being assigned to another publisher.`, ad.id);
    return;
  }

  const ok = await claimTransition(adRef, 'ACTIVE', { status: 'FAILED', deliveredCount: total, failedAt: now });
  if (!ok) return;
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
          userId: ad.userId, advertiserId: ad.advertiserId || '', userName: ad.userName || '',
          type: 'Ad Refund', gateway: 'Wallet Credit', amount, trxCode, referenceHash: ad.adCode || '',
          status: 'Completed', date: dateStr(now), timestamp: now,
        });
      } catch (e) { log('ERROR', `Refund ledger write failed for ${ad.id}:`, e); }
      await notify(ad.userId, 'Campaign Failed - Refunded', `Your ad "${ad.title || ad.adCode}" could not be completed. $${amount.toFixed(2)} was returned to your wallet.`, ad.id);
    } else {
      log('ERROR', `REFUND NOT CREDITED for ad ${ad.id} (${amount} USD) - manual action required`);
    }
  } else {
    await notify(ad.userId, 'Campaign Failed', `Your ad "${ad.title || ad.adCode}" could not be completed.`, ad.id);
  }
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
    status: 'Completed', rewardCredited: true, creditedAt: now, completedAt: now, deliveredViews: total,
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

  if (ad) await notify(ad.userId, 'Campaign Completed ✅', `Your ad "${ad.title || ad.adCode}" finished with ${total.toLocaleString('en-US')} views.`, ad.id);
  await notify(pubId, 'Reward Credited 💰', `৳${finalReward.toFixed(2)} was added to your balance for "${bc.title || bc.adCode}".`, bc.adId);
  await logActivity('Campaign Completed', `${bc.title || bc.adCode} delivered ${total.toLocaleString('en-US')} views`, 'check_circle', '#10b981');
}

async function repostCycle(bc, ad, ch, tr, msgViews, now) {
  if (!ad) { log('WARN', `Cannot repost order ${bc.id}: ad ${bc.adId} missing`); return; }
  const bcRef = fs.collection('broadcast_orders').doc(bc.id);
  const newOffset = (Number(bc.cycleViewsOffset) || 0) + msgViews;
  const nextDay = (Number(bc.currentCycleDay) || 1) + 1;

  const newMsgId = await sendAd(bc.chatId, ad);
  try {
    await bcRef.update({ telegramMessageId: newMsgId, currentCycleDay: nextDay, cycleViewsOffset: newOffset, lastRepostAt: now, nextRepostAt: now + DAY_MS });
  } catch (e) {
    await tgDelete(bc.chatId, newMsgId);
    throw e;
  }
  await tgDelete(bc.chatId, bc.telegramMessageId);
  if (shouldPin(ch, bc.modeUsed)) await tgPin(bc.chatId, newMsgId);
  await fs.collection('ads').doc(ad.id).update({ telegramMessageId: newMsgId }).catch(() => {});
  await notify(bc.publisherId, 'Ad Reposted 🔁', `Day ${nextDay}/${tr.days} of "${bc.title || bc.adCode}" was reposted automatically.`, bc.adId);
  log('INFO', `Reposted order ${bc.id} day ${nextDay}/${tr.days}`);
}

async function processBroadcast(doc, ctx) {
  const bc = { id: doc.id, ...doc.data() };
  if (bc.status !== 'Broadcasting') return;
  if (!bc.chatId || !bc.telegramMessageId) { log('WARN', `Order ${bc.id} missing chatId/telegramMessageId`); return; }
  const now = Date.now();
  const chDoc = await ctx.getChannel(bc.channelId);
  const ch = chDoc || { type: 'Channel', username: '', chatId: bc.chatId };
  const ad = await ctx.getAd(bc.adId);
  const tr = normTracking(bc.tracking || (ad && ad.tracking), ad || bc);

  await checkBotAdmin(bc, chDoc);

  const probe = await probePost(bc, ch);
  const offset = Number(bc.cycleViewsOffset) || 0;
  const prevMsgViews = Math.max(0, (Number(bc.deliveredViews) || 0) - offset);
  let msgViews = prevMsgViews;
  if (probe.exists !== false && typeof probe.views === 'number') msgViews = Math.max(prevMsgViews, probe.views);
  const total = offset + msgViews;

  if (probe.exists === false) {
    if (isComplete(bc, tr, total, now)) return completeBroadcast(bc, ad, tr, total, now, true);
    return failBroadcast(bc, ad, total, now);
  }

  const earned = computeEarned(bc, tr, total);
  if ((Number(bc.deliveredViews) || 0) !== total || r2(bc.estReward) !== earned) {
    const b = fs.batch();
    b.update(fs.collection('broadcast_orders').doc(bc.id), { deliveredViews: total, estReward: earned });
    if (ad && (Number(ad.deliveredCount) || 0) !== total) b.update(fs.collection('ads').doc(ad.id), { deliveredCount: total });
    await b.commit();
    bc.deliveredViews = total; bc.estReward = earned;
    if (ad) ad.deliveredCount = total;
  }

  if (isComplete(bc, tr, total, now)) return completeBroadcast(bc, ad, tr, total, now, false);

  if (tr.hasDaysLimit && (Number(bc.currentCycleDay) || 1) < tr.days && now >= nextRepostOf(bc, tr)) {
    await repostCycle(bc, ad, chDoc, tr, msgViews, now);
  }
}

async function runTracker() {
  if (W.tracker.isRunning) return;
  W.tracker.isRunning = true;
  try {
    if (!state.botToken) { log('WARN', 'Tracker skipped: bot token not loaded'); return; }
    const snap = await fs.collection('broadcast_orders').where('status', '==', 'Broadcasting').get();
    state.activeBroadcasts = snap.size;
    const ctx = makeCtx();
    for (const doc of snap.docs) {
      try { await processBroadcast(doc, ctx); }
      catch (e) { log('ERROR', `Tracker failed for order ${doc.id}:`, e); }
      await sleep(300);
    }
    state.lastSyncAt = Date.now();
  } catch (e) { log('ERROR', 'Tracker cycle failed:', e); }
  finally { W.tracker.isRunning = false; }
}

const app = express();
app.disable('x-powered-by');
app.get(['/', '/health'], (req, res) => {
  res.status(200).json({
    ok: true,
    uptime: Math.round(process.uptime()),
    activeBroadcasts: state.activeBroadcasts,
    botTokenLoaded: !!state.botToken,
    mtprotoActive: state.mtActive,
    lastSyncAt: state.lastSyncAt ? new Date(state.lastSyncAt).toISOString() : null,
  });
});
const server = app.listen(CFG.PORT, '0.0.0.0', () => log('INFO', `HTTP server listening on :${CFG.PORT}`));

(async () => {
  await initMtproto();
  W.ai.timer = setInterval(runAiPublisher, CFG.AI_INTERVAL_MS);
  W.tracker.timer = setInterval(runTracker, CFG.TRACK_INTERVAL_MS);
  setTimeout(runAiPublisher, 8000);
  setTimeout(runTracker, 15000);
  log('INFO', 'Workers scheduled (AI 60s, Tracker 90s)');
})();

async function shutdown(sig) {
  log('INFO', `${sig} received, shutting down`);
  clearInterval(W.ai.timer); clearInterval(W.tracker.timer);
  const force = setTimeout(() => process.exit(0), 10000);
  try { if (mt.client) await mt.client.disconnect(); } catch (_) {}
  server.close(() => { clearTimeout(force); process.exit(0); });
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('unhandledRejection', (e) => log('ERROR', 'unhandledRejection:', e));
process.on('uncaughtException', (e) => log('ERROR', 'uncaughtException:', e));