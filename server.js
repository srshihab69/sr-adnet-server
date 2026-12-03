'use strict';
try { require('dotenv').config(); } catch (_) {}

const express = require('express');
const admin = require('firebase-admin');

const DAY_MS = 86400000;
const CFG = {
  PORT: Number(process.env.PORT) || 3000,
  TG_DELAY_MS: Math.min(500, Math.max(280, Number(process.env.TG_DELAY_MS) || 350)),
  TRACK_INTERVAL_MS: 60 * 1000,
  CHANNEL_CHECK_INTERVAL_MS: 120 * 1000,
  ONLINE_WINDOW_MS: 3 * 60 * 1000,
  TRACK_CONCURRENCY: 3,
  VIEWS_ONLY_CHANNEL_HOLD_MS: 72 * 3600000,
  VIEWS_ONLY_STAGNANT_MS: 36 * 3600000,
  VIEWS_ONLY_GLOBAL_MAX_MS: 7 * DAY_MS,
  DAILY_VIEWS_GRACE_MS: 24 * 3600000,
  MAX_ROLLOVERS: 3,
  TZ: 'Asia/Dhaka',
  BDT_RATE: 130,
  DEFAULT_RATE_PER_1K: 20,
  DEFAULT_RATE_PER_DAY: 100,
  DEFAULT_RATE_DAY_PLUS_VIEW: 150,
  LOG_CHAT_ID: (process.env.LOG_CHAT_ID || '').trim(),
  INCLUDE_TITLE: String(process.env.POST_INCLUDE_TITLE || 'true').toLowerCase() !== 'false',
  UA: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
};

const state = {
  botToken: '',
  botId: null,
  botUsername: '',
  trackerBaseUrl: (process.env.PUBLIC_URL || process.env.RENDER_EXTERNAL_URL || '').trim().replace(/\/+$/, ''),
  ratePer1K: CFG.DEFAULT_RATE_PER_1K,
  ratePerDay: CFG.DEFAULT_RATE_PER_DAY,
  rateDayPlusView: CFG.DEFAULT_RATE_DAY_PLUS_VIEW,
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
    rollovers: 0,
    partialRefunds: 0,
    failed: 0,
    botLostDetected: 0,
    securityBlocked: 0,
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

rtdb.ref('platform_settings/trackerBaseUrl').on('value', (snap) => {
  const v = snap.val();
  const envUrl = (process.env.PUBLIC_URL || process.env.RENDER_EXTERNAL_URL || '').trim();
  const u = (typeof v === 'string' && v.trim()) || envUrl;
  if (u) state.trackerBaseUrl = String(u).trim().replace(/\/+$/, '');
}, (e) => log('ERROR', 'trackerBaseUrl listener failed:', e));

rtdb.ref('platform_settings/publisherRatePer1K').on('value', (snap) => {
  const n = Number(snap.val());
  state.ratePer1K = n > 0 ? n : CFG.DEFAULT_RATE_PER_1K;
}, (e) => log('ERROR', 'ratePer1K listener failed:', e));

rtdb.ref('platform_settings/publisherRatePerDay').on('value', (snap) => {
  const n = Number(snap.val());
  state.ratePerDay = n > 0 ? n : CFG.DEFAULT_RATE_PER_DAY;
}, (e) => log('ERROR', 'ratePerDay listener failed:', e));

rtdb.ref('platform_settings/publisherRateDayPlusView').on('value', (snap) => {
  const n = Number(snap.val());
  state.rateDayPlusView = n > 0 ? n : CFG.DEFAULT_RATE_DAY_PLUS_VIEW;
}, (e) => log('ERROR', 'rateDayPlusView listener failed:', e));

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
  if (!uid || !Number.isFinite(amount) || amount <= 0) return null;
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
  if (!uid || !Number.isFinite(amount) || amount <= 0) return;
  const res = await rtdb.ref(`users/${uid}/wallet`).transaction((w) => {
    w = (w && typeof w === 'object') ? w : {};
    return { ...w, balance: r2((Number(w.balance) || 0) + amount) };
  });
  if (!res.committed) throw new Error(`Advertiser wallet transaction not committed for ${uid}`);
}

async function claimTransition(ref, expected, updates) {
  const exp = (Array.isArray(expected) ? expected : [expected]).map((x) => String(x).toUpperCase());
  return fs.runTransaction(async (tx) => {
    const s = await tx.get(ref);
    if (!s.exists) return false;
    const cur = String(s.data().status || '').toUpperCase();
    if (!exp.includes(cur)) return false;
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

function buildTrackedUrl(adId, originalUrl) {
  if (!state.trackerBaseUrl || !adId || !originalUrl) return originalUrl;
  const clean = String(originalUrl).replace(/&amp;/gi, '&').trim();
  if (!/^https?:\/\/|^tg:\/\//i.test(clean) || clean.includes('/go/')) return clean;
  const token = Buffer.from(clean, 'utf8').toString('base64url');
  return `${state.trackerBaseUrl}/go/${encodeURIComponent(adId)}?t=${token}`;
}

function wrapTrackedHtml(html, adId) {
  if (!state.trackerBaseUrl || !adId || !html) return html;
  let out = String(html).replace(/<a\b([^>]*?)\bhref\s*=\s*(["'])([^"']+)\2([^>]*)>/gi, (full, pre, q, url, post) => {
    const clean = String(url || '').replace(/&amp;/gi, '&').trim();
    if (!/^https?:\/\/|^tg:\/\//i.test(clean) || clean.includes('/go/')) return full;
    const tracked = buildTrackedUrl(adId, clean);
    return `<a${pre} href=${q}${tracked}${q}${post}>`;
  });

  const parts = out.split(/(<a\b[^>]*>[\s\S]*?<\/a>|<[^>]+>)/gi);
  for (let i = 0; i < parts.length; i += 2) {
    if (!parts[i]) continue;
    parts[i] = parts[i].replace(/\b(https?:\/\/[^\s<>"'()]+)/gi, (rawUrl) => {
      const clean = String(rawUrl).replace(/[.,;!?)]+$/, '');
      const trail = rawUrl.slice(clean.length);
      if (clean.includes('/go/')) return rawUrl;
      const tracked = buildTrackedUrl(adId, clean);
      return `<a href="${tracked}">${esc(clean)}</a>${trail}`;
    });
  }
  return parts.join('');
}

function wrapTrackedMarkup(markup, adId) {
  if (!markup || !state.trackerBaseUrl || !adId || !Array.isArray(markup.inline_keyboard)) return markup;
  return {
    inline_keyboard: markup.inline_keyboard.map((row) =>
      Array.isArray(row)
        ? row.map((btn) => {
            if (btn && btn.url && /^https?:\/\/|^tg:\/\//i.test(String(btn.url)) && !String(btn.url).includes('/go/')) {
              return { ...btn, url: buildTrackedUrl(adId, String(btn.url)) };
            }
            return btn;
          })
        : row
    ),
  };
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
  const rawMarkup = buildReplyMarkup(ad);
  const markup = wrapTrackedMarkup(rawMarkup, ad.id);
  const rawHtml = buildHtmlBody(ad) || esc(ad.title || 'Advertisement');
  const html = wrapTrackedHtml(rawHtml, ad.id);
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
  const m = await withFallback('sendMessage', { chat_id: chatId, disable_web_page_preview: true, ...(markup ? { reply_markup: markup } : {}) }, 'text', truncateHtml(html, 4000));
  return m.message_id;
}

function pubUsername(ch) {
  let u = String((ch && ch.username) || '').trim();
  if (!u || /^-?\d+$/.test(u)) return null;
  u = u.replace(/^https?:\/\/t\.me\//i, '').replace(/^@/, '').split(/[/?]/)[0];
  return /^[A-Za-z][A-Za-z0-9_]{3,31}$/.test(u) ? u : null;
}

const shouldPin = (ch, mode) => (mode === 'Smart AI' ? ch && ch.aiAutoPin === true : ch && ch.selfAutoPin === true);

function normTracking(ad) {
  ad = ad || {};
  const t = ad.tracking || {};
  const valid = ['days_only', 'views_only', 'daily_views', 'duration_total_views'];
  const mode = valid.includes(t.mode) ? t.mode : (valid.includes(ad.packageMode) ? ad.packageMode : (ad.packageType === 'views' ? 'views_only' : 'days_only'));
  const hasDaysLimit = typeof t.hasDaysLimit === 'boolean' ? t.hasDaysLimit : mode !== 'views_only';
  let days = Math.max(0, Number(t.days || ad.days || 0));
  if (!days && mode === 'days_only') days = Math.max(1, Number(ad.packageValue) || 1);
  if (!days && hasDaysLimit) days = 1;
  const dailyViews = Math.max(0, Number(t.dailyViews || ad.dailyViews || 0));
  let totalViews = Math.max(0, Number(t.totalViews || ad.totalViews || 0));
  if (!totalViews && mode === 'daily_views' && days > 0 && dailyViews > 0) totalViews = days * dailyViews;
  if (!totalViews && mode === 'views_only') totalViews = Math.max(0, Number(ad.packageValue) || 0);
  return { mode, days, dailyViews, totalViews, hasDaysLimit };
}

function targetViewsOf(tr) {
  if (tr.totalViews > 0) return tr.totalViews;
  if (tr.dailyViews > 0 && tr.days > 0) return tr.dailyViews * tr.days;
  return 0;
}

function nextRepostOf(bc, tr) {
  if (!tr.hasDaysLimit) return 0;
  return Number(bc.nextRepostAt) || ((Number(bc.lastRepostAt) || Number(bc.timestamp) || Date.now()) + DAY_MS);
}

function computeSliceReward(bc, ad, tr, bcViews, now, finalized) {
  let earned = 0;
  const deliveredBase = Math.max(0, Number(ad && ad.deliveredBase) || 0);
  const target = targetViewsOf(tr);
  const remainingTarget = target > 0 ? Math.max(0, target - deliveredBase) : 0;

  if (tr.mode === 'days_only') {
    const fullReward = r2(Math.max(1, tr.days) * state.ratePerDay);
    if (finalized) {
      earned = fullReward;
    } else {
      const startTs = Number(bc.timestamp) || now;
      const ratio = Math.min(0.99, Math.max(0, (now - startTs) / (Math.max(1, tr.days) * DAY_MS)));
      earned = r2(ratio * fullReward);
    }
  } else if (tr.mode === 'daily_views' || tr.mode === 'duration_total_views') {
    const fullReward = r2(Math.max(1, tr.days) * state.rateDayPlusView);
    if (target > 0) {
      const eff = Math.min(bcViews, remainingTarget);
      const ratio = Math.min(1, Math.max(0, eff / target));
      earned = r2(ratio * fullReward);
    } else {
      const startTs = Number(bc.timestamp) || now;
      const ratio = finalized ? 1 : Math.min(0.99, Math.max(0, (now - startTs) / (Math.max(1, tr.days) * DAY_MS)));
      earned = r2(ratio * fullReward);
    }
  } else {
    const eff = remainingTarget > 0 ? Math.min(bcViews, remainingTarget) : bcViews;
    earned = r2((eff / 1000) * state.ratePer1K);
  }

  const adAmountUsd = Number(ad && ad.amount) || 0;
  if (adAmountUsd > 0) {
    const hardCapBdt = r2(adAmountUsd * CFG.BDT_RATE * 2);
    if (earned > hardCapBdt) earned = hardCapBdt;
  }
  return Math.max(0, earned);
}

function progressRatio(bc, tr, campaignTotal, now) {
  const target = targetViewsOf(tr);
  if (target > 0) return campaignTotal / target;
  if (tr.hasDaysLimit && tr.days > 0) return Math.max(0, (now - (Number(bc.timestamp) || now)) / (tr.days * DAY_MS));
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

function extractEmbedReactions(html) {
  const reactionsMap = {};
  let total = 0;
  const needle = 'class="tgme_reaction';
  let pos = 0;
  while (true) {
    const clsIdx = html.indexOf(needle, pos);
    if (clsIdx === -1) break;
    const openStart = html.lastIndexOf('<span', clsIdx);
    if (openStart === -1) { pos = clsIdx + needle.length; continue; }
    let depth = 0;
    let i = openStart;
    let closeEnd = -1;
    while (i < html.length) {
      if (html.startsWith('<span', i) && (html[i + 5] === ' ' || html[i + 5] === '>')) {
        depth++;
        const gt = html.indexOf('>', i);
        if (gt === -1) break;
        i = gt + 1;
      } else if (html.startsWith('</span>', i)) {
        depth--;
        i += 7;
        if (depth <= 0) {
          closeEnd = i;
          break;
        }
      } else {
        i++;
      }
    }
    if (closeEnd === -1) { pos = clsIdx + needle.length; continue; }
    const block = html.slice(openStart, closeEnd);
    pos = closeEnd;
    const plain = stripHtml(block).replace(/\s+/g, ' ').trim();
    const m = /^(.*?)([\d.,]+\s*[KkMm]?)$/.exec(plain);
    if (!m) continue;
    const cnt = parseCount(m[2]);
    if (cnt === null || cnt <= 0) continue;
    let emoji = (m[1] || '').trim();
    if (!emoji) {
      const altM = /alt="([^"]+)"/i.exec(block);
      if (altM && altM[1].trim()) {
        emoji = altM[1].trim();
      } else if (/icon-telegram-stars/i.test(block)) {
        emoji = '⭐';
      } else if (/<tg-emoji/i.test(block)) {
        emoji = '✨';
      } else {
        emoji = '👍';
      }
    }
    emoji = emoji.replace(/[~*/[\].]/g, '') || '⭐';
    if (emoji.length > 16) emoji = '✨';
    reactionsMap[emoji] = (reactionsMap[emoji] || 0) + cnt;
    total += cnt;
  }
  return { total, map: reactionsMap };
}

function mapsEqual(a, b) {
  const o1 = a && typeof a === 'object' ? a : {};
  const o2 = b && typeof b === 'object' ? b : {};
  const k1 = Object.keys(o1);
  const k2 = Object.keys(o2);
  if (k1.length !== k2.length) return false;
  for (const k of k1) {
    if (Number(o1[k]) !== Number(o2[k])) return false;
  }
  return true;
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
    const rx = extractEmbedReactions(html);
    const m = /class="tgme_widget_message_views">([^<]*)</i.exec(html);
    if (m) {
      const v = parseCount(m[1]);
      if (v !== null) return { status: 'ok', views: v, reactions: rx.total, reactionsMap: rx.map };
    }
    if (/tgme_widget_message_text|tgme_widget_message_photo|tgme_widget_message_bubble|tgme_widget_message_footer/.test(html)) {
      return { status: 'ok', views: 0, reactions: rx.total, reactionsMap: rx.map };
    }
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
  if (!m || m instanceof Api.MessageEmpty) return { exists: false, views: isChannel ? 0 : null, reactions: 0, reactionsMap: {} };
  let views = typeof m.views === 'number' ? m.views : null;
  if (isChannel) {
    try {
      const peer = await mt.client.getInputEntity(key);
      const r = await mt.client.invoke(new Api.messages.GetMessagesViews({ peer, id: [msgId], increment: false }));
      const v = r && r.views && r.views[0] && r.views[0].views;
      if (typeof v === 'number') views = v;
    } catch (_) {}
  }
  let reactions = 0;
  const reactionsMap = {};
  if (m.reactions && Array.isArray(m.reactions.results)) {
    for (const rc of m.reactions.results) {
      const cnt = Number(rc && rc.count) || 0;
      if (cnt <= 0) continue;
      let emojiKey = '⭐';
      if (rc.reaction && rc.reaction.emoticon) emojiKey = String(rc.reaction.emoticon).trim() || '⭐';
      else if (rc.reaction && rc.reaction.documentId) emojiKey = '✨';
      emojiKey = emojiKey.replace(/[~*/[\].]/g, '') || '⭐';
      if (emojiKey.length > 16) emojiKey = '✨';
      reactionsMap[emojiKey] = (reactionsMap[emojiKey] || 0) + cnt;
      reactions += cnt;
    }
  }
  return { exists: true, views, reactions, reactionsMap };
}

async function forwardProbe(chatId, msgId) {
  if (!CFG.LOG_CHAT_ID) return { exists: null, views: null, reactions: null, reactionsMap: null };
  try {
    const fwd = await tgCall('forwardMessage', { chat_id: CFG.LOG_CHAT_ID, from_chat_id: chatId, message_id: msgId, disable_notification: true });
    if (fwd && fwd.message_id) await tgDelete(CFG.LOG_CHAT_ID, fwd.message_id);
    return { exists: true, views: null, reactions: null, reactionsMap: null };
  } catch (e) {
    if (/message to forward not found|MESSAGE_ID_INVALID/i.test(e.message)) return { exists: false, views: null, reactions: null, reactionsMap: null };
    return { exists: null, views: null, reactions: null, reactionsMap: null };
  }
}

async function probeOnce(bc, ch) {
  const isChannel = ch.type !== 'Group';
  const user = pubUsername(ch);
  if (isChannel && user) {
    const r = await fetchEmbed(user, bc.telegramMessageId);
    if (r.status === 'deleted') return { exists: false, views: null, reactions: null, reactionsMap: null };
    if (r.status === 'ok') return { exists: true, views: r.views, reactions: r.reactions, reactionsMap: r.reactionsMap };
    return { exists: null, views: null, reactions: null, reactionsMap: null };
  }
  if (state.mtActive) {
    try { return await mtProbe(bc.chatId, bc.telegramMessageId, isChannel); }
    catch (e) { log('WARN', `MTProto probe failed for ${bc.id}:`, e); return { exists: null, views: null, reactions: null, reactionsMap: null }; }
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
  const msg = String(e && e.message ? e.message : e);
  return /member list is inaccessible|not enough rights|have no rights|chat not found|bot was kicked|not a member|CHAT_WRITE_FORBIDDEN|bot is not a member|CHAT_ADMIN_REQUIRED|PEER_ID_INVALID|CHANNEL_PRIVATE|USER_NOT_PARTICIPANT|CHAT_RESTRICTED|forbidden/i.test(msg) || (e && e.code === 403);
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
          ? 'The bot was removed from administrator rights or kicked from the channel/group during an active campaign.'
          : 'The bot was removed from administrator rights or kicked from the channel/group.',
      };
    }
    log('WARN', `Admin check skipped for ${key}:`, e);
    return { ok: true, transientError: true };
  }
}

function verifyBroadcastIntegrity(bc, ad, chDoc) {
  if (!ad) {
    return { ok: false, reason: 'Referenced campaign record could not be verified.', isSecurity: true };
  }
  const adSt = String(ad.status || '').toUpperCase();
  if (['REJECTED', 'CANCELLED', 'FAILED'].includes(adSt)) {
    return { ok: false, reason: ad.failReason || 'The campaign was rejected or cancelled by administration.', isSecurity: false };
  }
  if (!chDoc) {
    return { ok: false, reason: 'Connected channel or group record no longer exists.', isSecurity: true };
  }
  if (chDoc.publisherId !== bc.publisherId) {
    return { ok: false, reason: 'Channel ownership verification failed.', isSecurity: true };
  }
  if (String(chDoc.chatId) !== String(bc.chatId)) {
    return { ok: false, reason: 'Channel chat identifier mismatch detected.', isSecurity: true };
  }
  if (ad.assignedPublisherId && ad.assignedPublisherId !== bc.publisherId) {
    return { ok: false, reason: 'Campaign assignment mismatch detected.', isSecurity: true };
  }
  const advRaw = String(ad.userId || '').replace(/^TG_/, '');
  const pubRaw = String(bc.publisherId || '').replace(/^PUB_/, '');
  if (advRaw && pubRaw && advRaw === pubRaw) {
    return { ok: false, reason: 'Self-sponsorship on your own property is prohibited by platform policy.', isSecurity: true };
  }
  return { ok: true };
}

async function settleBroadcastPayoutOnly(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, alreadyDeleted) {
  const pubId = bc.publisherId;
  if (!pubId || !ad) return 0;

  const reward = computeSliceReward(bc, ad, tr, bcViews, now, true);
  let finalReward = 0;
  let ours = false;

  if (reward > 0) {
    const bcLockRef = rtdb.ref(`bc_reward_locks/${bc.id}`);
    const bcLockTr = await bcLockRef.transaction((cur) => (cur ? undefined : { orderId: bc.id, adId: ad.id, publisherId: pubId, amount: reward, timestamp: now }));

    if (bcLockTr.committed) {
      const markerRef = rtdb.ref(`publishers/${pubId}/credited_broadcasts/${bc.id}`);
      const tr1 = await markerRef.transaction((cur) => (cur ? undefined : { credited: true, amount: reward, timestamp: now, by: 'cloud-worker' }));
      const marker = tr1.snapshot.val() || {};
      if (tr1.committed) {
        try {
          await creditPublisherWallet(pubId, reward);
          ours = true;
          finalReward = reward;
        } catch (e) {
          await markerRef.remove().catch(() => {});
          await bcLockRef.remove().catch(() => {});
          throw e;
        }
      } else {
        finalReward = Number(marker.amount) || 0;
        ours = marker.by === 'cloud-worker';
      }
    } else {
      const existingLock = bcLockTr.snapshot.val() || {};
      finalReward = Number(existingLock.amount) || 0;
    }
  }

  await fs.collection('broadcast_orders').doc(bc.id).update({
    status: 'Completed',
    rewardCredited: true,
    creditedAt: now,
    completedAt: now,
    deliveredViews: bcViews,
    todayViews: msgViews,
    reactionCount: currentReactions,
    reactionsMap: currentReactionsMap,
    estReward: finalReward,
    lastTrackedAt: now,
  });

  if (bc.channelId) {
    const chRef = fs.collection('channels').doc(bc.channelId);
    if ((await chRef.get()).exists) {
      await chRef.update({
        viewsCount: FV.increment(bcViews),
        ...(ours ? { totalEarnings: FV.increment(finalReward) } : {}),
      });
    }
  }

  try {
    const chSnap = bc.channelId ? await fs.collection('channels').doc(bc.channelId).get() : null;
    const chData = chSnap && chSnap.exists ? chSnap.data() : null;
    if (alreadyDeleted) {
      await fs.collection('broadcast_orders').doc(bc.id).update({ postDeleted: true, deletedAt: now });
    } else if (chData && chData.autoDelete === true && !bc.postDeleted) {
      const d = await tgDelete(bc.chatId, bc.telegramMessageId);
      if (d.ok) await fs.collection('broadcast_orders').doc(bc.id).update({ postDeleted: true, deletedAt: Date.now() });
    }
  } catch (e) { log('WARN', `Auto-delete step failed for ${bc.id}:`, e); }

  return finalReward;
}

async function rolloverBroadcastToQueue(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, reasonLabel) {
  const pubId = bc.publisherId;
  const campaignTotal = Math.max(0, Number(ad.deliveredBase || 0)) + bcViews;
  const target = targetViewsOf(tr);
  const remaining = Math.max(0, target - campaignTotal);
  const globalStart = Number(ad.firstPublishedAt || ad.publishedAt || bc.timestamp || now);

  const finalReward = await settleBroadcastPayoutOnly(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, false);

  await fs.collection('ads').doc(ad.id).update({
    status: 'PROCESSING',
    deliveredBase: campaignTotal,
    deliveredCount: campaignTotal,
    remainingViews: remaining,
    rolloverCount: Number(ad.rolloverCount || 0) + 1,
    triedChannels: FV.arrayUnion(String(bc.chatId)),
    firstPublishedAt: globalStart,
    lastTrackedAt: now,
    assignedPublisherId: FV.delete(),
    assignedPublisherName: FV.delete(),
    assignedChannelId: FV.delete(),
    telegramMessageId: FV.delete(),
    publishedAt: FV.delete(),
    expiresAt: FV.delete(),
    nextRepostAt: FV.delete(),
  });

  if (finalReward > 0) {
    await notify(
      pubId,
      'Partial Campaign Settled',
      `৳${finalReward.toFixed(2)} credited for ${bcViews.toLocaleString('en-US')} views delivered on "${bc.title || bc.adCode}". Remaining views reassigned.`,
      bc.adId
    );
  }
  await notify(
    ad.userId,
    'Campaign Rollover Active',
    `Your campaign "${ad.title || ad.adCode}" delivered ${campaignTotal.toLocaleString('en-US')} views and is queued for another channel to complete the remaining ${remaining.toLocaleString('en-US')} views (${reasonLabel}).`,
    ad.id
  );
  await logActivity('Campaign Rollover', `${bc.title || bc.adCode} reassigned with ${remaining.toLocaleString('en-US')} views remaining`, 'refresh', '#0ea5e9');
  log('INFO', `Rolled over ad=${ad.id} bc=${bc.id} deliveredBase=${campaignTotal} remaining=${remaining}`);
}

async function failBroadcast(bc, ad, bcViews, now, customReason, skipAdTouch = false) {
  const reason = customReason || 'The sponsored post was deleted early by the publisher before campaign completion.';
  const bcRef = fs.collection('broadcast_orders').doc(bc.id);
  const claimed = await claimTransition(bcRef, 'Broadcasting', {
    status: 'Failed',
    failReason: reason,
    postDeleted: true,
    deletedAt: now,
    deliveredViews: bcViews,
    estReward: 0,
    rewardCredited: false,
    lastTrackedAt: now,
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

  if (!ad || skipAdTouch) return true;
  if (ad.assignedPublisherId && ad.assignedPublisherId !== bc.publisherId) return true;

  const tr = normTracking(ad);
  const campaignTotal = Math.max(0, Number(ad.deliveredBase || 0)) + bcViews;
  const ratio = progressRatio(bc, tr, campaignTotal, now);
  const adRef = fs.collection('ads').doc(ad.id);

  if (ratio < 0.2 && (ad.retryCount || 0) < 1) {
    const ok = await claimTransition(adRef, ['ACTIVE', 'LIVE'], {
      status: 'PROCESSING',
      retryCount: 1,
      deliveredCount: Number(ad.deliveredBase || 0),
      todayViews: 0,
      failReason: reason,
      assignedPublisherId: FV.delete(),
      assignedPublisherName: FV.delete(),
      assignedChannelId: FV.delete(),
      telegramMessageId: FV.delete(),
      publishedAt: FV.delete(),
      expiresAt: FV.delete(),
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

  const ok = await claimTransition(adRef, ['ACTIVE', 'LIVE'], {
    status: 'FAILED',
    deliveredCount: campaignTotal,
    failReason: reason,
    failedAt: now,
    lastTrackedAt: now,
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

async function completeBroadcast(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, alreadyDeleted, forcePartialRefund = false) {
  const pubId = bc.publisherId;
  if (!pubId || !ad) { log('ERROR', `Order ${bc.id} missing publisherId or ad, cannot complete`); return { partialRefunded: false }; }

  const campaignTotal = Math.max(0, Number(ad.deliveredBase || 0)) + bcViews;
  const target = targetViewsOf(tr);
  const finalReward = await settleBroadcastPayoutOnly(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, alreadyDeleted);

  const pubAt = Number(ad.firstPublishedAt || ad.publishedAt || bc.timestamp || now);
  const expAt = tr.hasDaysLimit && tr.days > 0 ? pubAt + tr.days * DAY_MS : null;

  let refundUsd = 0;
  if (forcePartialRefund && target > 0 && campaignTotal < target && !ad.isFreeReferralAd) {
    const adAmount = r2(ad.amount);
    if (adAmount > 0) {
      const undeliveredRatio = Math.max(0, (target - campaignTotal) / target);
      const calcRefund = r2(adAmount * undeliveredRatio);
      if (calcRefund >= 0.05) refundUsd = calcRefund;
    }
  }

  await fs.collection('ads').doc(ad.id).update({
    status: 'COMPLETED',
    deliveredCount: campaignTotal,
    todayViews: msgViews,
    currentCycleDay: Number(bc.currentCycleDay) || 1,
    publishedAt: pubAt,
    ...(expAt ? { expiresAt: expAt } : {}),
    ...(refundUsd > 0 ? { refundedAmount: refundUsd } : {}),
    completedAt: now,
    lastTrackedAt: now,
  });

  if (refundUsd > 0) {
    const refLock = rtdb.ref(`ad_partial_refunds/${ad.id}`);
    const refTr = await refLock.transaction((cur) => (cur ? undefined : { amount: refundUsd, delivered: campaignTotal, target, timestamp: now }));
    if (refTr.committed) {
      try {
        await creditAdvertiserWallet(ad.userId, refundUsd);
        const trxCode = await genCode('TRX');
        await fs.collection('transactions').doc(`partial_refund_${ad.id}`).set({
          userId: ad.userId,
          advertiserId: ad.advertiserId || '',
          userName: ad.userName || '',
          type: 'Ad Partial Refund',
          gateway: 'Wallet Credit',
          amount: refundUsd,
          trxCode,
          orderCode: ad.adCode || '',
          referenceHash: ad.adCode || '',
          status: 'Completed',
          date: dateStr(now),
          timestamp: now,
        });
      } catch (e) {
        log('ERROR', `Partial refund failed for ${ad.id}:`, e);
        refundUsd = 0;
      }
    } else {
      refundUsd = 0;
    }
  }

  log('INFO', `Completed order ${bc.id} (${bc.adCode}) bcViews=${bcViews} total=${campaignTotal} reward=${finalReward} partialRefund=${refundUsd}`);

  if (refundUsd > 0) {
    await notify(
      ad.userId,
      'Campaign Completed - Partial Refund',
      `Your campaign "${ad.title || ad.adCode}" delivered ${campaignTotal.toLocaleString('en-US')} of ${target.toLocaleString('en-US')} views. $${refundUsd.toFixed(2)} for undelivered views has been refunded to your wallet.`,
      ad.id
    );
  } else {
    await notify(
      ad.userId,
      'Campaign Completed',
      `Your campaign "${ad.title || ad.adCode}" finished successfully with ${campaignTotal.toLocaleString('en-US')} verified views.`,
      ad.id
    );
  }

  await notify(
    pubId,
    'Reward Credited',
    `৳${finalReward.toFixed(2)} has been credited to your balance for "${bc.title || bc.adCode}" (${bcViews.toLocaleString('en-US')} views).`,
    bc.adId
  );
  await logActivity('Campaign Completed', `${bc.title || bc.adCode} delivered ${campaignTotal.toLocaleString('en-US')} views`, 'check_circle', '#10b981');
  return { partialRefunded: refundUsd > 0 };
}

async function repostCycle(bc, ad, ch, tr, msgViews, now, bcViews, isGraceRepost = false) {
  if (!ad) { log('WARN', `Cannot repost order ${bc.id}: ad ${bc.adId} missing`); return false; }
  const bcRef = fs.collection('broadcast_orders').doc(bc.id);
  const newOffset = (Number(bc.cycleViewsOffset) || 0) + msgViews;
  const nextDay = isGraceRepost ? Number(bc.currentCycleDay || tr.days) : (Number(bc.currentCycleDay) || 1) + 1;
  const nextRepostTs = isGraceRepost ? (now + CFG.DAILY_VIEWS_GRACE_MS) : (now + DAY_MS);

  let newMsgId;
  try {
    newMsgId = await sendAd(bc.chatId, ad);
  } catch (e) {
    if (botLostError(e)) {
      const reason = 'The bot could not repost the multi-day campaign because administrator rights were revoked.';
      await markBotLost(String(bc.chatId), bc.channelId, ch, bc.publisherId, bc.channelName, reason);
      await failBroadcast(bc, ad, bcViews, now, reason);
      return false;
    }
    throw e;
  }

  try {
    await bcRef.update({
      telegramMessageId: newMsgId,
      currentCycleDay: nextDay,
      cycleViewsOffset: newOffset,
      todayViews: 0,
      lastRepostAt: now,
      nextRepostAt: nextRepostTs,
      ...(isGraceRepost ? { graceStartedAt: now, graceUntil: nextRepostTs } : {}),
      lastTrackedAt: now,
    });
  } catch (e) {
    await tgDelete(bc.chatId, newMsgId);
    throw e;
  }
  await tgDelete(bc.chatId, bc.telegramMessageId);
  if (shouldPin(ch, bc.modeUsed)) await tgPin(bc.chatId, newMsgId);
  await fs.collection('ads').doc(ad.id).update({
    telegramMessageId: newMsgId,
    currentCycleDay: nextDay,
    nextRepostAt: nextRepostTs,
    todayViews: 0,
    lastTrackedAt: now,
  }).catch(() => {});
  await notify(
    bc.publisherId,
    isGraceRepost ? 'Grace Period Activated' : 'Ad Reposted',
    isGraceRepost
      ? `Extra 24h grace repost sent for "${bc.title || bc.adCode}" to complete remaining views.`
      : `Day ${nextDay} of ${tr.days} for "${bc.title || bc.adCode}" has been reposted automatically.`,
    bc.adId
  );
  log('INFO', `${isGraceRepost ? 'Grace reposted' : 'Reposted'} order ${bc.id} day ${nextDay}/${tr.days}`);
  return true;
}

async function processBroadcast(doc, ctx, stats) {
  const bc = { id: doc.id, ...doc.data() };
  if (String(bc.status || '').toUpperCase() !== 'BROADCASTING') return;

  stats.checked++;
  const now = Date.now();

  if (!bc.chatId || !bc.telegramMessageId || !bc.publisherId) {
    const failed = await failBroadcast(bc, null, 0, now, 'Campaign tracking failed due to missing channel or message identifiers.', true);
    if (failed) stats.failed++;
    return;
  }

  const chDoc = await ctx.getChannel(bc.channelId);
  const ad = await ctx.getAd(bc.adId);

  const integrity = verifyBroadcastIntegrity(bc, ad, chDoc);
  if (!integrity.ok) {
    if (integrity.isSecurity) stats.securityBlocked++;
    const skipAdTouch = !ad || (ad.assignedPublisherId && ad.assignedPublisherId !== bc.publisherId);
    const failed = await failBroadcast(bc, ad, Number(bc.deliveredViews) || 0, now, integrity.reason, skipAdTouch);
    if (failed) stats.failed++;
    return;
  }

  const ch = chDoc;
  const tr = normTracking(ad);

  const adminCheck = await checkChatBotAdmin(bc.chatId, ch, true);
  if (!adminCheck.ok) {
    stats.botLostDetected++;
    await markBotLost(String(bc.chatId), bc.channelId, ch, bc.publisherId, bc.channelName, adminCheck.reason);
    const failed = await failBroadcast(bc, ad, Number(bc.deliveredViews) || 0, now, adminCheck.reason);
    if (failed) stats.failed++;
    return;
  }

  const probe = await probePost(bc, ch);
  const offset = Number(bc.cycleViewsOffset) || 0;
  const prevMsgViews = Math.max(0, (Number(bc.deliveredViews) || 0) - offset);
  let msgViews = prevMsgViews;
  if (probe.exists !== false && typeof probe.views === 'number') msgViews = Math.max(prevMsgViews, probe.views);
  const bcViews = offset + msgViews;
  const deliveredBase = Math.max(0, Number(ad.deliveredBase) || 0);
  const campaignTotal = deliveredBase + bcViews;

  const prevReactions = Number(bc.reactionCount) || 0;
  let currentReactions = prevReactions;
  let currentReactionsMap = (bc.reactionsMap && typeof bc.reactionsMap === 'object') ? bc.reactionsMap : {};
  if (probe.exists !== false && typeof probe.reactions === 'number') {
    currentReactions = probe.reactions;
    currentReactionsMap = (probe.reactionsMap && typeof probe.reactionsMap === 'object') ? probe.reactionsMap : {};
  }

  const targetViews = targetViewsOf(tr);
  const targetHit = targetViews > 0 && campaignTotal >= targetViews;
  const curDay = Number(bc.currentCycleDay) || 1;
  const nextRep = tr.hasDaysLimit ? nextRepostOf(bc, tr) : 0;

  if (probe.exists === false) {
    if ((tr.mode === 'days_only' && curDay >= tr.days && now >= nextRep) || (tr.mode !== 'days_only' && targetHit)) {
      await completeBroadcast(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, true, false);
      stats.completed++;
      return;
    }
    const failed = await failBroadcast(
      bc,
      ad,
      bcViews,
      now,
      'The sponsored post was deleted early by the publisher before campaign completion.'
    );
    if (failed) stats.failed++;
    return;
  }

  const prevGrowthViews = Number(bc.lastGrowthViews !== undefined ? bc.lastGrowthViews : bc.deliveredViews || 0);
  let lastGrowthViews = prevGrowthViews;
  let lastGrowthAt = Number(bc.lastGrowthAt || bc.timestamp || now);
  if (bcViews > prevGrowthViews) {
    lastGrowthViews = bcViews;
    lastGrowthAt = now;
  }

  const earned = computeSliceReward(bc, ad, tr, bcViews, now, false);
  const pubAt = Number(ad.firstPublishedAt || ad.publishedAt || bc.timestamp || now);
  const expAt = tr.hasDaysLimit && tr.days > 0 ? pubAt + tr.days * DAY_MS : null;

  const bcDirty =
    (Number(bc.deliveredViews) || 0) !== bcViews ||
    (Number(bc.todayViews) || 0) !== msgViews ||
    (Number(bc.reactionCount) || 0) !== currentReactions ||
    !mapsEqual(bc.reactionsMap, currentReactionsMap) ||
    r2(bc.estReward) !== earned ||
    Number(bc.targetViews || 0) !== targetViews ||
    Number(bc.lastGrowthViews || 0) !== lastGrowthViews;

  const adDirty =
    (Number(ad.deliveredCount) || 0) !== campaignTotal ||
    (Number(ad.todayViews) || 0) !== msgViews ||
    Number(ad.currentCycleDay || 0) !== curDay ||
    !ad.publishedAt ||
    !ad.firstPublishedAt ||
    (expAt && Number(ad.expiresAt || 0) !== expAt) ||
    (now - Number(ad.lastTrackedAt || 0)) >= 60000;

  if (bcDirty || adDirty) {
    const b = fs.batch();
    b.update(fs.collection('broadcast_orders').doc(bc.id), {
      deliveredViews: bcViews,
      todayViews: msgViews,
      reactionCount: currentReactions,
      reactionsMap: currentReactionsMap,
      estReward: earned,
      targetViews,
      tracking: tr,
      lastGrowthViews,
      lastGrowthAt,
      lastTrackedAt: now,
    });
    if (adDirty) {
      b.update(fs.collection('ads').doc(ad.id), {
        deliveredCount: campaignTotal,
        todayViews: msgViews,
        currentCycleDay: curDay,
        publishedAt: Number(ad.publishedAt || bc.timestamp || now),
        firstPublishedAt: pubAt,
        ...(expAt ? { expiresAt: expAt } : {}),
        ...(nextRep ? { nextRepostAt: nextRep } : {}),
        lastTrackedAt: now,
      });
    }
    await b.commit();
    bc.deliveredViews = bcViews;
    bc.todayViews = msgViews;
    bc.reactionCount = currentReactions;
    bc.reactionsMap = currentReactionsMap;
    bc.estReward = earned;
    bc.lastGrowthViews = lastGrowthViews;
    bc.lastGrowthAt = lastGrowthAt;
    ad.deliveredCount = campaignTotal;
    ad.todayViews = msgViews;
    if (bcDirty) stats.updated++;
  }

  if (tr.mode === 'days_only') {
    if (curDay >= tr.days && now >= nextRep) {
      await completeBroadcast(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, false, false);
      stats.completed++;
      return;
    }
    if (curDay < tr.days && now >= nextRep) {
      const okRepost = await repostCycle(bc, ad, ch, tr, msgViews, now, bcViews, false);
      if (okRepost) stats.reposted++;
      else stats.failed++;
    }
    return;
  }

  if (tr.mode === 'views_only') {
    if (targetHit) {
      await completeBroadcast(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, false, false);
      stats.completed++;
      return;
    }

    const globalElapsed = now - pubAt;
    const bcAge = now - (Number(bc.timestamp) || now);
    const stagnantMs = now - lastGrowthAt;
    const remainingViews = Math.max(0, targetViews - campaignTotal);

    if (globalElapsed >= CFG.VIEWS_ONLY_GLOBAL_MAX_MS) {
      const res = await completeBroadcast(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, false, true);
      stats.completed++;
      if (res && res.partialRefunded) stats.partialRefunds++;
      return;
    }

    const hitHoldCap = bcAge >= CFG.VIEWS_ONLY_CHANNEL_HOLD_MS;
    const hitStagnant = bcAge >= 24 * 3600000 && stagnantMs >= CFG.VIEWS_ONLY_STAGNANT_MS;
    const rollCount = Number(ad.rolloverCount || 0);
    if ((hitHoldCap || hitStagnant) && rollCount < CFG.MAX_ROLLOVERS && remainingViews >= Math.max(50, Math.floor(targetViews * 0.08))) {
      await rolloverBroadcastToQueue(
        bc,
        ad,
        tr,
        bcViews,
        msgViews,
        currentReactions,
        currentReactionsMap,
        now,
        hitStagnant ? 'channel view growth stalled' : 'channel hold duration reached'
      );
      stats.rollovers++;
      return;
    }
    return;
  }

  if (targetHit) {
    await completeBroadcast(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, false, false);
    stats.completed++;
    return;
  }

  if (curDay < tr.days && now >= nextRep) {
    const dailyGoal = tr.dailyViews > 0 ? tr.dailyViews : Math.ceil(targetViews / Math.max(1, tr.days));
    const rollCount = Number(ad.rolloverCount || 0);
    if (curDay === 1 && tr.days > 1 && msgViews < Math.max(20, Math.floor(dailyGoal * 0.12)) && rollCount < CFG.MAX_ROLLOVERS) {
      await rolloverBroadcastToQueue(
        bc,
        ad,
        tr,
        bcViews,
        msgViews,
        currentReactions,
        currentReactionsMap,
        now,
        'low Day 1 channel reach'
      );
      stats.rollovers++;
      return;
    }

    const okRepost = await repostCycle(bc, ad, ch, tr, msgViews, now, bcViews, false);
    if (okRepost) stats.reposted++;
    else stats.failed++;
    return;
  }

  if (curDay >= tr.days && now >= nextRep) {
    if (!bc.graceStartedAt) {
      if (msgViews > 0 || (now - lastGrowthAt) < DAY_MS) {
        const okGrace = await repostCycle(bc, ad, ch, tr, msgViews, now, bcViews, true);
        if (okGrace) stats.reposted++;
        else stats.failed++;
        return;
      }
    }
    const graceEnd = Number(bc.graceUntil || nextRep);
    if (now >= graceEnd) {
      const res = await completeBroadcast(bc, ad, tr, bcViews, msgViews, currentReactions, currentReactionsMap, now, false, true);
      stats.completed++;
      if (res && res.partialRefunded) stats.partialRefunds++;
    }
  }
}

async function runWithConcurrency(items, limit, workerFn) {
  let idx = 0;
  const workers = [];
  const count = Math.min(Math.max(1, limit), items.length);
  for (let w = 0; w < count; w++) {
    workers.push((async () => {
      while (idx < items.length) {
        const current = items[idx++];
        await workerFn(current);
      }
    })());
  }
  await Promise.all(workers);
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
    rollovers: 0,
    partialRefunds: 0,
    failed: 0,
    botLostDetected: 0,
    securityBlocked: 0,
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
    await runWithConcurrency(snap.docs, CFG.TRACK_CONCURRENCY, async (doc) => {
      try {
        await processBroadcast(doc, ctx, stats);
      } catch (e) {
        stats.errors++;
        state.lastError = scrub(e);
        log('ERROR', `Tracker failed for order ${doc.id}:`, e);
      }
    });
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

function resolveClickTarget(req, adData) {
  let target = '';
  const tParam = String(req.query.t || '').trim();
  const uParam = String(req.query.u || '').trim();
  if (tParam) {
    try { target = Buffer.from(tParam, 'base64url').toString('utf8').trim(); } catch (_) {}
  }
  if (!target && uParam) {
    try { target = decodeURIComponent(uParam).trim(); } catch (_) { target = uParam; }
  }
  if (!target && adData) {
    target = String((adData.button && adData.button.url) || adData.link || '').trim();
  }
  if (!/^https?:\/\/|^tg:\/\//i.test(target)) return '';
  return target;
}

function isPreviewCrawlerRequest(req) {
  if (req.method !== 'GET') return true;
  const ua = String(req.headers['user-agent'] || '');
  if (!ua) return true;
  return /TelegramBot|Twitterbot|facebookexternalhit|Facebot|WhatsApp|Slackbot|Discordbot|LinkedInBot|Googlebot|bingbot|YandexBot|Applebot|Crawler|Spider|curl|wget|python-requests|HeadlessChrome/i.test(ua);
}

async function resolveAdDocByIdentifier(identifier) {
  if (!identifier) return null;
  const directRef = fs.collection('ads').doc(identifier);
  const directSnap = await directRef.get();
  if (directSnap.exists) return directSnap;
  const qSnap = await fs.collection('ads').where('adCode', '==', identifier).limit(1).get();
  if (!qSnap.empty) return qSnap.docs[0];
  return null;
}

async function recordTotalAdClick(adIdentifier) {
  const adSnap = await resolveAdDocByIdentifier(adIdentifier);
  if (!adSnap || !adSnap.exists) {
    log('WARN', `Click ignored: ad not found (${adIdentifier})`);
    return false;
  }
  const adData = adSnap.data() || {};
  const st = String(adData.status || '').toUpperCase();
  if (!['LIVE', 'ACTIVE', 'PROCESSING', 'BROADCASTING'].includes(st)) return false;

  const now = Date.now();
  const incPayload = {
    clickCount: FV.increment(1),
    lastClickAt: now,
  };

  const b = fs.batch();
  b.update(adSnap.ref, incPayload);

  try {
    const bcSnap = await fs.collection('broadcast_orders')
      .where('adId', '==', adSnap.id)
      .get();
    bcSnap.forEach((d) => {
      const dSt = String((d.data() && d.data().status) || '').toUpperCase();
      if (dSt === 'BROADCASTING') {
        b.update(d.ref, incPayload);
      }
    });
  } catch (e) {
    log('WARN', `Broadcast query failed during click for ${adSnap.id}:`, e);
  }

  await b.commit();
  log('INFO', `Click recorded for ad=${adSnap.id} (${adData.adCode || 'N/A'})`);
  return true;
}

const app = express();
app.disable('x-powered-by');
app.set('trust proxy', true);
app.use(express.json({ limit: '5mb' }));

app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (!state.trackerBaseUrl && req.headers && req.headers.host) {
    const host = String(req.headers.host).trim();
    if (host && host.includes('.') && !/^(localhost|127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|0\.0\.0\.0|\[::1\])(:\d+)?$/i.test(host)) {
      const proto = String(req.headers['x-forwarded-proto'] || req.protocol || 'https').split(',')[0].trim();
      const detected = `${proto}://${host}`.replace(/\/+$/, '');
      state.trackerBaseUrl = detected;
      rtdb.ref('platform_settings/trackerBaseUrl').set(detected).catch(() => {});
    }
  }
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

app.post('/api/prepare-tracked-ad', (req, res) => {
  const body = req.body || {};
  const adId = String(body.adId || '').trim();
  const html = wrapTrackedHtml(String(body.html || ''), adId);
  const markup = wrapTrackedMarkup(body.markup || null, adId);
  return res.status(200).json({
    ok: true,
    trackerBaseUrl: state.trackerBaseUrl || null,
    html,
    markup,
  });
});

app.get('/go/:adId', async (req, res) => {
  const adId = String(req.params.adId || '').trim();
  let targetUrl = resolveClickTarget(req, null);

  if (!targetUrl && adId) {
    try {
      const snap = await resolveAdDocByIdentifier(adId);
      if (snap && snap.exists) targetUrl = resolveClickTarget(req, snap.data());
    } catch (_) {}
  }

  if (!targetUrl) {
    return res.status(404).send('Link not found');
  }

  if (adId && !isPreviewCrawlerRequest(req)) {
    await Promise.race([
      recordTotalAdClick(adId).catch((e) => log('WARN', `Click record failed for ${adId}:`, e)),
      sleep(2500),
    ]);
  }

  return res.redirect(302, targetUrl);
});

app.get(['/', '/health'], (req, res) => {
  res.status(200).json({
    ok: true,
    mode: 'HIGH_ENGINE_TRACKER_V3',
    uptimeSeconds: Math.round(process.uptime()),
    activeBroadcasts: state.activeBroadcasts,
    onlinePublishers: state.onlinePublishers,
    botTokenLoaded: !!state.botToken,
    trackerBaseUrl: state.trackerBaseUrl || null,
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
    mode: 'HIGH_ENGINE_TRACKER_V3',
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
        ratePer1KBDT: state.ratePer1K,
        ratePerDayBDT: state.ratePerDay,
        rateDayPlusViewBDT: state.rateDayPlusView,
        logChatConfigured: !!CFG.LOG_CHAT_ID,
        trackerBaseUrlConfigured: !!state.trackerBaseUrl,
        trackerBaseUrl: state.trackerBaseUrl || null,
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
  log('INFO', 'High-engine v3 tracker (60s) and online channel monitor (120s) scheduled');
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
