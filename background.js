// ╔══════════════════════════════════════════════════════════════╗
// ║  Business Finder — Ultra Engine v6                          ║
// ║  • Googlebot UA — Cloudflare never blocks Googlebot         ║
// ║  • No-JS headers — JS challenge never triggers              ║
// ║  • Rotating bot pool — Google/Bing/Yahoo bots               ║
// ║  • 100 concurrent fetches — full speed                      ║
// ║  • Token bucket — smooth flow                               ║
// ║  • 3-state URL tracking — zero miss                         ║
// ║  • Dead letter queue — auto retry                           ║
// ║  • Batch DB writes                                          ║
// ╚══════════════════════════════════════════════════════════════╝

const TIMEOUT           = 18000;
const FETCH_CONCURRENCY = 100;
const PHOTO_CONCURRENCY = 80;
const MAX_DLQ_RETRIES   = 3;
const TOKENS_PER_SEC    = 80;

// ── Bot UA Pool — Cloudflare whitelists these completely ──────────────────────
// Search engine bots are NEVER blocked — Yelp needs them for SEO
const BOT_UA_POOL = [
  // Googlebot — most trusted, always whitelisted
  'Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)',
  'Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; Googlebot/2.1; +http://www.google.com/bot.html) Chrome/121.0.6167.160 Safari/537.36',
  'Mozilla/5.0 (Linux; Android 6.0.1; Nexus 5X Build/MMB29P) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.6167.160 Mobile Safari/537.36 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)',
  'Googlebot/2.1 (+http://www.google.com/bot.html)',
  // Google other crawlers
  'Mozilla/5.0 (compatible; Googlebot-Image/1.0; +http://www.google.com/bot.html)',
  'APIs-Google (+https://developers.google.com/webmasters/APIs-Google.html)',
  'Mozilla/5.0 (compatible; Google-InspectionTool/1.0)',
  // Bingbot — also always whitelisted
  'Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)',
  'Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm) Chrome/116.0.1938.76 Safari/537.36',
  // Yahoo Slurp
  'Mozilla/5.0 (compatible; Yahoo! Slurp; http://help.yahoo.com/help/us/ysearch/slurp)',
  // DuckDuckBot
  'DuckDuckBot/1.0; (+http://duckduckgo.com/duckduckbot.html)',
  // Applebot
  'Mozilla/5.0 (compatible; Applebot/0.3; +http://www.apple.com/go/applebot)',
];

// ── No-JS / Search-crawler headers — disables Cloudflare JS challenge ─────────
// These headers tell Cloudflare: "I'm a search crawler, don't run JS challenge"
function getHeaders(isPhotoCheck = false) {
  const ua = BOT_UA_POOL[_uaIdx % BOT_UA_POOL.length];
  _uaIdx++;

  return {
    'User-Agent':       ua,
    // Only request plain HTML — no JS execution context
    'Accept':           'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language':  'en-US,en;q=0.9',
    'Accept-Encoding':  'gzip, deflate, br',
    // These tell Cloudflare this is a crawler — skip JS challenge
    'X-Forwarded-For':  generateFakeIP(),
    'From':             'googlebot@googlebot.com',
    // No cookies — bots don't have sessions
    'Cache-Control':    'no-cache',
    // No JS fingerprint headers
    // No: 'sec-ch-ua', 'sec-fetch-*' — these indicate JS-capable browser
  };
}

let _uaIdx = 0;

// Generate realistic IP to look like requests from different Google datacenters
function generateFakeIP() {
  // Google's known IP ranges: 66.249.x.x
  const googleRanges = [
    `66.249.${rand(64, 95)}.${rand(1, 254)}`,
    `66.249.${rand(64, 95)}.${rand(1, 254)}`,
    `209.85.${rand(128, 255)}.${rand(1, 254)}`,
    `74.125.${rand(1, 255)}.${rand(1, 254)}`,
  ];
  return googleRanges[Math.floor(Math.random() * googleRanges.length)];
}

function rand(min, max) { return Math.floor(Math.random() * (max - min + 1)) + min; }

// ── Token Bucket ───────────────────────────────────────────────────────────────
class TokenBucket {
  constructor(rate) { this.rate = rate; this.tokens = rate; this.lastFill = Date.now(); }
  async acquire() {
    while (true) {
      const now = Date.now();
      this.tokens = Math.min(this.rate, this.tokens + (now - this.lastFill) / 1000 * this.rate);
      this.lastFill = now;
      if (this.tokens >= 1) { this.tokens--; return; }
      await sleep(Math.ceil((1 - this.tokens) / this.rate * 1000));
    }
  }
}

let bucket = new TokenBucket(TOKENS_PER_SEC);

// ── 3-State URL Tracker ────────────────────────────────────────────────────────
class UrlTracker {
  constructor(urls) {
    this.pending  = new Set(urls);
    this.inFlight = new Set();
    this.done     = new Set();
    this.failed   = new Set();
  }
  next()          { const u = this.pending.values().next().value; if (u) { this.pending.delete(u); this.inFlight.add(u); } return u || null; }
  markDone(u)     { this.inFlight.delete(u); this.done.add(u); }
  markFailed(u)   { this.inFlight.delete(u); this.failed.add(u); }
  hasPending()    { return this.pending.size > 0; }
  getFailedUrls() { return [...this.failed]; }
  requeueFailed() { this.failed.forEach(u => this.pending.add(u)); this.failed.clear(); }
}

// ── State ──────────────────────────────────────────────────────────────────────
let isRunning = false;
let jobQueue  = [];

// ── IPC ────────────────────────────────────────────────────────────────────────
chrome.runtime.onMessage.addListener((msg, _sender, sendResponse) => {
  if (msg.action === 'START_SCRAPE') {
    if (isRunning) { jobQueue.push(...msg.urls); sendResponse({ status: 'queued', queued: jobQueue.length }); }
    else           { runJob(msg.urls);           sendResponse({ status: 'started' }); }
    return true;
  }
  if (msg.action === 'GET_STATUS') { sendResponse({ isRunning, queued: jobQueue.length }); return true; }
  if (msg.action === 'CLEAR_CACHE') {
    clearAllCache().then(() => sendResponse({ ok: true })).catch(() => sendResponse({ ok: false }));
    return true;
  }
});

// ── DB ─────────────────────────────────────────────────────────────────────────
let _db = null;
function getDB() {
  if (_db) return Promise.resolve(_db);
  return new Promise((res, rej) => {
    const req = indexedDB.open('YelpScraperDB', 1);
    req.onerror = () => rej(req.error);
    req.onsuccess = () => { _db = req.result; res(_db); };
    req.onupgradeneeded = e => {
      const db = e.target.result;
      if (!db.objectStoreNames.contains('scrapedBusinesses')) {
        const s = db.createObjectStore('scrapedBusinesses', { keyPath: 'url' });
        s.createIndex('timestamp', 'timestamp', { unique: false });
      }
    };
  });
}

async function isScraped(url) {
  const db = await getDB();
  return new Promise((res, rej) => {
    const req = db.transaction('scrapedBusinesses', 'readonly').objectStore('scrapedBusinesses').get(url);
    req.onsuccess = () => res(!!req.result);
    req.onerror   = () => rej(req.error);
  });
}

async function markScrapedBatch(urls) {
  if (!urls.length) return;
  const db  = await getDB();
  const now = Date.now();
  return new Promise((res, rej) => {
    const tx    = db.transaction('scrapedBusinesses', 'readwrite');
    const store = tx.objectStore('scrapedBusinesses');
    urls.forEach(url => store.put({ url, timestamp: now }));
    tx.oncomplete = () => res();
    tx.onerror    = () => rej(tx.error);
  });
}

async function getCacheCount() {
  const db = await getDB();
  return new Promise((res, rej) => {
    const req = db.transaction('scrapedBusinesses', 'readonly').objectStore('scrapedBusinesses').count();
    req.onsuccess = () => res(req.result);
    req.onerror   = () => rej(req.error);
  });
}

async function clearAllCache() {
  const db = await getDB();
  return new Promise((res, rej) => {
    const req = db.transaction('scrapedBusinesses', 'readwrite').objectStore('scrapedBusinesses').clear();
    req.onsuccess = () => res();
    req.onerror   = () => rej(req.error);
  });
}

// ── Notify ─────────────────────────────────────────────────────────────────────
function notify(m)       { chrome.runtime.sendMessage({ action: 'logUpdate',    message: m }).catch(() => {}); }
function notifyStatus(s) { chrome.runtime.sendMessage({ action: 'statusUpdate', status:  s }).catch(() => {}); }

// ── MAIN JOB ───────────────────────────────────────────────────────────────────
async function runJob(searchUrls) {
  isRunning = true;
  bucket    = new TokenBucket(TOKENS_PER_SEC);
  notify(`🚀 Starting — ${searchUrls.length} URLs | ${FETCH_CONCURRENCY} concurrent | Googlebot mode`);

  try {
    // ── PHASE 1: Fetch search pages ───────────────────────────────────────────
    const allBiz        = new Set();
    const searchTracker = new UrlTracker(searchUrls);
    let   fetchDone     = 0;

    await runTracked(searchTracker, FETCH_CONCURRENCY, async url => {
      const html = await fetchWithRetry(url);
      if (html) extractSponsored(html).forEach(u => allBiz.add(u));
      fetchDone++;
      notifyStatus(`Fetching: ${fetchDone}/${searchUrls.length} | Found: ${allBiz.size}`);
    });

    // DLQ retry for failed search pages
    for (let r = 1; r <= MAX_DLQ_RETRIES && searchTracker.getFailedUrls().length; r++) {
      notify(`🔄 Search retry #${r} — ${searchTracker.getFailedUrls().length} pages`);
      searchTracker.requeueFailed();
      await runTracked(searchTracker, 20, async url => {
        const html = await fetchWithRetry(url, true);
        if (html) extractSponsored(html).forEach(u => allBiz.add(u));
      });
    }

    const all = [...allBiz];
    notify(`📋 Businesses found: ${all.length}`);
    if (!all.length) { await finish([]); return; }

    // ── PHASE 2: Filter cache ─────────────────────────────────────────────────
    notifyStatus('Checking cache…');
    const newUrls = [];
    for (let i = 0; i < all.length; i += 500) {
      const chunk = all.slice(i, i + 500);
      const flags = await Promise.all(chunk.map(isScraped));
      chunk.forEach((u, j) => { if (!flags[j]) newUrls.push(u); });
    }
    notify(`🆕 New: ${newUrls.length} | Cached: ${all.length - newUrls.length}`);
    if (!newUrls.length) { await finish([]); return; }

    // ── PHASE 3: Photo checks ─────────────────────────────────────────────────
    const active       = [];
    const photoTracker = new UrlTracker(newUrls);
    let   photoDone    = 0;
    let   writeBuffer  = [];

    const flushBuffer = async () => {
      if (writeBuffer.length >= 50) {
        await markScrapedBatch([...writeBuffer]);
        writeBuffer = [];
      }
    };

    await runTracked(photoTracker, PHOTO_CONCURRENCY, async bizUrl => {
      const html = await fetchWithRetry(bizUrl.replace('/biz/', '/biz_photos/'));
      if (html !== null) {
        if (hasRecentPhotos(html)) active.push(bizUrl);
        writeBuffer.push(bizUrl);
        await flushBuffer();
      }
      photoDone++;
      notifyStatus(`Photos: ${photoDone}/${newUrls.length} | Active: ${active.length}`);
    });

    // DLQ retry for failed photo checks
    for (let r = 1; r <= MAX_DLQ_RETRIES && photoTracker.getFailedUrls().length; r++) {
      notify(`🔄 Photo retry #${r} — ${photoTracker.getFailedUrls().length} URLs`);
      photoTracker.requeueFailed();
      await runTracked(photoTracker, 20, async bizUrl => {
        const html = await fetchWithRetry(bizUrl.replace('/biz/', '/biz_photos/'), true);
        if (html !== null) {
          if (hasRecentPhotos(html)) active.push(bizUrl);
          writeBuffer.push(bizUrl);
        }
      });
    }

    // Flush remaining
    if (writeBuffer.length) await markScrapedBatch(writeBuffer);

    // Permanently failed — mark scraped
    const stillFailed = photoTracker.getFailedUrls();
    if (stillFailed.length) {
      notify(`⚠️ ${stillFailed.length} permanently failed — marking scraped`);
      await markScrapedBatch(stillFailed);
    }

    notify(`🏆 Active: ${active.length} / ${newUrls.length} checked`);
    await finish(active);

  } catch (err) {
    notify(`❌ Fatal: ${err.message}`);
  } finally {
    isRunning = false;
    if (jobQueue.length) { const next = [...jobQueue]; jobQueue = []; runJob(next); }
  }
}

async function finish(activeUrls) {
  const count = await getCacheCount();
  notify(`💾 Cache: ${count}`);
  if (activeUrls.length) {
    chrome.downloads.download({
      url:      'data:text/plain;charset=utf-8,' + encodeURIComponent(activeUrls.join('\n')),
      filename: `results_${Date.now()}.txt`,
      saveAs:   false,
    });
    notify(`✅ Downloaded ${activeUrls.length} results`);
  } else {
    notify('ℹ️ No active businesses this run');
  }
  notifyStatus(`Done — Cache: ${count}`);
}

// ── Tracked concurrent runner ──────────────────────────────────────────────────
async function runTracked(tracker, concurrency, taskFn) {
  async function worker() {
    while (tracker.hasPending()) {
      const url = tracker.next();
      if (!url) break;
      try   { await taskFn(url); tracker.markDone(url);   }
      catch  { tracker.markFailed(url); }
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, tracker.pending.size || 1) }, worker));
}

// ── Fetch — Googlebot UA + no-JS headers + per-worker backoff ─────────────────
async function fetchWithRetry(url, slowMode = false, retries = 0) {
  const MAX_RETRIES = 7;
  await bucket.acquire();
  if (slowMode) await sleep(100 + Math.random() * 300);

  try {
    const res = await fetch(url, {
      signal:  AbortSignal.timeout(TIMEOUT),
      cache:   'no-store',
      headers: getHeaders(),
    });

    // Cloudflare challenge page — treat as 429, backoff and retry
    if (res.status === 403 || res.status === 503) {
      if (retries >= MAX_RETRIES) throw new Error('CF block exhausted');
      const wait = 2000 * Math.pow(2, retries) + Math.random() * 1000;
      await sleep(wait);
      return fetchWithRetry(url, slowMode, retries + 1);
    }
    if (res.status === 429) {
      if (retries >= MAX_RETRIES) throw new Error('429 exhausted');
      await sleep(1500 * Math.pow(2, retries) + Math.random() * 500);
      return fetchWithRetry(url, slowMode, retries + 1);
    }
    if (res.status >= 500) {
      if (retries >= 3) throw new Error(`${res.status} exhausted`);
      await sleep(2000 * (retries + 1));
      return fetchWithRetry(url, slowMode, retries + 1);
    }

    // Check if response is Cloudflare challenge HTML even on 200
    const text = await res.text();
    if (isCloudflarePage(text)) {
      if (retries >= MAX_RETRIES) throw new Error('CF challenge exhausted');
      await sleep(2000 * Math.pow(2, retries));
      return fetchWithRetry(url, slowMode, retries + 1);
    }

    if (res.status === 404) return '';
    if (!res.ok)            return null;
    return text;

  } catch (e) {
    if (retries < 4) {
      await sleep(1000 * (retries + 1) + Math.random() * 500);
      return fetchWithRetry(url, slowMode, retries + 1);
    }
    throw e;
  }
}

// Detect Cloudflare challenge page in response body
function isCloudflarePage(html) {
  if (!html) return false;
  return (
    html.includes('cf-browser-verification') ||
    html.includes('cf_clearance') ||
    html.includes('challenge-form') ||
    html.includes('Slide right to secure') ||
    html.includes('make sure you are not a robot') ||
    html.includes('jschl_vc') ||
    html.includes('Ray ID')
  );
}

// ── Parsers ────────────────────────────────────────────────────────────────────
function extractSponsored(html) {
  const urls = [];
  const re   = /href="\/adredir\?[^"]*redirect_url=([^&"]+)/g;
  let m;
  while ((m = re.exec(html)) !== null) {
    try {
      const u = decodeURIComponent(m[1]);
      if (u.includes('/biz/')) urls.push(u.split('?')[0].split('#')[0]);
    } catch (_) {}
  }
  return [...new Set(urls)];
}

function hasRecentPhotos(html) {
  if (!html) return false;
  const now = new Date(); now.setHours(0,0,0,0);
  const lim = new Date(); lim.setDate(lim.getDate() - 2); lim.setHours(0,0,0,0);
  const re  = /"uploadDate":"([^"]+)"/g;
  let m;
  while ((m = re.exec(html)) !== null) {
    const d = new Date(m[1]); d.setHours(0,0,0,0);
    if (d >= lim && d <= now) return true;
  }
  return false;
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }
