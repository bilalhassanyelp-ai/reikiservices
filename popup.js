// popup.js — UI only, all scraping runs in background service worker
let isScraping = false;

function parseUrls(text) {
  if (!text || !text.trim()) return [];
  return text.replace(/\r/g, '').split('\n')
    .map(l => l.trim())
    .filter(l => l.startsWith('http') && (l.includes('yelp.com') || l.includes('yelp.co.uk')));
}

document.addEventListener('DOMContentLoaded', () => {
  const scrapeBtn = document.getElementById('scrapeBtn');
  const clearBtn  = document.getElementById('clearDbBtn');
  const urlInput  = document.getElementById('urlInput');
  const urlCount  = document.getElementById('urlCount');
  const logEl     = document.getElementById('log');
  const statusEl  = document.getElementById('status');

  const log       = msg => { logEl.textContent += msg + '\n'; logEl.scrollTop = logEl.scrollHeight; };
  const setStatus = s   => { statusEl.textContent = s; };

  urlInput.addEventListener('input', () => {
    const n = parseUrls(urlInput.value).length;
    urlCount.textContent = `${n} URLs`;
    urlCount.style.color = n > 0 ? '#059669' : '#6b7280';
  });

  chrome.runtime.onMessage.addListener(msg => {
    if (msg.action === 'logUpdate')    { log(msg.message); }
    if (msg.action === 'statusUpdate') {
      setStatus(msg.status);
      isScraping = !msg.status.startsWith('Done');
      syncBtn();
    }
  });

  chrome.runtime.sendMessage({ action: 'GET_STATUS' }, res => {
    if (res && res.isRunning) {
      isScraping = true;
      setStatus('Running in background…');
      syncBtn();
      log('ℹ️ Scrape already running in background');
    } else {
      setStatus('Ready');
    }
  });

  function syncBtn() {
    scrapeBtn.disabled  = isScraping;
    scrapeBtn.innerHTML = isScraping ? '<span class="spinner"></span>Running…' : 'Start';
  }

  scrapeBtn.addEventListener('click', () => {
    const urls = parseUrls(urlInput.value);
    if (!urls.length) { alert('No valid Yelp URLs found'); return; }
    isScraping = true;
    syncBtn();
    chrome.runtime.sendMessage({ action: 'START_SCRAPE', urls }, res => {
      if (res && res.status === 'queued') {
        log(`⏳ Queued ${urls.length} URLs (${res.queued} total in queue)`);
        setStatus(`Queued: ${res.queued}`);
      } else {
        log(`🚀 Started ${urls.length} URLs`);
      }
    });
  });

  clearBtn.addEventListener('click', () => {
    if (!confirm('Clear all cached data?')) return;
    chrome.runtime.sendMessage({ action: 'CLEAR_CACHE' }, res => {
      logEl.textContent = '';
      setStatus(res && res.ok ? 'Cache cleared' : 'Clear failed');
    });
  });
});
