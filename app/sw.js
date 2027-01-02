const CACHE = 'tehappy-internal-v604-lock-square-moon';
const ASSETS = ['./', 'index.html', 'manifest.webmanifest','car-studio.jpg','car-3d-neon.webp','starlink-scene.jpg', 'icons/icon-180.png', 'icons/icon-192.png', 'icons/icon-512.png'];
/* v534 副驾驶黑屏防护：更新没装完整（网络断/单个素材失败）时，
   不许删旧缓存、不许新版接管后无首页可开。逐个缓存，首页进缓存
   才 skipWaiting；activate 时新缓存没有首页就保留旧缓存兜底。 */
self.addEventListener('install', e => {
  e.waitUntil((async () => {
    const c = await caches.open(CACHE);
    await Promise.allSettled(ASSETS.map(a => c.add(a)));
    const home = await c.match('index.html') || await c.match('./');
    if (home) await self.skipWaiting();
  })().catch(() => {}));
});
self.addEventListener('activate', e => {
  e.waitUntil((async () => {
    const c = await caches.open(CACHE);
    const home = await c.match('index.html') || await c.match('./');
    if (home) {
      const keys = await caches.keys();
      await Promise.all(keys.filter(k => k !== CACHE).map(k => caches.delete(k)));
    }
    await self.clients.claim();
  })().catch(() => {}));
});
function fetchWithTimeout(request, opts, ms) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), ms);
  return fetch(request, Object.assign({}, opts, { signal: ctrl.signal }))
    .finally(() => clearTimeout(timer));
}
self.addEventListener('fetch', e => {
  if (e.request.method !== 'GET') return;
  const url = new URL(e.request.url);
  if (url.origin !== self.location.origin || url.pathname.endsWith('/api/status')) return;
  const isNav = e.request.mode === 'navigate';
  /* v591 黑屏修复(Sam真机): 首页3.7MB每次导航强制no-store拉网络,
     弱网(LTE)时iOS等网络黑屏。改为缓存优先秒开+后台更新缓存,
     下次打开就是新版; 无缓存才走网络(4.5s超时兜底不变)。 */
  if (isNav) {
    e.respondWith((async () => {
      const cached = await caches.match('index.html') || await caches.match('./')
        || await caches.match(e.request, { ignoreSearch: true });
      const network = fetchWithTimeout(e.request, { cache: 'no-store' }, 4500)
        .then(res => {
          if (res && res.ok) {
            const copy = res.clone();
            caches.open(CACHE).then(c => c.put('index.html', copy)).catch(() => {});
            return res;
          }
          throw new Error('bad response');
        });
      if (cached) { network.catch(() => {}); return cached; }
      try { return await network; } catch (err) {
        const tag = String((self.navigator && self.navigator.language) || '').toLowerCase();
        const hant = /^zh[-_](hant|tw|hk|mo)([-_]|$)/.test(tag);
        const t = hant ? ['TeHappy 開啟失敗','網路異常，請點下面重新開啟。','重新開啟']
          : tag.startsWith('zh') ? ['TeHappy 打开失败','网络异常，请点下面重新打开。','重新打开']
          : ['TeHappy failed to open','Network problem. Tap below to reopen.','Reopen'];
        return new Response('<!doctype html><meta charset="utf-8"><body style="background:#101214;color:#fff;font-family:system-ui;text-align:center;padding:40px"><h2>'+t[0]+'</h2><p>'+t[1]+'</p><button onclick="location.reload()" style="font-size:18px;padding:14px 26px;border-radius:14px;border:none;background:#cc1f26;color:#fff;font-weight:700">'+t[2]+'</button></body>', { headers: { 'Content-Type': 'text/html; charset=utf-8' } });
      }
    })());
    return;
  }
  e.respondWith(
    /* v451 页面/首页强制走网络最新版，不吃浏览器 HTTP 旧缓存，
       否则语言修复上线了手机还显示旧混排；离线才用缓存。 */
    /* v534 首页网络卡住超过 4.5 秒就用缓存打开，不黑屏等网络 */
    fetchWithTimeout(e.request, (isNav || url.pathname.endsWith('/index.html') || url.pathname.endsWith('/'))
      ? { cache: 'no-store' } : {}, isNav ? 4500 : 12000).then(res => {
      if (res && res.ok) {
        const copy = res.clone();
        caches.open(CACHE).then(c => c.put(e.request, copy)).catch(() => {});
        return res;
      }
      throw new Error('bad response');
    }).catch(async () => {
      const cached = await caches.match(e.request, { ignoreSearch: true })
        || (isNav ? await caches.match('index.html') || await caches.match('./') : null);
      if (cached) return cached;
      if (isNav) {
        const tag = String((self.navigator && self.navigator.language) || '').toLowerCase();
        const hant = /^zh[-_](hant|tw|hk|mo)([-_]|$)/.test(tag);
        const t = hant ? ['TeHappy 開啟失敗','網路異常，請點下面重新開啟。','重新開啟']
          : tag.startsWith('ja') ? ['TeHappy を開けませんでした','ネットワーク異常です。下のボタンをタップして開き直してください。','開き直す']
          : tag.startsWith('ko') ? ['TeHappy를 열지 못했습니다','네트워크 문제입니다. 아래 버튼을 눌러 다시 여세요.','다시 열기']
          : tag.startsWith('hi') ? ['TeHappy नहीं खुला','नेटवर्क समस्या है। नीचे के बटन से फिर खोलें।','फिर खोलें']
          : tag.startsWith('zh') ? ['TeHappy 打开失败','网络异常，请点下面重新打开。','重新打开']
          : ['TeHappy failed to open','Network problem. Tap below to reopen.','Reopen'];
        return new Response('<!doctype html><meta charset="utf-8"><body style="background:#101214;color:#fff;font-family:system-ui;text-align:center;padding:40px"><h2>'+t[0]+'</h2><p>'+t[1]+'</p><button onclick="location.reload()" style="font-size:18px;padding:14px 26px;border-radius:14px;border:none;background:#cc1f26;color:#fff;font-weight:700">'+t[2]+'</button></body>', { headers: { 'Content-Type': 'text/html; charset=utf-8' } });
      }
      return Response.error();
    })
  );
});
self.addEventListener('push', e => {
  const tag0 = String((self.navigator && self.navigator.language) || '').toLowerCase();
  const hant = /^zh[-_](hant|tw|hk|mo)([-_]|$)/.test(tag0);
  const zh = tag0.startsWith('zh');
  let title = hant ? 'TeHappy 保養提醒' : zh ? 'TeHappy 保养提醒'
    : tag0.startsWith('ja') ? 'TeHappy メンテナンスのお知らせ'
    : tag0.startsWith('ko') ? 'TeHappy 정비 알림'
    : tag0.startsWith('hi') ? 'TeHappy रखरखाव सूचना'
    : 'TeHappy maintenance reminder';
  let body = hant ? '有保養項目快到期或已到期，開啟 TeHappy 看詳情並預約。'
    : zh ? '有保养项目快到期或已到期，打开 TeHappy 看详情并预约。'
    : tag0.startsWith('ja') ? 'メンテナンス項目の期限が近いか過ぎています。TeHappy を開いて確認し、予約してください。'
    : tag0.startsWith('ko') ? '정비 항목 기한이 임박했거나 지났습니다. TeHappy를 열어 확인하고 예약하세요.'
    : tag0.startsWith('hi') ? 'रखरखाव की समय-सीमा नज़दीक है या बीत गई है। TeHappy खोलकर देखें और सेवा बुक करें।'
    : 'A maintenance item is due soon or overdue. Open TeHappy for details and book service.';
  let tag = 'tehappy-maintenance', url = './#maintenance', urgent = false;
  try {
    if (e.data) {
      const d = e.data.json();
      if (d.title) title = d.title;
      if (d.body) body = d.body;
      if (d.tag) tag = d.tag;
      if (d.url) url = d.url;
      urgent = tag.indexOf('tehappy-sos') === 0;
    }
  } catch (err) {}
  // v276：iOS 对 requireInteraction/vibrate 支持不一，带选项失败时
  // 立刻用最简选项再显示，绝不能因为选项问题整条通知消失。
  e.waitUntil(self.registration.showNotification(title, {
    body, icon: 'icons/icon-192.png', tag,
    requireInteraction: urgent,
    renotify: true,
    vibrate: urgent ? [500, 250, 500, 250, 500] : undefined,
    data: { url }
  }).catch(() => self.registration.showNotification(title, {
    body, icon: 'icons/icon-192.png', tag, data: { url }
  })));
});
self.addEventListener('notificationclick', e => {
  e.notification.close();
  const target = (e.notification.data && e.notification.data.url) || './#maintenance';
  e.waitUntil(clients.matchAll({ type: 'window', includeUncontrolled: true }).then(list => {
    for (const c of list) {
      if ('focus' in c) { c.navigate(new URL(target, self.registration.scope).href).catch(() => {}); return c.focus(); }
    }
    return clients.openWindow(new URL(target, self.registration.scope).href);
  }));
});
