const CACHE = 'tehappy-v365-footer-canadian-tesla-developer';
const ASSETS = ['./', 'index.html', 'manifest.webmanifest', 'icons/icon-180.png', 'icons/icon-192.png', 'icons/icon-512.png'];
self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(ASSETS)).then(() => self.skipWaiting()).catch(() => self.skipWaiting()));
});
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys().then(keys => Promise.all(keys.filter(k => k !== CACHE).map(k => caches.delete(k)))).then(() => self.clients.claim()));
});
self.addEventListener('fetch', e => {
  if (e.request.method !== 'GET') return;
  const url = new URL(e.request.url);
  if (url.origin !== self.location.origin || url.pathname.endsWith('/api/status')) return;
  const isNav = e.request.mode === 'navigate';
  e.respondWith(
    fetch(e.request).then(res => {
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
        const hant = /^zh[-_](hant|tw|hk|mo)([-_]|$)/.test(String((self.navigator && self.navigator.language) || '').toLowerCase());
        const t = hant ? ['TeHappy 開啟失敗','網路異常，請點下面重新開啟。','重新開啟']
                       : ['TeHappy 打开失败','网络异常，请点下面重新打开。','重新打开'];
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
  let title = hant ? 'TeHappy 保養提醒' : (zh ? 'TeHappy 保养提醒' : 'TeHappy maintenance reminder');
  let body = hant ? '有保養項目快到期或已到期，開啟 TeHappy 看詳情並預約。'
    : (zh ? '有保养项目快到期或已到期，打开 TeHappy 看详情并预约。'
    : 'A maintenance item is due soon or overdue. Open TeHappy for details and book service.');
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
