const CACHE = 'tehappy-v242-sos-server-notify';
const ASSETS = ['./', 'index.html', 'manifest.webmanifest', 'icons/icon-180.png', 'icons/icon-192.png', 'icons/icon-512.png'];
self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(ASSETS)).then(() => self.skipWaiting()));
});
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys().then(keys => Promise.all(keys.filter(k => k !== CACHE).map(k => caches.delete(k)))).then(() => self.clients.claim()));
});
self.addEventListener('fetch', e => {
  if (e.request.method !== 'GET') return;
  const url = new URL(e.request.url);
  // 真实车辆数据绝不进离线缓存；跨域 API 请求直接走网络。
  if (url.origin !== self.location.origin || url.pathname.endsWith('/api/status')) return;
  e.respondWith(
    fetch(e.request).then(res => {
      const copy = res.clone();
      caches.open(CACHE).then(c => c.put(e.request, copy));
      return res;
    }).catch(() => caches.match(e.request))
  );
});
// 后台推送：保养提醒无载荷；急救 SOS v242 带加密载荷（标题/医院/位置），点击打开对应栏。
self.addEventListener('push', e => {
  const zh = String((self.navigator && self.navigator.language) || '').toLowerCase().startsWith('zh');
  let title = zh ? 'TeHappy 保养提醒' : 'TeHappy maintenance reminder';
  let body = zh ? '有保养项目快到期或已到期，打开 TeHappy 看详情并预约。'
    : 'A maintenance item is due soon or overdue. Open TeHappy for details and book service.';
  let tag = 'tehappy-maintenance', url = './#maintenance', urgent = false;
  try {
    if (e.data) {
      const d = e.data.json();
      if (d.title) title = d.title;
      if (d.body) body = d.body;
      if (d.tag) tag = d.tag;
      if (d.url) url = d.url;
      urgent = tag === 'tehappy-sos';
    }
  } catch (err) {}
  e.waitUntil(self.registration.showNotification(title, {
    body, icon: 'icons/icon-192.png', tag,
    requireInteraction: urgent,
    vibrate: urgent ? [500, 250, 500, 250, 500] : undefined,
    data: { url }
  }));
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
