// sw.js caches the app shell (tech.md §22.10), so the app opens offline.
// The server replaces __VCS_REF__ with the commit (§22.8): every release is
// a new worker with its own cache. /api/ and /ws/ always go to the network.

const CACHE = 'crdtlist-__VCS_REF__';

const SHELL = [
  '/index.html',
  '/app.js',
  '/api.js',
  '/bridge.js',
  '/db.js',
  '/sync.js',
  '/style.css',
  '/app.wasm',
  '/wasm_exec.js',
  '/manifest.webmanifest',
  '/icon.svg',
  '/icon-180.png',
  '/icon-192.png',
  '/icon-512.png',
];

self.addEventListener('install', (event) => {
  event.waitUntil((async () => {
    const cache = await caches.open(CACHE);
    // reload: the HTTP cache may still hold the files of the last release.
    await cache.addAll(SHELL.map((path) => new Request(path, { cache: 'reload' })));
    await self.skipWaiting();
  })());
});

self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    for (const name of await caches.keys()) {
      if (name.startsWith('crdtlist-') && name !== CACHE) await caches.delete(name);
    }
    await self.clients.claim();
  })());
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname.startsWith('/api/') || url.pathname.startsWith('/ws/') || url.pathname === '/healthz') return;
  if (req.mode === 'navigate') {
    // Every path of the app is index.html; the routes live in the hash.
    event.respondWith(cached('/index.html', req));
    return;
  }
  if (SHELL.includes(url.pathname)) event.respondWith(cached(url.pathname, req));
  // Everything else, /api/ and /ws/ included, goes to the network untouched.
});

async function cached(path, req) {
  const cache = await caches.open(CACHE);
  const hit = await cache.match(path);
  return hit ?? fetch(req);
}
