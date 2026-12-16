import { createReadStream, statSync } from 'node:fs';
import { createServer, request } from 'node:http';
import { dirname, extname, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '../dist/etl-studio/browser');
const upstream = new URL(process.env.ETL_STUDIO_API ?? 'http://127.0.0.1:8080');
if (upstream.protocol !== 'http:' || !['127.0.0.1', 'localhost', '[::1]'].includes(upstream.hostname)
    || upstream.username || upstream.password || upstream.pathname !== '/' || upstream.search || upstream.hash) {
  throw new Error('ETL_STUDIO_API must be a loopback HTTP origin.');
}
const port = Number(process.env.ETL_STUDIO_PORT ?? 4200);
const mime = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml', '.ttf': 'font/ttf', '.woff2': 'font/woff2' };

createServer((incoming, outgoing) => {
  const uri = new URL(incoming.url ?? '/', 'http://127.0.0.1');
  if (!/^(localhost|127\.0\.0\.1)(:\d+)?$/i.test(incoming.headers.host ?? '')) {
    outgoing.writeHead(403).end();
    return;
  }
  if (uri.pathname.startsWith('/api/')) {
    const proxy = request(upstream, { method: incoming.method, path: uri.pathname + uri.search,
      headers: { ...incoming.headers, host: upstream.host } }, response => {
      outgoing.writeHead(response.statusCode ?? 502, response.headers);
      response.pipe(outgoing);
    });
    proxy.on('error', () => {
      if (outgoing.headersSent) { outgoing.destroy(); return; }
      outgoing.writeHead(502, { 'content-type': 'application/json' });
      outgoing.end(JSON.stringify({ diagnostics: [{ category: 'API_DISCONNECTED', message: 'ETL Studio could not reach the API.' }] }));
    });
    incoming.pipe(proxy);
    outgoing.on('close', () => { if (!outgoing.writableEnded) proxy.destroy(); });
    return;
  }
  if (!['GET', 'HEAD'].includes(incoming.method)) { outgoing.writeHead(405).end(); return; }
  try {
    const pathname = uri.pathname === '/' ? '/index.html' : decodeURIComponent(uri.pathname);
    const file = resolve(root, '.' + pathname);
    const prefix = root + sep;
    if (!file.startsWith(prefix) || !statSync(file).isFile()) { outgoing.writeHead(404).end(); return; }
    outgoing.writeHead(200, { 'content-type': mime[extname(file)] ?? 'application/octet-stream',
      'x-content-type-options': 'nosniff' });
    if (incoming.method === 'HEAD') outgoing.end();
    else createReadStream(file).on('error', () => outgoing.destroy()).pipe(outgoing);
  } catch { outgoing.writeHead(404).end(); }
}).listen(port, '127.0.0.1', () => console.log(`ETL Studio is available at http://127.0.0.1:${port}`));
