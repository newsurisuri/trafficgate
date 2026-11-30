// Loopback-only test fixture. This is not part of the deployed Worker.
import http from 'node:http';

const [port, oldPort, newPort] = process.argv.slice(2).map(Number);
if (![port, oldPort, newPort].every(value => Number.isInteger(value) && value > 0 && value <= 65535)) {
  throw new Error('invalid fixture ports');
}
let selected = 'old';
http.createServer((request, response) => {
  if (request.method === 'POST' && (request.url === '/__test/old' || request.url === '/__test/new')) {
    selected = request.url.endsWith('/old') ? 'old' : 'new';
    response.writeHead(204).end();
    return;
  }
  const chosen = selected;
  const upstream = http.request({ hostname: '127.0.0.1', port: chosen === 'old' ? oldPort : newPort,
    method: request.method, path: request.url, headers: request.headers }, result => {
    response.writeHead(result.statusCode, { ...result.headers, 'X-Test-Upstream': chosen });
    result.pipe(response);
  });
  upstream.on('error', () => { if (!response.headersSent) response.writeHead(502); response.end(); });
  request.pipe(upstream);
}).listen(port, '127.0.0.1');
