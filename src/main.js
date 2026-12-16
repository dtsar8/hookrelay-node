// hookrelay (Node.js implementation) — skeleton.
// Later stages: domain (retry/HMAC/SSRF) -> store+api -> worker -> tests/deploy.
import http from 'node:http';

const addr = process.env.BIND_ADDR || '127.0.0.1:8080';
const [host, port] = addr.split(':');

const server = http.createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok' }));
    return;
  }
  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: { code: 'not_found', message: 'not found' } }));
});

server.listen(Number(port) || 8080, host || '127.0.0.1', () => {
  console.log(`hookrelay-node skeleton listening on ${addr}`);
});
