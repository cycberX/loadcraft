import http from 'node:http';
import crypto from 'node:crypto';

function createMockBackend(name, port, options = {}) {
  const { delayMs = 0, failEvery = 0 } = options;
  let reqCount = 0;

  const server = http.createServer((req, res) => {
    const path = (req.url ?? '/').split('?')[0];
    if (path === '/health') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok', backend: name }));
      return;
    }

    reqCount += 1;
    setTimeout(() => {
      if (failEvery > 0 && reqCount % failEvery === 0) {
        res.writeHead(500, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'simulated 500', backend: name }));
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ backend: name, path, user: req.headers['x-user-id'] ?? 'anon' }));
    }, delayMs);
  });

  server.on('upgrade', (req, socket) => {
    const key = req.headers['sec-websocket-key'];
    if (!key) {
      socket.destroy();
      return;
    }
    const accept = crypto
      .createHash('sha1')
      .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
      .digest('base64');

    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
        'Upgrade: websocket\r\n' +
        'Connection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
    );

    socket.on('data', (buf) => {
      // Echo first text frame back
      if (buf.length >= 2) {
        const masked = (buf[1] & 0x80) !== 0;
        const len = buf[1] & 0x7f;
        const maskStart = 2;
        const dataStart = masked ? maskStart + 4 : maskStart;
        const payload = Buffer.alloc(len);
        for (let i = 0; i < len; i += 1) {
          payload[i] = masked ? buf[dataStart + i] ^ buf[maskStart + (i % 4)] : buf[dataStart + i];
        }
        const reply = Buffer.concat([Buffer.from([0x81, payload.length]), payload]);
        socket.write(reply);
      }
    });
  });

  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => resolve(server));
  });
}

async function runTests() {
  const b1 = await createMockBackend('backend-1', 4001, { delayMs: 20 });
  const b2 = await createMockBackend('backend-2', 4002, { delayMs: 120 });
  console.log('Mock backends listening on :4001 and :4002');

  const lbBase = process.env.LB_URL ?? 'http://127.0.0.1:3000';

  // 1. Same IP + different API paths -> allowed
  const rApiA = await fetch(`${lbBase}/api/orders`, { headers: { 'x-user-id': 'u1' } });
  const rApiB = await fetch(`${lbBase}/api/profile`, { headers: { 'x-user-id': 'u1' } });
  console.log('Same IP diff API:', rApiA.status, rApiB.status);

  // 2. Same IP + same API + different users -> allowed up to multi-user limit
  for (let i = 1; i <= 5; i += 1) {
    const res = await fetch(`${lbBase}/api/items`, { headers: { 'x-user-id': `user_${i}` } });
    console.log(`Diff user #${i} status:`, res.status, 'served-by:', res.headers.get('x-served-by'));
  }

  // 3. Same IP + same API + same user -> triggers 429 block after MAX_SAME_USER_API (default 15)
  let blockedStatus = 200;
  for (let i = 1; i <= 20; i += 1) {
    const res = await fetch(`${lbBase}/api/spam-check`, { headers: { 'x-user-id': 'repeat_user' } });
    if (res.status === 429) {
      blockedStatus = 429;
      console.log(`Same user blocked at request #${i} with 429, Retry-After:`, res.headers.get('retry-after'));
      break;
    }
  }
  console.log('Same IP + same API + same user triggered 429:', blockedStatus === 429);

  // 4. Inspect /stats
  const statsRes = await fetch(`${lbBase}/stats`);
  console.log('/stats snapshot:', JSON.stringify(await statsRes.json(), null, 2));

  b1.close();
  b2.close();
}

runTests().catch(console.error);
