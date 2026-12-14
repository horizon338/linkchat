// Push/pull coordination smoke test (Node 22+).
// Run the app with forced notify mode:
//   java -jar target/linkchat-1.0.0.jar \
//     --linkchat.push.rate-threshold=0 --linkchat.push.online-threshold=0
// Then:
//   node scripts/push_pull_smoke_test.mjs
//
// Verifies: a write produces NOTIFY (not PUSH) for online members and the
// client can pull the message by afterSeq.

const BASE = process.env.BASE || 'http://localhost:8080';
const WS_BASE = BASE.replace(/^http/, 'ws');
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function assert(condition, message) {
  if (!condition) throw new Error('ASSERT FAILED: ' + message);
  console.log('ok  ' + message);
}

async function api(path, { method = 'GET', body, token } = {}) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = 'Bearer ' + token;
  const response = await fetch(BASE + path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const payload = await response.json();
  if (!response.ok || payload.code !== 0) {
    throw new Error(path + ' failed: ' + response.status + ' ' + JSON.stringify(payload));
  }
  return payload.data;
}

function connect(token) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(WS_BASE + '/ws?token=' + encodeURIComponent(token));
    const frames = [];
    const listeners = new Set();
    ws.onmessage = (event) => {
      let frame;
      try { frame = JSON.parse(event.data); } catch (e) { return; }
      frames.push(frame);
      listeners.forEach((listener) => listener(frame));
    };
    ws.onopen = () => resolve({
      ws,
      frames,
      onFrame(listener) { listeners.add(listener); },
      close() { ws.close(); },
    });
    ws.onerror = () => reject(new Error('websocket error'));
  });
}

async function waitUntil(predicate, timeoutMs, label) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (predicate()) return;
    await delay(50);
  }
  throw new Error('timeout waiting for ' + label);
}

async function main() {
  const alice = await api('/api/auth/login', {
    method: 'POST',
    body: { username: 'alice', password: '123456' },
  });
  const bob = await api('/api/auth/login', {
    method: 'POST',
    body: { username: 'bob', password: '123456' },
  });
  const conversations = await api('/api/conversations', { token: alice.token });
  const single = conversations.find((conv) => conv.type === 1
    && String(conv.peerId) === String(bob.userId));
  assert(single, 'find alice-bob conversation');
  const conversationId = String(single.id);

  const bobSocket = await connect(bob.token);
  const notifies = [];
  const pushes = [];
  bobSocket.onFrame((frame) => {
    if (frame.type === 'NOTIFY') notifies.push(frame.data);
    if (frame.type === 'PUSH') pushes.push(frame.data);
  });

  const content = 'notify-mode-' + Date.now();
  const response = await api(`/api/conversations/${conversationId}/messages`, {
    method: 'POST',
    token: alice.token,
    body: { clientMsgId: 'notify-' + Date.now(), type: 'TEXT', content },
  });
  assert(response.seq > 0, 'message accepted seq=' + response.seq);

  await waitUntil(() => notifies.length > 0, 8000, 'NOTIFY');
  assert(notifies.length > 0, 'online member received NOTIFY');
  assert(pushes.length === 0, 'no full PUSH in notify mode');
  assert(Number(notifies[0].latestSeq) >= Number(response.seq), 'NOTIFY carries latestSeq');

  const delta = await api(
    `/api/conversations/${conversationId}/messages?afterSeq=${response.seq - 1}&limit=50`,
    { token: bob.token },
  );
  assert(delta.some((message) => message.content === content), 'client pulled the message by seq');

  bobSocket.close();
  console.log('PUSH/PULL SMOKE TEST PASSED');
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
