// WebSocket end-to-end smoke test (Node 22+, uses built-in WebSocket).
//
//   node scripts/ws_smoke_test.mjs
//
// Verifies: login -> conversation lookup -> bidirectional realtime PUSH ->
// batch ACK -> READ receipt -> unacked retransmission. Exits non-zero on
// assertion failure.

const BASE = process.env.BASE || 'http://localhost:8080';
const WS_BASE = BASE.replace(/^http/, 'ws');

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function assert(condition, message) {
  if (!condition) {
    throw new Error('ASSERT FAILED: ' + message);
  }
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

async function login(username) {
  return api('/api/auth/login', {
    method: 'POST',
    body: { username, password: '123456' },
  });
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
      for (const listener of listeners) listener(frame);
    };
    ws.onopen = () => resolve({
      ws,
      frames,
      send(frame) { ws.send(JSON.stringify(frame)); },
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

function uniqueById(messages) {
  const map = new Map();
  for (const message of messages) map.set(message.id, message);
  return [...map.values()];
}

async function main() {
  const alice = await login('alice');
  const bob = await login('bob');
  assert(alice.token && bob.token, 'alice/bob login');

  const conversations = await api('/api/conversations', { token: alice.token });
  const single = conversations.find((conv) => conv.type === 1 && String(conv.peerId) === String(bob.userId));
  assert(single, 'find alice-bob single conversation');
  const conversationId = String(single.id);
  console.log('conversation=' + conversationId);

  const aliceSocket = await connect(alice.token);
  assert(aliceSocket.ws.readyState === WebSocket.OPEN, 'alice websocket open');
  const bobSocket = await connect(bob.token);
  assert(bobSocket.ws.readyState === WebSocket.OPEN, 'bob websocket open');

  const aliceAcks = [];
  const receipts = [];
  const bobPushes = [];
  let bobPushFrames = 0;

  aliceSocket.onFrame((frame) => {
    if (frame.type === 'SEND_ACK') aliceAcks.push(frame.data);
    if (frame.type === 'RECEIPT') receipts.push(frame.data);
  });
  bobSocket.onFrame((frame) => {
    if (frame.type === 'PUSH') {
      bobPushFrames++;
      bobPushes.push(...frame.data.messages);
      bobSocket.send({
        type: 'ACK',
        data: { ids: frame.data.messages.map((message) => message.id) },
      });
    }
  });

  const clientMsgIds = [];
  const sentAt = Date.now();
  for (let i = 0; i < 5; i++) {
    const clientMsgId = `smoke-${sentAt}-${i}`;
    clientMsgIds.push(clientMsgId);
    aliceSocket.send({
      type: 'SEND',
      data: {
        conversationId,
        clientMsgId,
        type: 'TEXT',
        content: 'smoke message ' + i,
      },
    });
  }

  await waitUntil(() => aliceAcks.length >= 5, 8000, '5 SEND_ACKs');
  assert(aliceAcks.length === 5, 'alice received 5 SEND_ACKs');
  assert(aliceAcks.every((ack) => ack.seq > 0), 'every ACK carries a sequence');

  await waitUntil(() => uniqueById(bobPushes).length >= 5, 8000, '5 pushed messages');
  const received = uniqueById(bobPushes);
  assert(received.length === 5, 'bob received 5 unique pushed messages');
  assert(bobPushFrames >= 1, 'bob received PUSH frame(s), frames=' + bobPushFrames
    + ', maxBatch=' + Math.max(...bobSocket.frames
      .filter((frame) => frame.type === 'PUSH')
      .map((frame) => frame.data.messages.length), 0));
  const maxSeq = Math.max(...received.map((message) => Number(message.seq)));

  await delay(500);
  bobSocket.send({ type: 'READ', data: { conversationId, lastReadSeq: maxSeq } });
  await waitUntil(() => receipts.length > 0, 5000, 'read receipt');
  assert(String(receipts[0].lastReadSeq) === String(maxSeq), 'read receipt carries watermark');

  // Unacked connection: same user, second connection never ACKs, must see a retry.
  const bobLazy = await connect(bob.token);
  let lazyDeliveries = 0;
  let lazyMessageId = null;
  bobLazy.onFrame((frame) => {
    if (frame.type !== 'PUSH') return;
    for (const message of frame.data.messages) {
      if (lazyMessageId === null) lazyMessageId = message.id;
      if (message.id === lazyMessageId) lazyDeliveries++;
    }
  });
  const retryMsgId = `smoke-retry-${Date.now()}`;
  aliceSocket.send({
    type: 'SEND',
    data: { conversationId, clientMsgId: retryMsgId, type: 'TEXT', content: 'retry me' },
  });
  await waitUntil(() => lazyDeliveries >= 1, 8000, 'lazy connection first delivery');
  await waitUntil(() => lazyDeliveries >= 2, 12000, 'unacked retransmission');
  assert(lazyDeliveries >= 2, 'unacked message is retransmitted (deliveries=' + lazyDeliveries + ')');
  bobLazy.close();

  aliceSocket.close();
  bobSocket.close();
  console.log('ALL SMOKE TESTS PASSED');
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
