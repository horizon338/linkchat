// k6 WebSocket load test for LinkChat.
//
// It registers USERS accounts, creates a group conversation, then each VU
// connects over WS and sends messages at MESSAGE_INTERVAL_MS. Latency is
// measured from SEND to SEND_ACK (Kafka broker ack), which matches the
// publish path in the README. PUSH frames are acknowledged; NOTIFY frames
// trigger the pull path (REST delta fetch).
//
// Example:
//   k6 run -e BASE_URL=http://localhost:8080 -e WS_URL=ws://localhost:8080 \
//     -e USERS=50 -e RAMP_SECONDS=20 -e HOLD_SECONDS=90 \
//     loadtest/k6/ws_load.js

import http from 'k6/http';
import ws from 'k6/ws';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const WS_BASE = __ENV.WS_URL || BASE.replace(/^http/, 'ws');
const USERS = Number(__ENV.USERS || 20);
const RAMP = Number(__ENV.RAMP_SECONDS || 20);
const HOLD = Number(__ENV.HOLD_SECONDS || 90);
const CONN_SECONDS = Number(__ENV.CONN_SECONDS || 45);
const INTERVAL = Number(__ENV.MESSAGE_INTERVAL_MS || 1000);

const ackLatency = new Trend('ws_send_ack_latency', true);
const ackRate = new Rate('ws_send_ack_rate');
const pushedMessages = new Counter('ws_push_messages');
const notifyCount = new Counter('ws_notify_count');
const pullErrors = new Counter('ws_pull_errors');

export const options = {
  scenarios: {
    chat: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: RAMP + 's', target: USERS },
        { duration: HOLD + 's', target: USERS },
        { duration: '10s', target: 0 },
      ],
      gracefulRampDown: '10s',
    },
  },
  thresholds: {
    ws_send_ack_latency: ['p(95)<500', 'p(99)<1000'],
    ws_send_ack_rate: ['rate>0.99'],
  },
};

function post(path, body, token) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = 'Bearer ' + token;
  const response = http.post(BASE + path, JSON.stringify(body), { headers, timeout: '10s' });
  if (response.status !== 200) {
    throw new Error('POST ' + path + ' failed: ' + response.status + ' ' + response.body);
  }
  return response.json('data');
}

export function setup() {
  const suffix = Date.now().toString(36);
  const users = [];
  for (let i = 0; i < USERS; i++) {
    const username = 'k6_' + suffix + '_' + i;
    const data = post('/api/auth/register', {
      username,
      password: '123456',
      nickname: 'K6 ' + i,
    });
    users.push({ token: data.token, userId: data.userId });
  }
  const owner = users[0];
  const group = post('/api/conversations/group', {
    name: 'k6-' + suffix,
    memberIds: users.slice(1).map((user) => user.userId),
  }, owner.token);
  return { users, conversationId: group.id };
}

export default function (data) {
  const user = data.users[(__VU - 1) % data.users.length];
  const url = WS_BASE + '/ws?token=' + encodeURIComponent(user.token);
  const pending = {};
  let cursor = 0;
  let notifyPending = false;

  const response = ws.connect(url, {}, (socket) => {
    socket.on('open', () => {
      socket.setInterval(() => {
        const clientMsgId = __VU + '-' + __ITER + '-' + Date.now() + '-' + Math.random().toString(36).slice(2, 8);
        pending[clientMsgId] = Date.now();
        socket.send(JSON.stringify({
          type: 'SEND',
          data: {
            conversationId: data.conversationId,
            clientMsgId,
            type: 'TEXT',
            content: 'k6 message ' + clientMsgId,
          },
        }));
      }, INTERVAL);
      socket.setInterval(() => socket.send(JSON.stringify({ type: 'PING' })), 20000);
    });

    socket.on('message', (raw) => {
      let frame;
      try { frame = JSON.parse(raw); } catch (e) { return; }

      if (frame.type === 'SEND_ACK') {
        const started = pending[frame.data.clientMsgId];
        if (started) {
          ackLatency.add(Date.now() - started);
          delete pending[frame.data.clientMsgId];
          ackRate.add(true);
        }
      } else if (frame.type === 'PUSH') {
        const messages = frame.data.messages || [];
        pushedMessages.add(messages.length);
        for (const message of messages) {
          cursor = Math.max(cursor, Number(message.seq) || 0);
        }
        if (messages.length) {
          socket.send(JSON.stringify({
            type: 'ACK',
            data: { ids: messages.map((message) => message.id) },
          }));
        }
      } else if (frame.type === 'NOTIFY') {
        notifyCount.add(1);
        if (!notifyPending) {
          notifyPending = true;
          const pull = http.get(
            BASE + '/api/conversations/' + frame.data.conversationId + '/messages?afterSeq=' + cursor + '&limit=200',
            { headers: { Authorization: 'Bearer ' + user.token }, timeout: '10s' }
          );
          if (pull.status === 200) {
            const body = pull.json();
            const messages = (body && body.data) || [];
            for (const message of messages) {
              cursor = Math.max(cursor, Number(message.seq) || 0);
            }
          } else {
            pullErrors.add(1);
          }
          notifyPending = false;
        }
      } else if (frame.type === 'ERROR') {
        ackRate.add(false);
      }
    });

    socket.on('error', () => ackRate.add(false));
    socket.setTimeout(() => socket.close(), CONN_SECONDS * 1000);
  });

  check(response, { 'websocket connected': (result) => result && result.status === 101 });
  sleep(1);
}
