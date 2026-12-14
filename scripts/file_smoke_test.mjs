// File pipeline smoke test (Node 22+).
//   node scripts/file_smoke_test.mjs
//
// Verifies: init -> missing parts (presigned PUT) -> direct upload -> complete
// (server-side compose) -> authorized download with hash check -> instant
// upload by SHA256 -> FILE message linking.

import crypto from 'node:crypto';

const BASE = process.env.BASE || 'http://localhost:8080';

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

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitForMessage(token, conversationId, content, timeoutMs) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const messages = await api(`/api/conversations/${conversationId}/messages?afterSeq=0&limit=200`, { token });
    const found = messages.find((message) => message.content === content);
    if (found) return found;
    await delay(300);
  }
  throw new Error('message not persisted: ' + content);
}

async function main() {
  const login = await api('/api/auth/login', {
    method: 'POST',
    body: { username: 'alice', password: '123456' },
  });
  const token = login.token;

  const conversations = await api('/api/conversations', { token });
  const single = conversations.find((conv) => conv.type === 1);
  assert(single, 'find alice single conversation');
  const conversationId = String(single.id);

  const size = Number(process.env.FILE_SIZE || 11_000_000);
  const payload = crypto.randomBytes(size);
  const sha256 = crypto.createHash('sha256').update(payload).digest('hex');

  const init = await api('/api/files/init', {
    method: 'POST',
    token,
    body: { fileName: 'smoke.bin', size, sha256, contentType: 'application/octet-stream' },
  });
  assert(!init.instant, 'first upload is not instant');
  const expectedParts = Math.ceil(size / init.chunkSize);
  assert(init.totalParts === expectedParts,
    size + ' bytes splits into ' + expectedParts + ' chunk(s) (chunkSize=' + init.chunkSize + ')');
  assert(init.parts === undefined, 'init does not eagerly sign parts');

  const parts = await api(`/api/files/upload/${init.uploadId}/parts`, { token });
  assert(parts.uploadedParts.length === 0, 'no chunks uploaded yet');
  assert(parts.parts.length === parts.totalParts, 'all missing chunks have presigned URLs');

  for (const part of parts.parts) {
    const start = (part.partNumber - 1) * init.chunkSize;
    const chunk = payload.subarray(start, Math.min(size, start + init.chunkSize));
    const response = await fetch(part.url, { method: 'PUT', body: chunk });
    assert(response.ok, 'PUT chunk ' + part.partNumber + ' -> ' + response.status);
  }

  const afterUpload = await api(`/api/files/upload/${init.uploadId}/parts`, { token });
  assert(afterUpload.uploadedParts.length === expectedParts,
    'resume list sees all ' + expectedParts + ' uploaded chunk(s)');
  assert(afterUpload.parts.length === 0, 'no missing chunks remain');

  const completed = await api(`/api/files/upload/${init.uploadId}/complete`, {
    method: 'POST',
    token,
  });
  assert(Number(completed.fileId) === Number(init.fileId), 'complete returns the same fileId');
  assert(Number(completed.size) === size, 'completed object size matches');

  const downloadInfo = await api(`/api/files/${completed.fileId}/url`, { token });
  const downloaded = Buffer.from(await (await fetch(downloadInfo.url)).arrayBuffer());
  const downloadedSha = crypto.createHash('sha256').update(downloaded).digest('hex');
  assert(downloaded.length === size, 'downloaded byte length matches');
  assert(downloadedSha === sha256, 'downloaded SHA-256 matches source');

  const instant = await api('/api/files/init', {
    method: 'POST',
    token,
    body: { fileName: 'smoke-again.bin', size, sha256, contentType: 'application/octet-stream' },
  });
  assert(instant.instant === true, 'second init is an instant upload');
  assert(Number(instant.fileId) === Number(init.fileId), 'instant upload reuses fileId');

  const content = 'smoke-file-' + Date.now();
  const sent = await api(`/api/conversations/${conversationId}/messages`, {
    method: 'POST',
    token,
    body: { clientMsgId: 'file-' + Date.now(), type: 'FILE', content, fileId: completed.fileId },
  });
  assert(sent.seq > 0, 'FILE message accepted with seq=' + sent.seq);
  const persisted = await waitForMessage(token, conversationId, content, 10_000);
  assert(String(persisted.fileId) === String(completed.fileId), 'persisted FILE message references the file');

  console.log('FILE PIPELINE SMOKE TEST PASSED');
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
