// Run with Node 18+ or Bun. Set SPINDLE_PLUGIN_HTTP_PORT to enable the local
// harness. Set SPINDLE_WEBHOOK_URL to receive outbound { method, params }
// events. Generated thread and message IDs correlate posts with later updates.
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { defineImPlugin } from '../spindle-plugin.mjs';

const platform = 'plugin';
const port = process.env.SPINDLE_PLUGIN_HTTP_PORT;
const webhook = process.env.SPINDLE_WEBHOOK_URL;
const state = { threads: [], messages: [], streams: [], approvals: [], questions: [] };
const eventTypes = new Set(['thread_message', 'approval_action', 'question_answered']);

async function publish(method, params) {
  if (!webhook) {
    if (port === undefined) throw new Error('No delivery destination configured');
    return;
  }
  const response = await fetch(webhook, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ method, params }),
    signal: AbortSignal.timeout(15_000),
  });
  await response.body?.cancel();
  if (!response.ok) throw new Error('Webhook delivery failed');
}

async function post(collection, method, params) {
  const message_id = randomUUID();
  const record = { ...params, message_id };
  await publish(method, record);
  if (port !== undefined) collection.push(record);
  return { message_id };
}

async function update(collection, method, params) {
  const record = collection.find((item) => item.message_id === params.message_id);
  if (port !== undefined && !record) throw new Error('Message not found');
  await publish(method, params);
  if (record) Object.assign(record, params);
  return {};
}

async function serve(request, response, ctx) {
  if (request.method === 'GET' && request.url === '/state') {
    response.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(state));
    return;
  }
  if (request.method !== 'POST' || request.url !== '/inbound') {
    response.writeHead(404).end();
    return;
  }
  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    size += chunk.length;
    if (size > 1024 * 1024) {
      response.writeHead(413).end();
      return;
    }
    chunks.push(chunk);
  }
  let event;
  try {
    event = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    response.writeHead(400).end();
    return;
  }
  if (!eventTypes.has(event?.type)) {
    response.writeHead(400).end();
    return;
  }
  ctx.emitInbound(event);
  response.writeHead(202).end();
}

let listening;
function startInbound(ctx) {
  if (port === undefined) return {};
  if (!listening) {
    const server = createServer((req, res) => {
      serve(req, res, ctx).catch(() => res.destroy());
    });
    const ready = once(server, 'listening');
    server.listen(Number(port), '127.0.0.1');
    server.unref(); // Let the child exit when the host closes stdin.
    listening = ready.then(() => ({})).catch((error) => {
      listening = undefined;
      throw error;
    });
  }
  return listening;
}

defineImPlugin({
  bot_identity: () => ({ platform, bot_id: 'http-im', bot_name: 'Webhook' }),
  start_inbound: (_, ctx) => startInbound(ctx),
  async create_thread(params) {
    const { target, existing_topic_group_id } = params;
    const root = randomUUID();
    const thread = {
      platform,
      chat_id: target.kind === 'group' ? target.chat_id : existing_topic_group_id ?? target.owner_open_id,
      root_message_id: root,
      thread_id: root,
    };
    const record = { ...params, thread };
    await publish('create_thread', record);
    if (port !== undefined) state.threads.push(record);
    return thread;
  },
  post_in_thread: (params) => post(state.messages, 'post_in_thread', params),
  start_stream_card: (params) => post(state.streams, 'start_stream_card', { ...params, markdown: params.initial_markdown }),
  stream_update: (params) => update(state.streams, 'stream_update', params),
  stream_finish: (params) => update(state.streams, 'stream_finish', params),
  post_approval_card: (params) => post(state.approvals, 'post_approval_card', params),
  update_approval_card: (params) => update(state.approvals, 'update_approval_card', params),
  post_question_card: (params) => post(state.questions, 'post_question_card', params),
  update_question_card: (params) => update(state.questions, 'update_question_card', params),
});
