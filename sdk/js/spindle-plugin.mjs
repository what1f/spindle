import { createInterface } from 'node:readline';

function write(frame) {
  process.stdout.write(JSON.stringify({ jsonrpc: '2.0', ...frame }) + '\n');
}

function fail(id, code, message) {
  write({ id, error: { code, message } });
}

/** Register IM handlers. Reserve stdout for protocol frames. */
export function defineImPlugin(handlers) {
  const methods = {
    __proto__: null,
    start_inbound: () => ({}),
    ...handlers,
  };
  if (!methods.post_status_note && methods.post_in_thread) {
    methods.post_status_note = ({ thread, title, body }, ctx) => methods.post_in_thread({
      thread,
      message: { text: `**${title}**\n${body}`, mentions: [] },
    }, ctx);
  }
  const ctx = {
    emitInbound(event) {
      write({ method: 'inbound_event', params: event });
    },
  };

  async function dispatch(line) {
    let request;
    try {
      request = JSON.parse(line);
    } catch {
      return fail(null, -32700, 'Parse error');
    }

    if (request?.jsonrpc !== '2.0' || typeof request.method !== 'string' ||
        (Object.hasOwn(request, 'id') && !Number.isSafeInteger(request.id))) {
      return fail(null, -32600, 'Invalid request');
    }
    const { id, method, params = {} } = request;
    if (typeof methods[method] !== 'function') {
      if (id !== undefined) fail(id, -32601, 'Method not found');
      return;
    }
    if (!params || typeof params !== 'object') {
      if (id !== undefined) fail(id, -32602, 'Invalid params');
      return;
    }
    try {
      const result = await methods[method](params, ctx);
      if (id !== undefined) write({ id, result: result ?? {} });
    } catch {
      // Handler exceptions can include credentials or private message content.
      if (id !== undefined) fail(id, -32603, 'Internal error');
    }
  }

  const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
  input.on('line', dispatch);
  return ctx;
}
