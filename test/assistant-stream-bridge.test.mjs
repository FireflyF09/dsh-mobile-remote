import test from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { apply } from '../lib/index.js';

class Request extends EventEmitter {
  constructor(path, method = 'GET', token = '0123456789abcdef') {
    super(); this.url = path; this.method = method; this.complete = true;
    this.headers = { host: '127.0.0.1', 'x-mobile-token': token, 'content-type': 'application/json' };
    this.socket = { remoteAddress: '127.0.0.1' };
  }
}
class Response extends EventEmitter {
  constructor() { super(); this.chunks = []; }
  writeHead(code) { this.statusCode = code; this.headersSent = true; }
  write(chunk) { this.chunks.push(String(chunk)); return true; }
  end(chunk = '') { this.chunks.push(String(chunk)); this.emit('finish'); }
  destroy() { this.emit('close'); }
  frames() { return this.chunks.flatMap(s => s.split('\n').filter(l => l.startsWith('data: ')).map(l => JSON.parse(l.slice(6)))); }
}
function harness(t) {
  const handlers = new Map(), routes = [];
  const session = { id: 's', title: 'Task', header: { title: 'Task' } };
  const services = new Map([['sessions', new Map([['s', session]])]]);
  const ctx = {
    webServer: { host: '127.0.0.1', port: 43441, register(route) { routes.push(route); return () => {}; } },
    get: key => services.get(key), provide: (key, value) => services.set(key, value),
    logger: { info() {}, warn() {}, debug() {} }, inject() {}, waterfall: async () => 'unavailable',
    effect: callback => callback(),
    on: (name, callback, options) => {
      // Keep one listener per event for this harness; the plugin registers one each.
      handlers.set(name, callback);
      return () => {};
    },
  };
  const dispose = apply(ctx, { path: '/m', authToken: '0123456789abcdef', cookieName: 'dsh_mobile_token',
    maxConnections: 5, trustedHosts: [], pushUrls: [], pushCooldownMs: 0, doneGraceMs: 1,
    rateLimit: {}, lanBridge: { enabled: false }, approvalMode: 'both',
    pendingTimeoutMs: 60_000, offlineHoldMs: 60_000, pushApprovalGraceMs: 0, warmUpOnStart: false });
  t.after(() => dispose?.());
  const route = routes.find(r => r.path === '/m/api').handler;
  return { route, handlers };
}

test('DSH 0.3 agent/assistant-stream frames bridge to assistant/live-chunk SSE events', async t => {
  const h = harness(t);
  const stream = new Response();
  h.route(new Request('/m/api/events'), stream);
  const emit = h.handlers.get('agent/assistant-stream');
  assert.equal(typeof emit, 'function');
  const session = { id: 's', header: { cwd: '/tmp' }, seq: 10, snapshotEvents() { return []; } };
  const agent = { id: 'session:s', session };
  emit({ agent, frame: { type: 'start', attemptId: 's:1', revision: 1, turn: 2, step: 3 } });
  emit({ agent, frame: { type: 'chunk', attemptId: 's:1', revision: 2, index: 0, time: 111,
    chunk: { type: 'text-delta', index: 0, text: 'hello' } } });
  emit({ agent, frame: { type: 'chunk', attemptId: 's:1', revision: 3, index: 1, time: 112,
    chunk: { type: 'reasoning-delta', index: 0, text: 'think' } } });
  emit({ agent, frame: { type: 'chunk', attemptId: 's:1', revision: 4, index: 2, time: 113,
    chunk: { type: 'tool-call-delta', index: 0, id: 'call_1', name: 'bash', argumentsDelta: '{"cmd":' } } });
  // Duplicate/out-of-order revision and post-end chunks must be ignored.
  emit({ agent, frame: { type: 'chunk', attemptId: 's:1', revision: 4, index: 2, time: 114,
    chunk: { type: 'text-delta', index: 0, text: 'stale' } } });
  emit({ agent, frame: { type: 'end', attemptId: 's:1', revision: 5, index: 3, outcome: { kind: 'abandoned' } } });
  emit({ agent, frame: { type: 'chunk', attemptId: 's:1', revision: 6, index: 4, time: 115,
    chunk: { type: 'text-delta', index: 0, text: 'after-end' } } });

  const live = stream.frames()
    .filter(f => f.type === 'session/event' && f.event?.type === 'assistant/live-chunk')
    .map(f => f.event);
  assert.equal(live.length, 3);
  assert.deepEqual(live[0].data, { turn: 2, step: 3, text: 'hello' });
  assert.deepEqual(live[1].data, { turn: 2, step: 3, reasoning: true, text: 'think' });
  assert.deepEqual(live[2].data, {
    turn: 2, step: 3, callId: 'call_1', toolCall: 'bash', argumentsDelta: '{"cmd":',
  });
  assert.equal(live[0].time, 111);
});

test('a new attempt start replaces the tracked turn/step; mismatched attemptIds are ignored', async t => {
  const h = harness(t);
  const stream = new Response();
  h.route(new Request('/m/api/events'), stream);
  const emit = h.handlers.get('agent/assistant-stream');
  const session = { id: 's', header: { cwd: '/tmp' }, seq: 10, snapshotEvents() { return []; } };
  const agent = { id: 'session:s', session };
  emit({ agent, frame: { type: 'chunk', attemptId: 's:1', revision: 2, index: 0, time: 1,
    chunk: { type: 'text-delta', index: 0, text: 'no-start' } } });
  emit({ agent, frame: { type: 'start', attemptId: 's:2', revision: 1, turn: 4, step: 1 } });
  emit({ agent, frame: { type: 'chunk', attemptId: 's:1', revision: 3, index: 1, time: 2,
    chunk: { type: 'text-delta', index: 0, text: 'wrong-attempt' } } });
  emit({ agent, frame: { type: 'chunk', attemptId: 's:2', revision: 2, index: 0, time: 3,
    chunk: { type: 'text-delta', index: 0, text: 'world' } } });
  const live = stream.frames()
    .filter(f => f.type === 'session/event' && f.event?.type === 'assistant/live-chunk')
    .map(f => f.event);
  assert.equal(live.length, 1);
  assert.deepEqual(live[0].data, { turn: 4, step: 1, text: 'world' });
});
