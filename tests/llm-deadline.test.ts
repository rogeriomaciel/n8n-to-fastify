import { afterEach, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { runLlmCompletion, type LlmProvider } from '../src/runtime/llm';

const envNames = ['N8N_TO_FASTIFY_MODEL_DEADLINE_MS', 'LLM_BASE_URL', 'OPENAI_API_KEY', 'GEMINI_API_KEY'];
const priorEnv = Object.fromEntries(envNames.map((name) => [name, process.env[name]]));
const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
  for (const name of envNames) {
    if (priorEnv[name] === undefined) delete process.env[name];
    else process.env[name] = priorEnv[name];
  }
});

const completion = { choices: [{ message: { content: 'ok' } }] };

// Captures the fetch options of one completion call without any network access.
async function capturedSignal(provider: LlmProvider): Promise<AbortSignal | undefined> {
  let init: RequestInit | undefined;
  globalThis.fetch = (async (_url: unknown, options?: RequestInit) => {
    init = options;
    return Response.json({ ...completion, content: [{ type: 'text', text: 'ok' }], candidates: [{ content: { parts: [{ text: 'ok' }] } }] });
  }) as typeof fetch;
  const result = await runLlmCompletion({ provider, model: 'test-model', prompt: 'Hello' });
  expect(result.text).toBe('ok');
  return init?.signal ?? undefined;
}

// Answers chat completions after `delays[n]` ms for the n-th request; `null` stalls until the client gives up.
function chatServer(delays: Array<number | null>) {
  let calls = 0;
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(request) {
      const delay = calls < delays.length ? delays[calls] : 0;
      calls++;
      if (delay === null) {
        await new Promise((resolve) => {
          request.signal.addEventListener('abort', resolve);
          setTimeout(resolve, 1_000);
        });
      } else {
        await Bun.sleep(delay);
      }
      return Response.json(completion);
    },
  });
  return { server, calls: () => calls };
}

test('LLM requests carry no abort signal when no deadline is configured', async () => {
  delete process.env.N8N_TO_FASTIFY_MODEL_DEADLINE_MS;
  process.env.GEMINI_API_KEY = 'test-key';
  for (const provider of ['openai', 'anthropic', 'gemini', 'groq'] as const) {
    expect(await capturedSignal(provider)).toBeUndefined();
  }
});

test('LLM requests ignore deadlines that are not positive integers within timer range', async () => {
  for (const value of ['', '0', '-5', '1.5', '1e3', ' 100', '2147483648', 'abc']) {
    process.env.N8N_TO_FASTIFY_MODEL_DEADLINE_MS = value;
    expect(await capturedSignal('openai')).toBeUndefined();
  }
  process.env.N8N_TO_FASTIFY_MODEL_DEADLINE_MS = '2147483647';
  expect(await capturedSignal('openai')).toBeInstanceOf(AbortSignal);
});

test('every provider passes the configured deadline to its completion request', async () => {
  process.env.N8N_TO_FASTIFY_MODEL_DEADLINE_MS = '1000';
  process.env.GEMINI_API_KEY = 'test-key';
  for (const provider of ['openai', 'anthropic', 'gemini', 'groq'] as const) {
    const signal = await capturedSignal(provider);
    expect(signal).toBeInstanceOf(AbortSignal);
    expect(signal?.aborted).toBe(false);
  }
});

test('a stalled completion aborts at the deadline and the next call gets a fresh deadline', async () => {
  const { server, calls } = chatServer([null, 60]);
  process.env.LLM_BASE_URL = new URL('/v1', server.url).href;
  process.env.OPENAI_API_KEY = 'test-key';
  process.env.N8N_TO_FASTIFY_MODEL_DEADLINE_MS = '100';
  try {
    const started = performance.now();
    await expect(runLlmCompletion({ provider: 'openai', model: 'test-model', prompt: 'Hello' }))
      .rejects.toMatchObject({ name: 'TimeoutError' });
    expect(performance.now() - started).toBeLessThan(900);
    const result = await runLlmCompletion({ provider: 'openai', model: 'test-model', prompt: 'Hello' });
    expect(result.text).toBe('ok');
    expect(calls()).toBe(2);
  } finally {
    await server.stop(true);
  }
});

test('a completion that answers within the deadline is unaffected', async () => {
  const { server } = chatServer([20]);
  process.env.LLM_BASE_URL = new URL('/v1', server.url).href;
  process.env.OPENAI_API_KEY = 'test-key';
  process.env.N8N_TO_FASTIFY_MODEL_DEADLINE_MS = '1000';
  try {
    const result = await runLlmCompletion({ provider: 'openai', model: 'test-model', prompt: 'Hello' });
    expect(result).toEqual({ text: 'ok', model: 'test-model', provider: 'openai', usage: undefined });
  } finally {
    await server.stop(true);
  }
});

test('Retry On Fail re-runs a chain whose completion missed the deadline', async () => {
  const dir = mkdtempSync(path.join(tmpdir(), 'n2f-llm-deadline-'));
  const { server, calls } = chatServer([null, 0]);
  process.env.LLM_BASE_URL = new URL('/v1', server.url).href;
  process.env.OPENAI_API_KEY = 'test-key';
  process.env.N8N_TO_FASTIFY_MODEL_DEADLINE_MS = '100';
  try {
    const file = path.join(dir, 'chain.json');
    const service = path.join(dir, 'service');
    writeFileSync(file, JSON.stringify({
      nodes: [{
        name: 'Chain', type: '@n8n/n8n-nodes-langchain.chainLlm', typeVersion: 1,
        retryOnFail: true, maxTries: 2, waitBetweenTries: 0,
        parameters: { model: 'test-model', prompt: 'Hello' },
      }],
    }));
    const compile = Bun.spawnSync([process.execPath, path.resolve('bin/cli.ts'), 'compile', file, '--out', service]);
    expect(compile.exitCode).toBe(0);
    const { workflow_chain } = await import(path.join(service, 'workflows', 'chain.ts'));
    const result = await workflow_chain([{ json: {} }]);
    expect(result.items).toEqual([{ json: { text: 'ok', model: 'test-model', usage: undefined } }]);
    expect(calls()).toBe(2);
  } finally {
    await server.stop(true);
    rmSync(dir, { recursive: true, force: true });
  }
});
