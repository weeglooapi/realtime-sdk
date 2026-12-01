import { describe, expect, it, vi } from 'vitest';

import { TokenClient, type TokenClientConfig } from '../../src/token-client';

function clientWith(respond: (url: string, init: RequestInit) => Response | Promise<Response>, overrides: Partial<TokenClientConfig> = {}) {
  const fetch = vi.fn(async (url: string, init: RequestInit) => respond(url, init));
  const client = new TokenClient({
    baseUrl: 'https://realtime.example',
    spaceId: 'space1',
    realtimeId: 'rt1',
    getToken: () => 'member-token',
    fetch: fetch as unknown as typeof globalThis.fetch,
    timeout: 1000,
    ...overrides,
  });
  return { client, fetch };
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/vnd.com.weegloo.v1+json;charset=UTF-8' } });
}

describe('TokenClient', () => {
  it('exchanges the Weegloo token with a bodyless POST and reads the connection token', async () => {
    const { client, fetch } = clientWith(() => json({ token: 't', expiresAt: '2026-12-01T10:00:00.000Z', endpoint: 'wss://cell/connection/websocket' }));

    const token = await client.createConnectionToken();

    expect(token).toEqual({ token: 't', endpoint: 'wss://cell/connection/websocket', subject: undefined });
    const [url, init] = fetch.mock.calls[0]!;
    expect(url).toBe('https://realtime.example/v1/spaces/space1/realtimes/rt1/tokens');
    expect(init.method).toBe('POST');
    expect(init.body).toBeUndefined();
    expect(init.headers).toEqual({ Authorization: 'Bearer member-token' });
  });

  it('reads the subject of the connection token as the connection user id', async () => {
    const payload = Buffer.from(JSON.stringify({ sub: 'member-가', exp: 1 })).toString('base64url');
    const { client } = clientWith(() => json({ token: `e30.${payload}.sig`, endpoint: 'wss://cell' }));

    expect((await client.createConnectionToken()).subject).toBe('member-가');
  });

  it('gives up on an answer whose body stops coming, and on a getToken that does not answer', async () => {
    const stalled = clientWith(
      (_, init) =>
        new Response(new ReadableStream({ start: (controller) => init.signal?.addEventListener('abort', () => controller.error(new Error('aborted'))) }), { status: 200 }),
      { timeout: 30 },
    );
    const silent = clientWith(() => json({}), { getToken: () => new Promise<string>(() => undefined), timeout: 30 });

    await expect(stalled.client.createConnectionToken()).rejects.toMatchObject({ code: 'UNAVAILABLE' });
    await expect(silent.client.createConnectionToken()).rejects.toMatchObject({ code: 'UNAVAILABLE', retryable: true });
  });

  it('asks for subscription tokens with the channels and the access data as JSON', async () => {
    const { client, fetch } = clientWith(() => json({ token: 's', expiresAt: '2026-12-01T10:00:00.000Z', channels: ['room:a'] }));

    const token = await client.createSubscriptionToken(['room:a', 'room:b'], { code: 'x' });

    expect(token.channels).toEqual(['room:a']);
    const [url, init] = fetch.mock.calls[0]!;
    expect(url).toBe('https://realtime.example/v1/spaces/space1/realtimes/rt1/subscription-tokens');
    expect(JSON.parse(init.body as string)).toEqual({ channels: ['room:a', 'room:b'], data: { code: 'x' } });
    expect(init.headers).toEqual({ Authorization: 'Bearer member-token', 'Content-Type': 'application/json' });
  });

  it.each([
    [400, 'BAD_REQUEST', false],
    [401, 'UNAUTHORIZED', false],
    [403, 'FORBIDDEN', false],
    [404, 'NOT_FOUND', false],
    [422, 'BAD_REQUEST', false],
    [429, 'UNAVAILABLE', true],
    [500, 'UNAVAILABLE', true],
    [503, 'UNAVAILABLE', true],
  ])('turns HTTP %i into %s', async (status, code, retryable) => {
    const { client } = clientWith(() => json({ sys: { id: 'x', type: 'T', code: 'WGL403012' }, reason: 'Realtime is suspended.' }, status));

    await expect(client.createConnectionToken()).rejects.toMatchObject({ code, status, retryable, weeglooCode: 'WGL403012', reason: 'Realtime is suspended.' });
  });

  it('fails as UNAVAILABLE when the API cannot be reached or answers without the fields', async () => {
    await expect(clientWith(() => Promise.reject(new TypeError('network'))).client.createConnectionToken()).rejects.toMatchObject({ code: 'UNAVAILABLE', retryable: true });
    await expect(clientWith(() => new Response('<html>', { status: 200 })).client.createConnectionToken()).rejects.toMatchObject({ code: 'UNAVAILABLE' });
    await expect(clientWith(() => json({ token: 't' })).client.createConnectionToken()).rejects.toMatchObject({ code: 'UNAVAILABLE' });
  });

  it('gives up on a request that does not answer in time', async () => {
    const { client } = clientWith((_, init) => new Promise((_, reject) => init.signal?.addEventListener('abort', () => reject(new Error('aborted')))), { timeout: 20 });

    await expect(client.createConnectionToken()).rejects.toMatchObject({ code: 'UNAVAILABLE' });
  });

  it('stops as UNAUTHORIZED without a Weegloo token, and retries when getToken throws', async () => {
    for (const token of [null, undefined, '']) {
      await expect(clientWith(() => json({}), { getToken: () => token }).client.createConnectionToken()).rejects.toMatchObject({ code: 'UNAUTHORIZED', retryable: false });
    }
    const failing = clientWith(() => json({}), { getToken: () => Promise.reject(new Error('refresh failed')) });
    await expect(failing.client.createConnectionToken()).rejects.toMatchObject({ code: 'UNAVAILABLE', retryable: true });
    expect(failing.fetch).not.toHaveBeenCalled();
  });

  it('never puts the Weegloo token in an error', async () => {
    const { client } = clientWith(() => json({ reason: 'no' }, 401), { getToken: () => 'SECRET-TOKEN' });

    const error = await client.createConnectionToken().catch((e: unknown) => e);

    expect(JSON.stringify(error, Object.getOwnPropertyNames(error))).not.toContain('SECRET-TOKEN');
  });
});
