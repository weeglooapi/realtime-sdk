import { afterEach, describe, expect, it, vi } from 'vitest';

import { WeeglooRealtime, type RealtimeOptions } from '../../src';

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status });
}

function realtimeWith(fetch: (url: string) => Promise<Response>, overrides: Partial<RealtimeOptions> = {}) {
  return new WeeglooRealtime({ spaceId: 'space1', realtimeId: 'rt1', token: 'member-token', fetch: fetch as unknown as typeof globalThis.fetch, ...overrides });
}

function record(realtime: WeeglooRealtime) {
  const events: Array<[string, unknown]> = [];
  for (const event of ['connecting', 'connected', 'disconnected', 'error'] as const) {
    realtime.on(event, (context: unknown) => events.push([event, context]));
  }
  return events;
}

describe('WeeglooRealtime', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('refuses options it cannot work with', () => {
    expect(() => realtimeWith(vi.fn(), { spaceId: 'a/b' })).toThrowError(expect.objectContaining({ code: 'BAD_REQUEST' }));
    expect(() => realtimeWith(vi.fn(), { token: undefined })).toThrowError(expect.objectContaining({ code: 'BAD_REQUEST' }));
    expect(() => realtimeWith(vi.fn(), { timeout: 1000 })).toThrowError(expect.objectContaining({ code: 'BAD_REQUEST' }));
  });

  it('keeps channels subscribed before connecting, one per name', () => {
    const realtime = realtimeWith(vi.fn());

    const channel = realtime.subscribe('chat:room', { data: { nick: 'kim' } });

    expect(channel.status).toBe('subscribing');
    expect(realtime.channel('chat:room')).toBe(channel);
    expect(realtime.channels()).toEqual([channel]);
    expect(() => realtime.subscribe('chat:room')).toThrowError(expect.objectContaining({ code: 'ALREADY_SUBSCRIBED' }));
    expect(() => realtime.subscribe('room')).toThrowError(expect.objectContaining({ code: 'INVALID_CHANNEL' }));
    expect(() => realtime.subscribe('chat:big', { data: 'x'.repeat(5000) })).toThrowError(expect.objectContaining({ code: 'TOO_LARGE' }));
  });

  it('lets a channel be subscribed again once it ended', () => {
    const realtime = realtimeWith(vi.fn());
    const first = realtime.subscribe('chat:room');

    first.unsubscribe();

    expect(realtime.channel('chat:room')).toBeUndefined();
    expect(realtime.subscribe('chat:room')).not.toBe(first);
  });

  it('refuses to send to a channel it is not in', async () => {
    await expect(realtimeWith(vi.fn()).send('chat:room', 'x')).rejects.toMatchObject({ code: 'NOT_SUBSCRIBED' });
  });

  it('stops when the token exchange is refused', async () => {
    const realtime = realtimeWith(async () => json({ sys: { code: 'WGL403012' }, reason: 'suspended' }, 403));
    const events = record(realtime);

    await expect(realtime.connect()).rejects.toMatchObject({ code: 'FORBIDDEN', weeglooCode: 'WGL403012' });

    expect(realtime.status).toBe('disconnected');
    expect(events).toEqual([
      ['connecting', { code: 0, reason: 'connect called' }],
      ['disconnected', { code: 1, reason: 'suspended', error: expect.objectContaining({ code: 'FORBIDDEN' }) }],
    ]);
  });

  it('lets a disconnected listener connect again without the earlier failure', async () => {
    const fetch = vi.fn(async () => json({ reason: 'suspended' }, 403));
    const realtime = realtimeWith(fetch);
    let again: Promise<void> | undefined;
    realtime.once('disconnected', () => {
      again = realtime.connect();
    });

    const firstError: unknown = await realtime.connect().catch((error: unknown) => error);
    const againError: unknown = await again?.catch((error: unknown) => error);

    expect(firstError).toMatchObject({ code: 'FORBIDDEN' });
    expect(againError).toMatchObject({ code: 'FORBIDDEN' });
    expect(againError).not.toBe(firstError);
    expect(fetch).toHaveBeenCalledTimes(2);
  });

  it('stops on a setup that cannot connect, and connects again without throwing', async () => {
    const fetch = vi.fn(async () => json({ token: 't', endpoint: 'http://127.0.0.1:1/connection' }));
    const realtime = realtimeWith(fetch);

    await expect(realtime.connect()).rejects.toMatchObject({ code: 'BAD_REQUEST', retryable: false });
    const again = realtime.connect();

    await expect(again).rejects.toMatchObject({ code: 'BAD_REQUEST' });
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(realtime.status).toBe('disconnected');
  });

  it('retries a token exchange that failed for a while, reporting each failure', async () => {
    vi.useFakeTimers();
    const fetch = vi.fn().mockResolvedValueOnce(json({}, 503)).mockResolvedValueOnce(json({}, 503)).mockResolvedValue(json({ reason: 'no' }, 401));
    const realtime = realtimeWith(fetch);
    const events = record(realtime);

    const connecting = realtime.connect();
    const outcome = connecting.catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(60000);

    expect(await outcome).toMatchObject({ code: 'UNAUTHORIZED' });
    expect(fetch).toHaveBeenCalledTimes(3);
    expect(events.filter(([event]) => event === 'error')).toHaveLength(2);
  });

  it('stops connecting when disconnected during the token exchange', async () => {
    let answer: (response: Response) => void = () => undefined;
    const realtime = realtimeWith(() => new Promise((resolve) => (answer = resolve)));
    const events = record(realtime);

    const connecting = realtime.connect();
    realtime.disconnect();
    answer(json({ token: 't', expiresAt: new Date(Date.now() + 60000).toISOString(), endpoint: 'ws://127.0.0.1:1/connection/websocket' }));

    await expect(connecting).rejects.toMatchObject({ code: 'DISCONNECTED' });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(realtime.status).toBe('disconnected');
    expect(events.map(([event]) => event)).toEqual(['connecting', 'disconnected']);
  });
});
