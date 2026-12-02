import { encode } from '@msgpack/msgpack';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { WeeglooRealtime, type RealtimeChannel, type RealtimeOptions } from '../../src';
import { InMemoryGateway, publicationPush, serverUnsubscribePush, settled, subscribePush, unsubscribePush, type Fields } from './in-memory-gateway';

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

const ROOM = 'rt1:chat:room';
const opened: WeeglooRealtime[] = [];

/** A client that connects through the gateway. */
function realtimeThrough(gateway: InMemoryGateway): WeeglooRealtime {
  const realtime = realtimeWith(async () => json({ token: 't', endpoint: 'ws://gateway.test/connection/websocket' }), { websocket: gateway.WebSocket });
  opened.push(realtime);
  return realtime;
}

function disconnectAll(): void {
  vi.useRealTimers();
  for (const realtime of opened.splice(0)) {
    realtime.disconnect();
  }
}

function recordChannel(channel: RealtimeChannel) {
  const events: Array<[string, ...unknown[]]> = [];
  for (const event of ['state', 'message', 'subscribing', 'subscribed', 'unsubscribed', 'error'] as const) {
    channel.on(event, (...args: unknown[]) => events.push([event, ...args]));
  }
  return events;
}

/** A client the gateway put in chat:room at offset 5 of epoch e1 with members 2, then gave the messages at 6 and 7. */
async function inRoomAt7(gateway: InMemoryGateway) {
  const realtime = realtimeThrough(gateway);
  await realtime.connect();
  await gateway.push(
    subscribePush(ROOM, { offset: 5, epoch: 'e1' }, encode({ members: 2 })),
    publicationPush(ROOM, encode('a'), 6),
    publicationPush(ROOM, encode('b'), 7),
  );
  const channel = realtime.channel('chat:room');
  if (!channel) {
    throw new Error('the client is not in chat:room');
  }
  return { realtime, channel };
}

/** What the gateway writes to resync a server-side subscription: its ServerMessage, then the unsubscribe. */
const resync = [serverUnsubscribePush(ROOM, 2500, 'resync'), unsubscribePush(ROOM, 2500, 'resync')];

describe('WeeglooRealtime — a server-side resync', () => {
  afterEach(disconnectAll);

  it('keeps the channel and its state when the subscription after the resync continues the stream', async () => {
    const gateway = new InMemoryGateway();
    const { realtime, channel } = await inRoomAt7(gateway);
    const events = recordChannel(channel);

    await gateway.push(...resync);
    expect(channel.status).toBe('subscribing');
    expect(realtime.channels()).toEqual([channel]);
    await gateway.push(subscribePush(ROOM, { offset: 7, epoch: 'e1' }, encode({ members: 9 })), publicationPush(ROOM, encode('c'), 8));

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 2500, reason: 'resync' }],
      ['subscribed', { channel: 'chat:room', recovered: true }],
      ['message', 'c', { channel: 'chat:room', offset: 8 }],
    ]);
    expect(channel.joinData).toEqual({ members: 2 });
    expect(realtime.channels()).toEqual([channel]);
  });

  it('rebuilds the state from the join data before the messages when the subscription after the resync does not continue the stream', async () => {
    const gateway = new InMemoryGateway();
    const { channel } = await inRoomAt7(gateway);
    const events = recordChannel(channel);

    await gateway.push(
      ...resync,
      subscribePush(ROOM, { offset: 10, epoch: 'e1' }, encode({ members: 9 })),
      publicationPush(ROOM, encode('k'), 11),
      publicationPush(ROOM, encode('l'), 12),
    );

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 2500, reason: 'resync' }],
      ['state', { members: 9 }, { channel: 'chat:room', resubscribed: true }],
      ['subscribed', { channel: 'chat:room', recovered: false }],
      ['message', 'k', { channel: 'chat:room', offset: 11 }],
      ['message', 'l', { channel: 'chat:room', offset: 12 }],
    ]);
    expect(channel.joinData).toEqual({ members: 9 });
  });

  it('ends the channel with 2500 when the gateway does not subscribe the connection again within 10 s', async () => {
    const gateway = new InMemoryGateway();
    const { realtime, channel } = await inRoomAt7(gateway);
    const events = recordChannel(channel);
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });

    await gateway.push(...resync);
    vi.advanceTimersByTime(9_999);
    expect(realtime.channel('chat:room')).toBe(channel);
    vi.advanceTimersByTime(1);

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 2500, reason: 'resync' }],
      ['unsubscribed', { channel: 'chat:room', code: 2500, reason: 'resync' }],
    ]);
    expect(realtime.channel('chat:room')).toBeUndefined();
  });

  it.each<[string, Fields[], { code: number; reason: string }]>([
    ['a removal (2000)', [serverUnsubscribePush(ROOM, 2000, 'kicked'), unsubscribePush(ROOM, 2000, 'kicked')], { code: 2000, reason: 'kicked' }],
    [
      'a deleted namespace (2100)',
      [serverUnsubscribePush(ROOM, 2100, 'namespace deleted'), unsubscribePush(ROOM, 2100, 'namespace deleted')],
      { code: 2100, reason: 'namespace deleted' },
    ],
    ['an unsubscribe from a gateway that sends no code', [serverUnsubscribePush(ROOM, 0, 'kicked'), unsubscribePush(ROOM, 2000, 'kicked')], { code: 2000, reason: 'kicked' }],
    ['an unsubscribe the gateway did not mark', [unsubscribePush(ROOM, 2500, 'resync failed')], { code: 2000, reason: 'unsubscribed by the server' }],
  ])('ends the channel at once on %s', async (_, pushes, ended) => {
    const gateway = new InMemoryGateway();
    const { realtime, channel } = await inRoomAt7(gateway);
    const events = recordChannel(channel);

    await gateway.push(...pushes);

    expect(events).toEqual([['unsubscribed', { channel: 'chat:room', ...ended }]]);
    expect(realtime.channel('chat:room')).toBeUndefined();
  });
});

describe('WeeglooRealtime — client-side subscriptions that bring messages', () => {
  afterEach(disconnectAll);

  /** A client subscribed to chat:room, whose subscribe commands the gateway answers with replies, in order. */
  async function subscribedWith(gateway: InMemoryGateway, replies: Fields[]) {
    gateway.onSubscribe = () => replies.shift() ?? {};
    const realtime = realtimeThrough(gateway);
    const channel = realtime.subscribe('chat:room');
    const events = recordChannel(channel);
    await realtime.connect();
    await settled();
    return { channel, events };
  }

  const at5 = { recoverable: true, positioned: true, epoch: 'e1', offset: 5, data: encode({ members: 2 }) };

  it('keeps the join data of a new subscription and gives the messages it brings after it', async () => {
    const { events } = await subscribedWith(new InMemoryGateway(), [
      { ...at5, publications: [{ data: encode('a'), offset: 6 }, { data: encode('b'), offset: 7 }] },
    ]);

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 0, reason: 'subscribe called' }],
      ['state', { members: 2 }, { channel: 'chat:room', resubscribed: false }],
      ['subscribed', { channel: 'chat:room', recovered: false }],
      ['message', 'a', { channel: 'chat:room', offset: 6 }],
      ['message', 'b', { channel: 'chat:room', offset: 7 }],
    ]);
  });

  it.each([2500, 2999])('subscribes again on code %i, and gives the state from the join data before the messages when that could not recover', async (code) => {
    const gateway = new InMemoryGateway();
    const { channel, events } = await subscribedWith(gateway, [
      at5,
      {
        ...at5,
        offset: 10,
        wasRecovering: true,
        recovered: false,
        data: encode({ members: 9 }),
        publications: [{ data: encode('k'), offset: 11 }, { data: encode('l'), offset: 12 }],
      },
    ]);
    events.length = 0;

    await gateway.push(unsubscribePush(ROOM, code, 'resync'));

    expect(gateway.subscribes()[1]).toMatchObject({ channel: ROOM, recover: true, offset: 5, epoch: 'e1' });
    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code, reason: 'resync' }],
      ['state', { members: 9 }, { channel: 'chat:room', resubscribed: true }],
      ['subscribed', { channel: 'chat:room', recovered: false }],
      ['message', 'k', { channel: 'chat:room', offset: 11 }],
      ['message', 'l', { channel: 'chat:room', offset: 12 }],
    ]);
    expect(channel.joinData).toEqual({ members: 9 });
  });

  it('keeps the state when the subscription after a resync recovered', async () => {
    const gateway = new InMemoryGateway();
    const { channel, events } = await subscribedWith(gateway, [
      at5,
      { ...at5, wasRecovering: true, recovered: true, data: encode({ members: 9 }), publications: [{ data: encode('a'), offset: 6 }, { data: encode('b'), offset: 7 }] },
    ]);
    events.length = 0;

    await gateway.push(unsubscribePush(ROOM, 2500, 'resync'));

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 2500, reason: 'resync' }],
      ['subscribed', { channel: 'chat:room', recovered: true }],
      ['message', 'a', { channel: 'chat:room', offset: 6 }],
      ['message', 'b', { channel: 'chat:room', offset: 7 }],
    ]);
    expect(channel.joinData).toEqual({ members: 2 });
  });
});
