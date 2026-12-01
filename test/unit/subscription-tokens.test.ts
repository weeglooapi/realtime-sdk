import { UnauthorizedError } from 'centrifuge/build/protobuf';
import { describe, expect, it, vi } from 'vitest';

import { RealtimeError } from '../../src/errors';
import { SubscriptionTokenBatcher } from '../../src/subscription-tokens';
import type { SubscriptionToken, TokenClient } from '../../src/token-client';

function batcherWith(answer: (channels: string[], data: unknown) => Promise<SubscriptionToken>) {
  const createSubscriptionToken = vi.fn(answer);
  const refusals: Array<[string, RealtimeError]> = [];
  const batcher = new SubscriptionTokenBatcher({ createSubscriptionToken } as unknown as TokenClient, (channel, error) => refusals.push([channel, error]));
  return { batcher, createSubscriptionToken, refusals };
}

const allowAll = async (channels: string[]): Promise<SubscriptionToken> => ({ token: `token-of-${channels.join(',')}`, expiresAt: new Date(), channels });

describe('SubscriptionTokenBatcher', () => {
  it('asks once for the channels wanted in the same turn', async () => {
    const { batcher, createSubscriptionToken } = batcherWith(allowAll);

    const tokens = await Promise.all(['room:a', 'room:b', 'room:c'].map((channel) => batcher.request(channel, undefined)));

    expect(createSubscriptionToken).toHaveBeenCalledTimes(1);
    expect(createSubscriptionToken).toHaveBeenCalledWith(['room:a', 'room:b', 'room:c'], undefined);
    expect(new Set(tokens)).toEqual(new Set(['token-of-room:a,room:b,room:c']));
  });

  it('asks separately for different access data', async () => {
    const { batcher, createSubscriptionToken } = batcherWith(allowAll);

    await Promise.all([batcher.request('room:a', { code: 1 }), batcher.request('room:b', { code: 2 }), batcher.request('room:c', { code: 1 })]);

    expect(createSubscriptionToken).toHaveBeenCalledTimes(2);
    expect(createSubscriptionToken).toHaveBeenCalledWith(['room:a', 'room:c'], { code: 1 });
    expect(createSubscriptionToken).toHaveBeenCalledWith(['room:b'], { code: 2 });
  });

  it('asks per namespace, so one refused namespace does not fail the others', async () => {
    const { batcher, createSubscriptionToken } = batcherWith(async (channels) => {
      if (channels.some((channel) => channel.startsWith('typo:'))) throw new RealtimeError('NOT_FOUND', 'no namespace', { status: 404 });
      return allowAll(channels);
    });

    const [room, typo] = await Promise.allSettled([batcher.request('room:a', undefined), batcher.request('typo:a', undefined)]);

    expect(createSubscriptionToken).toHaveBeenCalledTimes(2);
    expect(room.status).toBe('fulfilled');
    expect(typo.status === 'rejected' && typo.reason).toBeInstanceOf(UnauthorizedError);
  });

  it('asks at 20 channels without waiting, and names a channel asked twice once', async () => {
    const { batcher, createSubscriptionToken } = batcherWith(allowAll);
    const channels = Array.from({ length: 21 }, (_, i) => `room:${i}`);

    await Promise.all(['room:0', ...channels].map((channel) => batcher.request(channel, undefined)));

    expect(createSubscriptionToken.mock.calls.map(([asked]) => asked.length)).toEqual([20, 1]);
  });

  it('refuses as unauthorized the channels the access Script left out', async () => {
    const { batcher, refusals } = batcherWith(async () => ({ token: 't', expiresAt: new Date(), channels: ['room:a'] }));

    const [allowed, refused] = await Promise.allSettled([batcher.request('room:a', undefined), batcher.request('room:b', undefined)]);

    expect(allowed).toEqual({ status: 'fulfilled', value: 't' });
    expect(refused.status === 'rejected' && refused.reason).toBeInstanceOf(UnauthorizedError);
    expect(refusals.map(([channel, error]) => [channel, error.code])).toEqual([['room:b', 'FORBIDDEN']]);
  });

  it('refuses every channel of a final failure, and passes a temporary one on for retry', async () => {
    const final = batcherWith(() => Promise.reject(new RealtimeError('FORBIDDEN', 'no', { status: 403 })));
    const temporary = batcherWith(() => Promise.reject(new RealtimeError('UNAVAILABLE', 'down', { status: 503 })));

    await expect(final.batcher.request('room:a', undefined)).rejects.toBeInstanceOf(UnauthorizedError);
    expect(final.refusals.map(([channel, error]) => [channel, error.status])).toEqual([['room:a', 403]]);
    await expect(temporary.batcher.request('room:a', undefined)).rejects.toMatchObject({ code: 'UNAVAILABLE' });
    expect(temporary.refusals).toEqual([]);
  });
});
