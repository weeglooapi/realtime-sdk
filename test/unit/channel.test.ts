import { createHash } from 'node:crypto';

import { encode } from '@msgpack/msgpack';
import type { StreamPosition } from 'centrifuge/build/protobuf';
import protobuf from 'protobufjs';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { RealtimeChannel, type ChannelHost, type ChannelSubscription, type MessageContext } from '../../src/channel';
import { PayloadCodec } from '../../src/codec';
import { RealtimeError } from '../../src/errors';

const root = protobuf.parse(`
  syntax = "proto3";
  message ClientSend { string channel = 1; string message_id = 2; bytes data = 3; bytes message_salt = 4; }
  message ClientSendReply { int32 status = 1; bytes data = 2; string reason = 3; }
`).root;
const ClientSend = root.lookupType('ClientSend');
const ClientSendReply = root.lookupType('ClientSendReply');

function hostWith(rpcReply?: { status: number }, overrides: Partial<ChannelHost> = {}) {
  const rpc = vi.fn(async (_method: string, _request: Uint8Array) => ({
    data: rpcReply ? ClientSendReply.encode(ClientSendReply.create(rpcReply)).finish() : new Uint8Array(0),
  }));
  const released: RealtimeChannel[] = [];
  const host: ChannelHost = {
    codec: new PayloadCodec(false),
    timeout: 200,
    isDisconnected: () => false,
    userId: () => 'u1',
    centrifuge: () => ({ rpc }) as never,
    subscriptionToken: async () => 'token',
    release: (channel) => released.push(channel),
    ...overrides,
  };
  return { host, rpc, released };
}

/** The message ids of the sends the channel made, in order. */
function sentMessageIds(rpc: ReturnType<typeof hostWith>['rpc']): string[] {
  return rpc.mock.calls.map(([, request]) => (ClientSend.decode(request) as unknown as { messageId: string }).messageId);
}

/** The tags the engine puts on the publications that answer the sends the channel made, in order. */
function resultTagsOf(rpc: ReturnType<typeof hostWith>['rpc']): string[] {
  return rpc.mock.calls.map(([, request]) => {
    const { messageId, messageSalt } = ClientSend.decode(request) as unknown as { messageId: string; messageSalt: Uint8Array };
    return createHash('sha256').update(messageSalt).update(messageId, 'utf8').digest().subarray(0, 9).toString('base64url');
  });
}

function serverChannel(host: ChannelHost) {
  return RealtimeChannel.create(host, 'chat:room', 'rt1:chat:room', undefined);
}

function clientChannel(host: ChannelHost) {
  const options: ChannelSubscription = { data: undefined, presence: false, token: undefined };
  return RealtimeChannel.create(host, 'chat:room', 'rt1:chat:room', options);
}

function record(channel: RealtimeChannel) {
  const events: Array<[string, ...unknown[]]> = [];
  for (const event of ['state', 'message', 'join', 'leave', 'subscribing', 'subscribed', 'unsubscribed', 'error'] as const) {
    channel.on(event, (...args: unknown[]) => events.push([event, ...args]));
  }
  return events;
}

const joined = { wasRecovering: false, recovered: false, data: encode({ members: 2 }) };

describe('RealtimeChannel — the reconnect rule', () => {
  it('gives the join data as state on the first subscription', () => {
    const channel = serverChannel(hostWith().host);
    const events = record(channel);

    channel.handleSubscribed(joined);

    expect(events).toEqual([
      ['state', { members: 2 }, { channel: 'chat:room', resubscribed: false }],
      ['subscribed', { channel: 'chat:room', recovered: false }],
    ]);
    expect(channel.status).toBe('subscribed');
    expect(channel.joinData).toEqual({ members: 2 });
  });

  it('keeps the state when the resubscription recovered every missed message', () => {
    const channel = serverChannel(hostWith().host);
    channel.handleSubscribed(joined);
    const events = record(channel);

    channel.handleSubscribing(1, 'transport closed');
    channel.handleSubscribed({ wasRecovering: true, recovered: true, data: encode({ members: 3 }) });

    expect(events.map(([event]) => event)).toEqual(['subscribing', 'subscribed']);
  });

  it('replaces the state when the resubscription could not recover or the channel does not recover', () => {
    const channel = serverChannel(hostWith().host);
    channel.handleSubscribed(joined);
    const events = record(channel);

    channel.handleSubscribed({ wasRecovering: true, recovered: false, data: encode({ members: 3 }) });
    channel.handleSubscribed({ wasRecovering: false, recovered: false, data: undefined });

    expect(events.filter(([event]) => event === 'state')).toEqual([
      ['state', { members: 3 }, { channel: 'chat:room', resubscribed: true }],
      ['state', undefined, { channel: 'chat:room', resubscribed: true }],
    ]);
  });
});

/** A server-side channel subscribed at offset 5 of epoch e1, then given the messages at 6 and 7. */
function serverChannelAt7(host: ChannelHost) {
  const channel = serverChannel(host);
  channel.handleSubscribed({ ...joined, streamPosition: { offset: 5, epoch: 'e1' } });
  channel.handlePublication({ data: encode('a'), offset: 6 });
  channel.handlePublication({ data: encode('b'), offset: 7 });
  return channel;
}

/** The subscribe push that follows a resync, as centrifuge-js gives it: never a recovery. */
function resubscribedAt(streamPosition: StreamPosition | undefined) {
  return { wasRecovering: false, recovered: false, data: encode({ members: 9 }), streamPosition };
}

describe('RealtimeChannel — a server-side resync', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('keeps the channel and its state when the subscription after the resync continues the stream', () => {
    const { host, released } = hostWith();
    const channel = serverChannelAt7(host);
    const events = record(channel);

    channel.handleServerUnsubscribed('resync', 2500);
    expect(channel.status).toBe('subscribing');
    channel.handleSubscribed(resubscribedAt({ offset: 7, epoch: 'e1' }));
    channel.handlePublication({ data: encode('c'), offset: 8 });

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 2500, reason: 'resync' }],
      ['subscribed', { channel: 'chat:room', recovered: true }],
      ['message', 'c', { channel: 'chat:room', offset: 8 }],
    ]);
    expect(channel.joinData).toEqual({ members: 2 });
    expect(released).toEqual([]);
  });

  it.each([
    ['after a gap', { offset: 12, epoch: 'e1' }],
    ['in another epoch', { offset: 7, epoch: 'e2' }],
    ['before the latest message', { offset: 6, epoch: 'e1' }],
    ['without a position', { offset: 0, epoch: '' }],
    ['without a stream position', undefined],
  ])('rebuilds the state from the join data before the messages when the subscription after the resync starts %s', (_, position) => {
    const channel = serverChannelAt7(hostWith().host);
    const events = record(channel);

    channel.handleServerUnsubscribed('resync', 2500);
    channel.handleSubscribed(resubscribedAt(position));
    channel.handlePublication({ data: encode('c') });

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 2500, reason: 'resync' }],
      ['state', { members: 9 }, { channel: 'chat:room', resubscribed: true }],
      ['subscribed', { channel: 'chat:room', recovered: false }],
      ['message', 'c', { channel: 'chat:room' }],
    ]);
    expect(channel.joinData).toEqual({ members: 9 });
  });

  it('rebuilds the state of a channel without positions at every resync', () => {
    const channel = serverChannel(hostWith().host);
    channel.handleSubscribed({ ...joined, streamPosition: { offset: 0, epoch: '' } });
    channel.handlePublication({ data: encode('a') });
    const events = record(channel);

    channel.handleServerUnsubscribed('resync', 2500);
    channel.handleSubscribed(resubscribedAt({ offset: 0, epoch: '' }));

    expect(events.map(([event]) => event)).toEqual(['subscribing', 'state', 'subscribed']);
    expect(channel.joinData).toEqual({ members: 9 });
  });

  it('continues from where the latest subscription and messages left the stream', () => {
    const channel = serverChannelAt7(hostWith().host);
    channel.handleServerUnsubscribed('resync', 2500);
    channel.handleSubscribed(resubscribedAt({ offset: 20, epoch: 'e2' }));
    channel.handlePublication({ data: encode('c'), offset: 21 });
    const events = record(channel);

    channel.handleServerUnsubscribed('resync', 2500);
    channel.handleSubscribed(resubscribedAt({ offset: 21, epoch: 'e2' }));

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 2500, reason: 'resync' }],
      ['subscribed', { channel: 'chat:room', recovered: true }],
    ]);
  });

  it('holds a send during the resync and sends it once the channel is subscribed again', async () => {
    const { host, rpc } = hostWith({ status: 2 });
    const channel = serverChannelAt7(host);

    channel.handleServerUnsubscribed('resync', 2500);
    const sending = channel.send('x');
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(rpc).not.toHaveBeenCalled();
    channel.handleSubscribed(resubscribedAt({ offset: 7, epoch: 'e1' }));

    await expect(sending).resolves.toMatchObject({ status: 'done' });
  });

  it('ends the channel with 2500 when no subscription follows the resync within 10 s', () => {
    vi.useFakeTimers();
    const { host, released } = hostWith();
    const channel = serverChannelAt7(host);
    const events = record(channel);

    channel.handleServerUnsubscribed('resync', 2500);
    vi.advanceTimersByTime(9_999);
    expect(channel.status).toBe('subscribing');
    expect(released).toEqual([]);
    vi.advanceTimersByTime(1);

    expect(events).toEqual([
      ['subscribing', { channel: 'chat:room', code: 2500, reason: 'resync' }],
      ['unsubscribed', { channel: 'chat:room', code: 2500, reason: 'resync' }],
    ]);
    expect(channel.status).toBe('unsubscribed');
    expect(released).toEqual([channel]);
  });

  it('stops waiting once the subscription after the resync came', () => {
    vi.useFakeTimers();
    const { host, released } = hostWith();
    const channel = serverChannelAt7(host);
    const events = record(channel);

    channel.handleServerUnsubscribed('resync', 2500);
    vi.advanceTimersByTime(9_000);
    channel.handleSubscribed(resubscribedAt({ offset: 7, epoch: 'e1' }));
    vi.advanceTimersByTime(60_000);

    expect(events.map(([event]) => event)).toEqual(['subscribing', 'subscribed']);
    expect(channel.status).toBe('subscribed');
    expect(released).toEqual([]);
  });

  it.each([
    [2000, 'kicked'],
    [2100, 'namespace deleted'],
  ])('ends the channel at once on any other code, such as %i', (code, reason) => {
    const { host, released } = hostWith();
    const channel = serverChannelAt7(host);
    const events = record(channel);

    channel.handleServerUnsubscribed(reason, code);

    expect(events).toEqual([['unsubscribed', { channel: 'chat:room', code, reason }]]);
    expect(released).toEqual([channel]);
  });
});

describe('RealtimeChannel — listeners that end the channel', () => {
  it('gives no subscribed event after a state listener unsubscribed', () => {
    const channel = clientChannel(hostWith().host);
    const events = record(channel);
    channel.on('state', () => channel.unsubscribe());

    channel.handleSubscribed(joined);

    expect(events.map(([event]) => event)).toEqual(['state', 'unsubscribed']);
  });
});

describe('RealtimeChannel — events', () => {
  it('gives messages with their offset, and the id of the message of this client they answer by its result tag', async () => {
    const { host, rpc } = hostWith({ status: 2 });
    const channel = serverChannel(host);
    channel.handleSubscribed(joined);
    await channel.send('hi', { messageId: 'm1' });
    const events = record(channel);

    channel.handlePublication({ data: encode('hi'), offset: 7, tags: { mid: resultTagsOf(rpc)[0]! } });
    channel.handlePublication({ data: encode('id as tag'), offset: 8, tags: { mid: 'm1' } });
    channel.handlePublication({ data: encode('theirs'), offset: 9, tags: { mid: 'OFgJDpt2Jghd' } });
    channel.handlePublication({ data: encode('plain') });

    expect(events).toEqual([
      ['message', 'hi', { channel: 'chat:room', offset: 7, messageId: 'm1' }],
      ['message', 'id as tag', { channel: 'chat:room', offset: 8 }],
      ['message', 'theirs', { channel: 'chat:room', offset: 9 }],
      ['message', 'plain', { channel: 'chat:room' }],
    ]);
  });

  it('gives the messages of a tick batch in order at the batch offset, each answering the send it answers', async () => {
    const { host, rpc } = hostWith({ status: 1 });
    const channel = serverChannel(host);
    channel.handleSubscribed(joined);
    const sending = channel.send('hi', { messageId: 'm1', waitForResult: true });
    await vi.waitFor(() => expect(rpc).toHaveBeenCalledTimes(1));
    const events = record(channel);

    channel.handlePublication({ data: encode([[resultTagsOf(rpc)[0]!, encode('hi')], [null, encode({ x: 1 })]]), offset: 7, tags: { batch: '1' } });

    expect(events).toEqual([
      ['message', 'hi', { channel: 'chat:room', offset: 7, messageId: 'm1' }],
      ['message', { x: 1 }, { channel: 'chat:room', offset: 7 }],
    ]);
    await expect(sending).resolves.toEqual({ status: 'done', messageId: 'm1', publication: 'hi' });
  });

  it('drops only the messages of a tick batch it cannot read', () => {
    const channel = serverChannel(hostWith().host);
    channel.handleSubscribed(joined);
    const events = record(channel);

    channel.handlePublication({ data: encode([[null, new Uint8Array([0xc1])], ['only one'], [null, encode('b')]]), offset: 3, tags: { batch: '1' } });
    channel.handlePublication({ data: encode('not a batch'), offset: 4, tags: { batch: '1' } });

    expect(events.map(([event, data]) => (event === 'error' ? (data as RealtimeError).code : data))).toEqual([
      'DECODE_FAILED',
      'DECODE_FAILED',
      'b',
      'DECODE_FAILED',
    ]);
  });

  it('stops giving a tick batch once a listener unsubscribed', () => {
    const channel = clientChannel(hostWith().host);
    channel.handleSubscribed(joined);
    const messages: unknown[] = [];
    channel.on('message', (data) => {
      messages.push(data);
      channel.unsubscribe();
    });

    channel.handlePublication({ data: encode([[null, encode('a')], [null, encode('b')]]), offset: 3, tags: { batch: '1' } });

    expect(messages).toEqual(['a']);
  });

  it('names a message while it is being sent, and the latest 1,000 it sent once their sending ended', async () => {
    const { host, rpc } = hostWith({ status: 2 });
    const channel = serverChannel(host);
    channel.handleSubscribed(joined);
    for (let i = 0; i <= 1000; i++) {
      await channel.send(i);
    }
    const ids = sentMessageIds(rpc);
    const tags = resultTagsOf(rpc);
    const events = record(channel);

    channel.handlePublication({ data: encode('oldest'), tags: { mid: tags[0]! } });
    channel.handlePublication({ data: encode('second'), tags: { mid: tags[1]! } });
    channel.handlePublication({ data: encode('latest'), tags: { mid: tags[1000]! } });

    expect(events.map(([, , context]) => (context as MessageContext).messageId)).toEqual([undefined, ids[1], ids[1000]]);
  });

  it('reports data that is not MessagePack instead of delivering it', () => {
    const channel = serverChannel(hostWith().host);
    const events = record(channel);

    channel.handlePublication({ data: new Uint8Array([0xc1]) });

    expect(events).toEqual([['error', expect.objectContaining({ code: 'DECODE_FAILED' })]]);
  });

  it('gives joins and leaves as members', () => {
    const channel = serverChannel(hostWith().host);
    const events = record(channel);

    channel.handleJoin({ user: 'u1', client: 'c1' });
    channel.handleLeave({ user: 'u1', client: 'c1' });

    expect(events).toEqual([
      ['join', { userId: 'u1', clientId: 'c1' }],
      ['leave', { userId: 'u1', clientId: 'c1' }],
    ]);
  });
});

describe('RealtimeChannel — ending', () => {
  it('ends a server-side channel with 2000 and refuses to unsubscribe it from the client', async () => {
    const { host, released } = hostWith();
    const channel = serverChannel(host);
    channel.handleSubscribed(joined);
    expect(() => channel.unsubscribe()).toThrowError(expect.objectContaining({ code: 'SERVER_SUBSCRIPTION' }));
    const events = record(channel);

    channel.handleServerUnsubscribed();

    expect(events).toEqual([['unsubscribed', { channel: 'chat:room', code: 2000, reason: 'unsubscribed by the server' }]]);
    expect(released).toEqual([channel]);
    await expect(channel.send('x')).rejects.toMatchObject({ code: 'NOT_SUBSCRIBED' });
  });

  it('tells why a subscription token was refused when the subscription ends unauthorized', () => {
    const channel = clientChannel(hostWith().host);
    const events = record(channel);
    const refusal = new RealtimeError('FORBIDDEN', 'the access Script did not allow chat:room', { status: 403 });

    channel.recordTokenRefusal(refusal);
    channel.handleUnsubscribed(1, 'unauthorized');

    expect(events).toEqual([
      ['error', refusal],
      ['unsubscribed', { channel: 'chat:room', code: 1, reason: 'unauthorized', error: refusal }],
    ]);
  });

  it('ends a client-side channel that was never attached when unsubscribed', () => {
    const channel = clientChannel(hostWith().host);
    const events = record(channel);

    channel.unsubscribe();
    channel.unsubscribe();

    expect(events).toEqual([['unsubscribed', { channel: 'chat:room', code: 0, reason: 'unsubscribe called' }]]);
  });
});

describe('RealtimeChannel — sending', () => {
  it('waits for the subscription before sending', async () => {
    const { host, rpc } = hostWith({ status: 2 });
    const channel = serverChannel(host);

    const sending = channel.send('x');
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(rpc).not.toHaveBeenCalled();
    channel.handleSubscribed(joined);

    await expect(sending).resolves.toMatchObject({ status: 'done' });
    expect(rpc).toHaveBeenCalledWith('send', expect.any(Uint8Array));
  });

  it('fails at once while the client is disconnected, and as TIMEOUT when the subscription does not come', async () => {
    const disconnected = serverChannel(hostWith(undefined, { isDisconnected: () => true }).host);
    const waiting = serverChannel(hostWith(undefined, { timeout: 20 }).host);

    await expect(disconnected.send('x')).rejects.toMatchObject({ code: 'DISCONNECTED' });
    await expect(waiting.send('x', { attempts: 1 })).rejects.toMatchObject({ code: 'TIMEOUT' });
  });

  it('fails a send waiting for the subscription at once when the client disconnects', async () => {
    const channel = serverChannel(hostWith({ status: 2 }, { timeout: 60000 }).host);
    const started = Date.now();

    const sending = channel.send('x');
    channel.handleClientDisconnected();

    await expect(sending).rejects.toMatchObject({ code: 'DISCONNECTED' });
    expect(Date.now() - started).toBeLessThan(1000);
  });

  it('answers an accepted message with the publication that carries its result tag, naming the message in it', async () => {
    const { host, rpc } = hostWith({ status: 1 });
    const channel = serverChannel(host);
    channel.handleSubscribed(joined);
    const events = record(channel);

    const sending = channel.send('move', { messageId: 'm1', waitForResult: true });
    await vi.waitFor(() => expect(rpc).toHaveBeenCalledTimes(1));
    channel.handlePublication({ data: encode({ moved: false }), tags: { mid: 'm1' } });
    channel.handlePublication({ data: encode({ moved: true }), tags: { mid: resultTagsOf(rpc)[0]! } });

    await expect(sending).resolves.toEqual({ status: 'done', messageId: 'm1', publication: { moved: true } });
    expect(events.at(-1)).toEqual(['message', { moved: true }, { channel: 'chat:room', messageId: 'm1' }]);
  });

  it('sends the messages that waited for the subscription in the order they were made', async () => {
    const { host, rpc } = hostWith({ status: 2 });
    const channel = serverChannel(host);

    const sendings = [channel.send(1, { messageId: 'a' }), channel.send(2), channel.send(3, { messageId: 'c' }), channel.send(4)];
    await new Promise((resolve) => setTimeout(resolve, 20));
    channel.handleSubscribed(joined);
    const results = await Promise.all(sendings);

    expect(sentMessageIds(rpc)).toEqual(results.map((result) => result.messageId));
    expect(results.map((result) => result.messageId)).toEqual(['a', expect.any(String), 'c', expect.any(String)]);
  });

  it('stops waiting for an answer when the channel ends', async () => {
    const { host } = hostWith({ status: 1 });
    const channel = serverChannel(host);
    channel.handleSubscribed(joined);

    const sending = channel.send('move', { messageId: 'm1', waitForResult: true, resultTimeout: 60000 });
    await new Promise((resolve) => setTimeout(resolve, 20));
    channel.handleServerUnsubscribed();

    await expect(sending).rejects.toMatchObject({ code: 'NOT_SUBSCRIBED' });
  });
});
