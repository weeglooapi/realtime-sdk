import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import type { RealtimeChannel, UnsubscribedContext } from '../../src';
import { admin, clientOf, disconnectAll, hexOf, namesOf, newUser, nextEvent, recordChannel, sleep, stats, until } from './helpers';

async function subscribed(name: string, options = {}) {
  const user = newUser();
  const client = clientOf(user);
  const channel = client.subscribe(name, options);
  const events = recordChannel(channel);
  await client.connect();
  await until(() => channel.status === 'subscribed');
  return { user, client, channel, events };
}

describe('channels', () => {
  beforeEach(() => admin('reset'));
  afterEach(() => disconnectAll());

  it('gives the join data as state, sends, and receives the message with its id', async () => {
    const { channel, events } = await subscribed('chat:room', { data: { nick: 'kim' } });

    const result = await channel.send({ text: 'hi' });
    await until(() => namesOf(events, 'message').length === 1);

    expect(namesOf(events, 'state')).toEqual([[{ nick: 'kim' }, { channel: 'chat:room', resubscribed: false }]]);
    expect(result).toEqual({ status: 'done', messageId: expect.any(String), reply: { text: 'hi' } });
    expect(namesOf(events, 'message')).toEqual([[{ text: 'hi' }, { channel: 'chat:room', offset: 1, messageId: result.messageId }]]);
  });

  it('recovers the messages missed while reconnecting and keeps the state', async () => {
    const { user, events } = await subscribed('chat:recover');
    await admin('publish', { channel: 'chat:recover', data: hexOf('m1') });
    await until(() => namesOf(events, 'message').length === 1);

    await admin('drop', { user });
    await admin('publish', { channel: 'chat:recover', data: hexOf('m2') });
    await admin('publish', { channel: 'chat:recover', data: hexOf('m3') });
    await until(() => namesOf(events, 'message').length === 3);

    expect(namesOf(events, 'message').map(([data]) => data)).toEqual(['m1', 'm2', 'm3']);
    expect(namesOf(events, 'state')).toHaveLength(1);
    expect(namesOf(events, 'subscribed').at(-1)).toEqual([{ channel: 'chat:recover', recovered: true }]);
  });

  it('gives the state again when the missed messages are no longer kept', async () => {
    const { user, events } = await subscribed('chat:lost');
    await admin('publish', { channel: 'chat:lost', data: hexOf('m1') });
    await until(() => namesOf(events, 'message').length === 1);

    await admin('drop', { user });
    for (let i = 2; i <= 8; i++) {
      await admin('publish', { channel: 'chat:lost', data: hexOf(`m${i}`) });
    }
    await until(() => namesOf(events, 'state').length === 2);

    expect(namesOf(events, 'state')[1]![1]).toEqual({ channel: 'chat:lost', resubscribed: true });
  });

  it('gives the state again on every resubscription of a channel without recovery', async () => {
    const { user, events } = await subscribed('norec:room', { data: 'join' });

    await admin('drop', { user });
    await until(() => namesOf(events, 'state').length === 2);

    expect(namesOf(events, 'state')[1]).toEqual(['join', { channel: 'norec:room', resubscribed: true }]);
  });

  it('subscribes many channels with large data in one message, and again after the connection drops', async () => {
    const user = newUser();
    const client = clientOf(user);
    const events = Array.from({ length: 20 }, (_, i) => recordChannel(client.subscribe(`chat:big-${i}`, { data: 'x'.repeat(4000) })));
    await client.connect();
    await until(() => events.every((recorded) => namesOf(recorded, 'subscribed').length === 1));

    await admin('drop', { user });
    await until(() => events.every((recorded) => namesOf(recorded, 'subscribed').length === 2));

    expect(client.status).toBe('connected');
  });

  it('asks once for the subscription tokens of channels subscribed together', async () => {
    const client = clientOf(newUser());
    const channels = ['private:open-1', 'private:open-2', 'private:open-3'].map((name) => client.subscribe(name, { subscriptionToken: true }));

    await client.connect();
    await until(() => channels.every((channel) => channel.status === 'subscribed'));

    expect((await stats()).subscriptionTokenRequests).toEqual([['private:open-1', 'private:open-2', 'private:open-3']]);
  });

  it('ends a channel the access Script refused, and passes access data to it', async () => {
    const client = clientOf(newUser());
    const closed = client.subscribe('private:closed', { subscriptionToken: true });
    const vip = client.subscribe('private:vip', { subscriptionToken: { accessData: { code: 'letmein' } } });
    const ended = nextEvent<UnsubscribedContext>(closed, 'unsubscribed');

    await client.connect();

    expect(await ended).toMatchObject({ channel: 'private:closed', code: 1, error: { code: 'FORBIDDEN', status: 403 } });
    await until(() => vip.status === 'subscribed');
    expect(client.channel('private:closed')).toBeUndefined();
  });

  it('ends a channel that refused the subscription, with its reason', async () => {
    const client = clientOf(newUser());
    const refused = nextEvent<UnsubscribedContext>(client.subscribe('refuse:room'), 'unsubscribed');
    const unknown = nextEvent<UnsubscribedContext>(client.subscribe('nope:room'), 'unsubscribed');

    await client.connect();

    expect(await refused).toEqual({ channel: 'refuse:room', code: 403, reason: 'kicked' });
    expect(await unknown).toEqual({ channel: 'nope:room', code: 403, reason: 'no namespace' });
  });

  it('ends a channel the server removed the connection from (2000), without subscribing again', async () => {
    const { user, client, channel, events } = await subscribed('chat:removed');

    await admin('unsubscribe', { user, channel: 'chat:removed', code: '2000', reason: 'kicked by the handler' });
    await until(() => channel.status === 'unsubscribed');
    await sleep(1000);

    expect(namesOf(events, 'unsubscribed')).toEqual([[{ channel: 'chat:removed', code: 2000, reason: 'kicked by the handler' }]]);
    expect(namesOf(events, 'subscribed')).toHaveLength(1);
    expect(client.channel('chat:removed')).toBeUndefined();
  });

  it('subscribes again on its own when the channel lost the join (2600)', async () => {
    const { user, client, channel, events } = await subscribed('chat:rejoin');

    await admin('unsubscribe', { user, channel: 'chat:rejoin', code: '2600', reason: 'the channel refused the join again' });
    await until(() => namesOf(events, 'subscribed').length === 2);

    expect(channel.status).toBe('subscribed');
    expect(client.channel('chat:rejoin')).toBe(channel);
    expect(namesOf(events, 'unsubscribed')).toEqual([]);
  });

  describe('sending', () => {
    it('sends again while busy, then fails as BUSY', async () => {
      const { channel } = await subscribed('chat:busy');

      await admin('send-modes', { modes: 'busy' });
      await expect(channel.send('a')).resolves.toMatchObject({ status: 'done' });
      await admin('send-modes', { modes: 'busy,busy,busy' });
      await expect(channel.send('b')).rejects.toMatchObject({ code: 'BUSY' });
    });

    it('fails as REJECTED with the reason', async () => {
      const { channel } = await subscribed('chat:reject');
      await admin('send-modes', { modes: 'reject' });

      await expect(channel.send('a')).rejects.toMatchObject({ code: 'REJECTED', reason: 'nope' });
    });

    it('gives accepted for a tick-mode message, whose result comes as a message with its id', async () => {
      const { channel, events } = await subscribed('chat:tick');
      await admin('send-modes', { modes: 'accept' });

      const result = await channel.send({ move: 'right' });
      await until(() => namesOf(events, 'message').length === 1);

      expect(result).toEqual({ status: 'accepted', messageId: expect.any(String) });
      expect(namesOf(events, 'message')[0]![1]).toMatchObject({ messageId: result.messageId });
    });

    it('waits for the publication of an accepted message when asked', async () => {
      const { channel, events } = await subscribed('chat:tick-wait');
      await admin('send-modes', { modes: 'accept' });

      const result = await channel.send({ move: 'left' }, { waitForResult: true });

      expect(result).toEqual({ status: 'done', messageId: expect.any(String), publication: { move: 'left' } });
      expect(namesOf(events, 'message')).toEqual([[{ move: 'left' }, { channel: 'chat:tick-wait', offset: 1, messageId: result.messageId }]]);
    });

    it('names the message a publication answers to its sender alone, also for an id of the app', async () => {
      const sender = await subscribed('chat:tagged');
      const other = await subscribed('chat:tagged');

      const own = await sender.channel.send('mine', { messageId: 'app-id-1' });
      const made = await sender.channel.send('made');
      await until(() => namesOf(other.events, 'message').length === 2 && namesOf(sender.events, 'message').length === 2);

      expect(own).toMatchObject({ status: 'done', messageId: 'app-id-1' });
      expect(namesOf(sender.events, 'message')).toEqual([
        ['mine', { channel: 'chat:tagged', offset: 1, messageId: 'app-id-1' }],
        ['made', { channel: 'chat:tagged', offset: 2, messageId: made.messageId }],
      ]);
      expect(namesOf(other.events, 'message')).toEqual([
        ['mine', { channel: 'chat:tagged', offset: 1 }],
        ['made', { channel: 'chat:tagged', offset: 2 }],
      ]);
    });

    it('sends again with the same id when the reply is lost, and gets a duplicate', async () => {
      const { channel, events } = await subscribed('chat:lost-reply');
      await admin('send-modes', { modes: 'drop-reply' });

      const result = await channel.send('once');

      expect(result.status).toBe('duplicate');
      expect(namesOf(events, 'message')).toHaveLength(1);
    });

    it('refuses messages that are too large without losing the connection', async () => {
      const { client, channel } = await subscribed('chat:large');

      await expect(channel.send('x'.repeat(70000))).rejects.toMatchObject({ code: 'TOO_LARGE' });
      await expect(channel.send('x'.repeat(3 * 1024 * 1024))).rejects.toMatchObject({ code: 'TOO_LARGE' });

      expect(client.status).toBe('connected');
      await expect(channel.send('small')).resolves.toMatchObject({ status: 'done' });
    });
  });

  describe('presence', () => {
    it('tells who joins, who is in and how many, and who leaves', async () => {
      const first = await subscribed('chat:presence', { presence: true });
      const joined = nextEvent(first.channel, 'join');
      const second = clientOf(newUser());
      const other = second.subscribe('chat:presence', { presence: true });
      await second.connect();

      const member = await joined;
      const members = await first.channel.presence();
      const stats = await first.channel.presenceStats();
      const left = nextEvent(first.channel, 'leave');
      other.unsubscribe();

      expect(members).toHaveLength(2);
      expect(members).toContainEqual(member);
      expect(stats).toEqual({ clients: 2, users: 2 });
      expect(await left).toEqual(member);
    });

    it('fails as FORBIDDEN where the channel does not share its presence', async () => {
      const { channel } = await subscribed('norec:presence');

      await expect(channel.presence()).rejects.toMatchObject({ code: 'FORBIDDEN' });
    });
  });

  describe('server-side subscriptions', () => {
    async function serverSubscribed(name: string, recover: '0' | '1') {
      const user = newUser();
      const client = clientOf(user);
      await client.connect();
      const added: RealtimeChannel[] = [];
      let events: Array<[string, ...unknown[]]> = [];
      client.on('serverSubscribed', (channel) => {
        added.push(channel);
        events = recordChannel(channel);
      });
      await admin('server-subscribe', { user, channel: name, data: hexOf({ hello: 'server' }), recover });
      await until(() => added.length === 1 && added[0]!.status === 'subscribed');
      return { user, client, channel: added[0]!, added, events: () => events };
    }

    it('gives a channel the server put the connection in, with its state, messages and sends', async () => {
      const { channel, events } = await serverSubscribed('chat:matched', '1');

      expect(channel.serverSide).toBe(true);
      expect(namesOf(events(), 'state')).toEqual([[{ hello: 'server' }, { channel: 'chat:matched', resubscribed: false }]]);
      await expect(channel.send('ready')).resolves.toMatchObject({ status: 'done' });
      await until(() => namesOf(events(), 'message').length === 1);
      expect(() => channel.unsubscribe()).toThrowError(expect.objectContaining({ code: 'SERVER_SUBSCRIPTION' }));
    });

    it('ends it with the reason the gateway sent before taking the connection out', async () => {
      const { user, channel, events } = await serverSubscribed('chat:kicked', '1');

      await admin('server-kick', { user, channel: 'chat:kicked', reason: 'cheating' });
      await until(() => channel.status === 'unsubscribed');

      expect(namesOf(events(), 'unsubscribed')).toEqual([[{ channel: 'chat:kicked', code: 2000, reason: 'cheating' }]]);
    });

    it('ends it with the code the gateway sent, such as 2100 when the namespace is deleted', async () => {
      const { user, channel, events } = await serverSubscribed('chat:gone', '1');

      await admin('server-kick', { user, channel: 'chat:gone', reason: 'namespace deleted', code: '2100' });
      await until(() => channel.status === 'unsubscribed');

      expect(namesOf(events(), 'unsubscribed')).toEqual([[{ channel: 'chat:gone', code: 2100, reason: 'namespace deleted' }]]);
    });

    it('ends it when the server takes the connection out', async () => {
      const { user, client, channel, events } = await serverSubscribed('chat:leaving', '1');

      await admin('unsubscribe', { user, channel: 'chat:leaving', code: '2000', reason: 'game over' });
      await until(() => channel.status === 'unsubscribed');

      expect(namesOf(events(), 'unsubscribed')).toEqual([[{ channel: 'chat:leaving', code: 2000, reason: 'unsubscribed by the server' }]]);
      expect(client.channel('chat:leaving')).toBeUndefined();
    });

    it('keeps the same channel when the connect reply subscribes it again after a reconnect', async () => {
      await admin('resubscribe-mode', { mode: 'reply' });
      const { user, client, channel, added, events } = await serverSubscribed('chat:kept', '1');

      await admin('drop', { user });
      await until(() => namesOf(events(), 'subscribed').length === 2);

      expect(added).toHaveLength(1);
      expect(client.channel('chat:kept')).toBe(channel);
      expect(namesOf(events(), 'unsubscribed')).toEqual([]);
    });

    it('loses a server-side subscription that is not recoverable when reconnecting, as centrifuge-js lists only recoverable ones', async () => {
      await admin('resubscribe-mode', { mode: 'reply' });
      const { user, channel, events } = await serverSubscribed('chat:forgotten', '0');

      await admin('drop', { user });
      await until(() => channel.status === 'unsubscribed');

      expect(namesOf(events(), 'unsubscribed')).toHaveLength(1);
    });
  });
});
