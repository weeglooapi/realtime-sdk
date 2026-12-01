import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import type { DisconnectedContext } from '../../src';
import { admin, clientOf, disconnectAll, namesOf, newUser, nextEvent, recordChannel, sleep, stats, until } from './helpers';

describe('connection', () => {
  beforeEach(() => admin('reset'));
  afterEach(() => disconnectAll());

  it('exchanges the Weegloo token once, connects to the endpoint it got and knows its user id', async () => {
    const user = newUser();
    const client = clientOf(user);

    await client.connect();

    expect(client.status).toBe('connected');
    expect(client.userId).toBe(user);
    expect((await stats()).tokens).toBe(1);
  });

  it('retries a token exchange that fails for a while', async () => {
    const user = newUser();
    await admin('fail-tokens', { user, count: '2' });
    const client = clientOf(user);
    const errors: unknown[] = [];
    client.on('error', (error) => errors.push(error));

    await client.connect();

    expect(errors).toHaveLength(2);
    expect(errors[0]).toMatchObject({ code: 'UNAVAILABLE', status: 503 });
  });

  it('stops without a usable Weegloo token', async () => {
    const client = clientOf(newUser(), { getToken: () => 'not-a-member-token' });
    const disconnected = nextEvent<DisconnectedContext>(client, 'disconnected');

    await expect(client.connect()).rejects.toMatchObject({ code: 'UNAUTHORIZED', status: 401 });
    expect(await disconnected).toMatchObject({ code: 1, error: { code: 'UNAUTHORIZED' } });
  });

  it('gets new tokens before they expire and stays connected', async () => {
    await admin('token-ttl', { ms: '2500' });
    const client = clientOf(newUser());
    await client.connect();
    const room = client.subscribe('private:open-refresh', { subscriptionToken: true });
    await until(() => room.status === 'subscribed');

    await sleep(4000);

    const after = await stats();
    expect(after.tokens).toBeGreaterThanOrEqual(2);
    expect(after.subscriptionTokenRequests.length).toBeGreaterThanOrEqual(2);
    expect(client.status).toBe('connected');
    expect(room.status).toBe('subscribed');
    await expect(room.send('still here')).resolves.toMatchObject({ status: 'done' });
  });

  it('drops the token when kicked (3014), connects again with a new one, and rebuilds channel state', async () => {
    const user = newUser();
    const client = clientOf(user);
    const room = client.subscribe('chat:kick', { data: { nick: 'a' } });
    const events = recordChannel(room);
    await client.connect();
    await until(() => room.status === 'subscribed');

    await admin('kick', { user });
    await until(() => namesOf(events, 'state').length === 2);

    expect((await stats()).tokens).toBe(2);
    expect(client.status).toBe('connected');
    expect(namesOf(events, 'state')[1]).toEqual([{ nick: 'a' }, { channel: 'chat:kick', resubscribed: true }]);
  });

  it('stops when kicked and refused a new token', async () => {
    const user = newUser();
    const client = clientOf(user);
    await client.connect();
    await admin('forbid', { user });

    const disconnected = nextEvent<DisconnectedContext>(client, 'disconnected');
    await admin('kick', { user });

    expect(await disconnected).toMatchObject({ code: 1, error: { code: 'FORBIDDEN', status: 403, weeglooCode: 'WGL403001' } });
    await sleep(1500);
    expect(client.status).toBe('disconnected');
  });

  it('stays disconnected when the server says not to reconnect (3503)', async () => {
    const user = newUser();
    const client = clientOf(user);
    await client.connect();

    const disconnected = nextEvent<DisconnectedContext>(client, 'disconnected');
    await admin('disconnect', { user, code: '3503', reason: 'app disabled' });

    expect(await disconnected).toEqual({ code: 3503, reason: 'app disabled' });
    await sleep(1500);
    expect(client.status).toBe('disconnected');
  });

  it('subscribes the channels again after disconnect() and connect()', async () => {
    const client = clientOf(newUser());
    const room = client.subscribe('chat:again');
    await client.connect();
    await until(() => room.status === 'subscribed');

    client.disconnect();
    expect(client.status).toBe('disconnected');
    await expect(room.send('x', { attempts: 1 })).rejects.toMatchObject({ code: 'DISCONNECTED' });
    await client.connect();
    await until(() => room.status === 'subscribed');

    await expect(room.send('x')).resolves.toMatchObject({ status: 'done' });
  });
});
