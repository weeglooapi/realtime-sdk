import { encode } from '@msgpack/msgpack';
import { inject } from 'vitest';

import { WeeglooRealtime, type RealtimeChannel, type RealtimeOptions } from '../../src';

const clients: WeeglooRealtime[] = [];
let users = 0;

/** A user name no other test uses. */
export function newUser(): string {
  users += 1;
  return `user${users}-${Date.now().toString(36)}`;
}

/** A client of the fake Realtime for a member, disconnected after the test by `disconnectAll`. */
export function clientOf(user: string, options: Partial<RealtimeOptions> = {}): WeeglooRealtime {
  const client = new WeeglooRealtime({ spaceId: 'space1', realtimeId: 'rt1', baseUrl: inject('fakeGatewayUrl'), getToken: () => `member-${user}`, ...options });
  clients.push(client);
  return client;
}

export function disconnectAll(): void {
  for (const client of clients.splice(0)) {
    client.disconnect();
  }
}

/** Steers the fake gateway. */
export async function admin(action: string, params: Record<string, string> = {}): Promise<void> {
  const response = await fetch(`${inject('fakeGatewayUrl')}/admin/${action}?${new URLSearchParams(params)}`, { method: 'POST' });
  if (!response.ok) {
    throw new Error(`admin ${action}: ${response.status} ${await response.text()}`);
  }
}

export async function stats(): Promise<{ tokens: number; subscriptionTokenRequests: string[][] }> {
  return (await fetch(`${inject('fakeGatewayUrl')}/admin/stats`)).json() as Promise<{ tokens: number; subscriptionTokenRequests: string[][] }>;
}

export function hexOf(value: unknown): string {
  return Buffer.from(encode(value)).toString('hex');
}

/** Records what a channel emits. */
export function recordChannel(channel: RealtimeChannel): Array<[string, ...unknown[]]> {
  const events: Array<[string, ...unknown[]]> = [];
  for (const event of ['state', 'message', 'join', 'leave', 'subscribing', 'subscribed', 'unsubscribed'] as const) {
    channel.on(event, (...args: unknown[]) => events.push([event, ...args]));
  }
  return events;
}

export function namesOf(events: Array<[string, ...unknown[]]>, name: string): unknown[][] {
  return events.filter(([event]) => event === name).map(([, ...args]) => args);
}

/** Resolves on the next event of an emitter. */
export function nextEvent<T>(emitter: { once: (event: never, listener: never) => unknown }, event: string, timeout = 15000): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`no ${event} within ${timeout} ms`)), timeout);
    (emitter.once as (event: string, listener: (value: T) => void) => void)(event, (value) => {
      clearTimeout(timer);
      resolve(value);
    });
  });
}

/** Resolves once the condition holds. */
export async function until(condition: () => boolean, timeout = 15000): Promise<void> {
  const deadline = Date.now() + timeout;
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error('the condition did not hold in time');
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
