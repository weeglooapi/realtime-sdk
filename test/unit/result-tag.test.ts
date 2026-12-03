import { createHash, createHmac } from 'node:crypto';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { newMessageSalt, resultTagOf } from '../../src/result-tag';

const SECRET_KEY = 'weegloo-realtime:device-secret';

/** The module as a newly loaded page gets it: no secret in memory yet. */
async function newPage() {
  vi.resetModules();
  return import('../../src/result-tag');
}

function memoryStorage(items = new Map<string, string>()) {
  return {
    items,
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => {
      items.set(key, value);
    },
  };
}

function hmacSaltOf(secret: string, channel: string, userId: string, messageId: string): number[] {
  const input = Buffer.concat([Buffer.from(channel), Buffer.from([0]), Buffer.from(userId), Buffer.from([0]), Buffer.from(messageId)]);
  return [...createHmac('sha256', Buffer.from(secret, 'hex')).update(input).digest().subarray(0, 16)];
}

describe('resultTagOf', () => {
  it('makes the tags of the processor test vectors', () => {
    expect(resultTagOf(Uint8Array.from({ length: 16 }, (_, i) => i), 'm-1')).toBe('OFgJDpt2Jghd');
    expect(resultTagOf(new Uint8Array(16).fill(0xff), '메시지-1')).toBe('_CpY78e_a9at');
  });

  it('is the first 9 bytes of the SHA-256 of the salt and the id, as base64url without padding', () => {
    for (let i = 0; i < 200; i++) {
      const salt = newMessageSalt();
      const expected = createHash('sha256').update(salt).update(`message-${i}`, 'utf8').digest().subarray(0, 9).toString('base64url');

      expect(resultTagOf(salt, `message-${i}`)).toBe(expected);
    }
  });
});

describe('newMessageSalt', () => {
  it('gives 16 random bytes, new for each message', () => {
    const salts = Array.from({ length: 3 }, () => newMessageSalt());

    expect(salts.map((salt) => salt.length)).toEqual([16, 16, 16]);
    expect(new Set(salts.map((salt) => salt.join(','))).size).toBe(3);
  });
});

describe('derivedMessageSaltOf', () => {
  const restores: Array<() => void> = [];

  afterEach(() => {
    vi.unstubAllGlobals();
    for (const restore of restores.splice(0)) {
      restore();
    }
  });

  it('is the first 16 bytes of an HMAC-SHA-256 of the channel, the user and the id, keyed by a secret it keeps in localStorage', async () => {
    const storage = memoryStorage();
    vi.stubGlobal('localStorage', storage);

    const salt = (await newPage()).derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-1');

    const secret = storage.items.get(SECRET_KEY) ?? '';
    expect(secret).toMatch(/^[0-9a-f]{64}$/);
    expect([...salt]).toEqual(hmacSaltOf(secret, 'rt1:chat:room', 'u1', 'm-1'));
  });

  it('gives the same salt on every page of the browser, and another for another channel, user or id', async () => {
    vi.stubGlobal('localStorage', memoryStorage());
    const first = (await newPage()).derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-1');
    const next = await newPage();

    const again = next.derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-1');
    const others = [
      next.derivedMessageSaltOf('rt1:chat:other', 'u1', 'm-1'),
      next.derivedMessageSaltOf('rt1:chat:room', 'u2', 'm-1'),
      next.derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-2'),
    ];

    expect([...again]).toEqual([...first]);
    expect(new Set([first, ...others].map((salt) => salt.join(','))).size).toBe(4);
  });

  it('uses the secret the browser keeps, and replaces a kept value that is not one', async () => {
    const secret = 'ab'.repeat(32);
    vi.stubGlobal('localStorage', memoryStorage(new Map([[SECRET_KEY, secret]])));
    const kept = (await newPage()).derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-1');
    const broken = memoryStorage(new Map([[SECRET_KEY, 'not a secret']]));
    vi.stubGlobal('localStorage', broken);
    const replaced = (await newPage()).derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-1');

    expect([...kept]).toEqual(hmacSaltOf(secret, 'rt1:chat:room', 'u1', 'm-1'));
    expect(broken.items.get(SECRET_KEY)).toMatch(/^[0-9a-f]{64}$/);
    expect([...replaced]).toEqual(hmacSaltOf(broken.items.get(SECRET_KEY) ?? '', 'rt1:chat:room', 'u1', 'm-1'));
  });

  it.each([
    ['is missing', () => vi.stubGlobal('localStorage', undefined)],
    [
      'refuses writes',
      () =>
        vi.stubGlobal('localStorage', {
          getItem: () => null,
          setItem: () => {
            throw new Error('QuotaExceededError');
          },
        }),
    ],
    ['throws when read, as in a sandboxed frame', () => restores.push(throwOnLocalStorage())],
  ])('keeps a secret for the page alone where localStorage %s', async (_, setUp) => {
    setUp();
    const page = await newPage();
    const first = page.derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-1');

    const again = page.derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-1');
    const nextPage = (await newPage()).derivedMessageSaltOf('rt1:chat:room', 'u1', 'm-1');

    expect([...again]).toEqual([...first]);
    expect([...nextPage]).not.toEqual([...first]);
  });
});

/** Makes reading localStorage throw, as browsers do where the page may not use it; gives what undoes it. */
function throwOnLocalStorage(): () => void {
  const original = Object.getOwnPropertyDescriptor(globalThis, 'localStorage');
  Object.defineProperty(globalThis, 'localStorage', {
    configurable: true,
    get: () => {
      throw new Error('SecurityError: the page may not use localStorage');
    },
  });
  return () => {
    if (original) {
      Object.defineProperty(globalThis, 'localStorage', original);
    } else {
      delete (globalThis as { localStorage?: unknown }).localStorage;
    }
  };
}
