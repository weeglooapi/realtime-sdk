import { decode } from '@msgpack/msgpack';
import { describe, expect, it } from 'vitest';

import { channelNameOf, engineChannelOf, assertChannelName, assertId } from '../../src/channel-name';
import { PayloadCodec } from '../../src/codec';

describe('PayloadCodec', () => {
  const codec = new PayloadCodec(false);

  it('round-trips values through MessagePack', () => {
    const value = { text: 'hi', n: 3, list: [1, 'a', null], nested: { ok: true } };

    expect(codec.decode(codec.encode(value))).toEqual(value);
  });

  it('sends nothing for undefined and reads nothing as undefined', () => {
    expect(codec.encode(undefined).length).toBe(0);
    expect(codec.decode(new Uint8Array(0))).toBeUndefined();
    expect(codec.decode(undefined)).toBeUndefined();
  });

  it('leaves out undefined properties as JSON does', () => {
    expect(decode(codec.encode({ a: 1, b: undefined }))).toEqual({ a: 1 });
  });

  it('encodes fractions as 32-bit floats when asked', () => {
    expect(new PayloadCodec(true).encode(0.5).length).toBe(5);
    expect(codec.encode(0.5).length).toBe(9);
  });

  it('refuses declared lengths longer than the bytes before the decoder allocates for them', () => {
    const bomb = new Uint8Array(6000);
    for (let i = 0; i < bomb.length; i += 3) bomb.set([0xdc, 0xff, 0xff], i);
    const before = process.memoryUsage().heapUsed;

    expect(() => codec.decode(bomb)).toThrowError(expect.objectContaining({ code: 'DECODE_FAILED' }));
    expect(process.memoryUsage().heapUsed - before).toBeLessThan(50e6);
    for (const bytes of [[0x92, 0x01], [0x01, 0x02], [0xa5, 0x61], [0xdd, 0xff, 0xff, 0xff, 0xff], [0xc6, 0xff, 0xff, 0xff, 0xff], [0xdf, 0, 0, 0, 1, 0x01]]) {
      expect(() => codec.decode(Uint8Array.from(bytes)), String(bytes)).toThrowError(expect.objectContaining({ code: 'DECODE_FAILED' }));
    }
  });

  it('reads every kind of value it refuses nothing of', () => {
    const values = [null, true, false, 0, 127, -1, -32, -33, 255, 65535, 2 ** 32, -(2 ** 40), 0.5, 1.25e300, 'é'.repeat(40), 'x'.repeat(300), 'y'.repeat(70000),
      new Uint8Array(10), new Uint8Array(300), new Uint8Array(70000), [], [1, [2, [3]]], Array.from({ length: 70000 }, () => 1),
      { a: 1, b: { c: [1, 2] } }, Object.fromEntries(Array.from({ length: 70000 }, (_, i) => [`k${i}`, i])), new Date(0), new Date(2 ** 33 * 1000), new Date(1234.5)];

    for (const value of values) {
      expect(codec.decode(codec.encode(value))).toEqual(value);
    }
  });

  it('sends data nested 64 deep and fails with BAD_REQUEST past that, as the gateway refuses it', () => {
    const nested = (depth: number): unknown => (depth === 1 ? [] : [nested(depth - 1)]);

    expect(codec.decode(codec.encode(nested(64)))).toEqual(nested(64));
    expect(() => codec.encode(nested(65))).toThrowError(expect.objectContaining({ code: 'BAD_REQUEST' }));
  });

  it('fails with DECODE_FAILED on bytes that are not MessagePack', () => {
    expect(() => codec.decode(new Uint8Array([0xc1]))).toThrowError(expect.objectContaining({ code: 'DECODE_FAILED' }));
  });
});

describe('channel names', () => {
  it('accepts prefix:name', () => {
    for (const name of ['chat:room-1', 'dm:u12-u34', 'game:cell.3.4', 'ab:a=b@c:d_e', `ns:${'x'.repeat(128)}`, `${'p'.repeat(32)}:x`]) {
      expect(() => assertChannelName(name), name).not.toThrow();
    }
  });

  it('refuses what the engine refuses', () => {
    for (const name of ['room', 'chat:', ':room', 'Chat:room', '1chat:room', 'c:room', 'chat:방', 'chat:a b', `ns:${'x'.repeat(129)}`, `${'p'.repeat(33)}:x`]) {
      expect(() => assertChannelName(name), name).toThrowError(expect.objectContaining({ code: 'INVALID_CHANNEL' }));
    }
  });

  it('puts the Realtime id before the channel for the engine, and takes it off', () => {
    expect(engineChannelOf('rt1', 'chat:a:b')).toBe('rt1:chat:a:b');
    expect(channelNameOf('rt1', 'rt1:chat:a:b')).toBe('chat:a:b');
    expect(channelNameOf('rt1', 'rt2:chat:a')).toBeUndefined();
  });

  it('accepts only Weegloo ids', () => {
    expect(() => assertId('a1B2-c_3', 'spaceId')).not.toThrow();
    expect(() => assertId('a/b', 'spaceId')).toThrowError(expect.objectContaining({ code: 'BAD_REQUEST' }));
    expect(() => assertId('', 'spaceId')).toThrowError(expect.objectContaining({ code: 'BAD_REQUEST' }));
  });
});
