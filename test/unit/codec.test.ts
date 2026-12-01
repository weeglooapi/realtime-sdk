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
