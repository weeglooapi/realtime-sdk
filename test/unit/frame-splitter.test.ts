import { describe, expect, it } from 'vitest';

import { commandEndOf, framesOf, MAX_WEBSOCKET_MESSAGE_BYTES, splittingWebSocketOf } from '../../src/frame-splitter';

/** A command of length bytes filled with fill, after its varint length prefix. */
function command(length: number, fill: number): Uint8Array {
  const prefix: number[] = [];
  for (let rest = length; ; rest = Math.floor(rest / 128)) {
    if (rest < 128) {
      prefix.push(rest);
      break;
    }
    prefix.push((rest % 128) | 0x80);
  }
  return concat(Uint8Array.from(prefix), new Uint8Array(length).fill(fill));
}

function concat(...parts: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((sum, part) => sum + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.byteLength;
  }
  return out;
}

/** Whether bytes are whole commands and nothing else. */
function isWholeCommands(bytes: Uint8Array): boolean {
  let offset = 0;
  while (offset < bytes.byteLength) {
    offset = commandEndOf(bytes, offset);
    if (offset < 0) {
      return false;
    }
  }
  return true;
}

describe('framesOf', () => {
  it('leaves a batch that fits one message whole', () => {
    const data = concat(command(30_000, 1), command(30_000, 2));

    expect(framesOf(data, MAX_WEBSOCKET_MESSAGE_BYTES)).toEqual([data]);
  });

  it('cuts a longer batch between commands into messages of at most the limit, in order', () => {
    const data = concat(...Array.from({ length: 40 }, (_, i) => command(4_000 + i, i)));

    const frames = framesOf(data, MAX_WEBSOCKET_MESSAGE_BYTES);

    expect(frames.length).toBeGreaterThan(1);
    expect(frames.every((frame) => frame.byteLength <= MAX_WEBSOCKET_MESSAGE_BYTES && isWholeCommands(frame))).toBe(true);
    expect(concat(...frames)).toEqual(data);
  });

  it('puts as many commands in a message as fit', () => {
    const data = concat(command(30_000, 1), command(30_000, 2), command(30_000, 3));

    expect(framesOf(data, MAX_WEBSOCKET_MESSAGE_BYTES).map((frame) => frame.byteLength)).toEqual([60_006, 30_003]);
  });

  it('sends a command longer than the limit on its own', () => {
    const data = concat(command(10, 1), command(70_000, 2), command(10, 3));

    expect(framesOf(data, MAX_WEBSOCKET_MESSAGE_BYTES).map((frame) => frame.byteLength)).toEqual([11, 70_003, 11]);
  });

  it('sends bytes that are not whole commands as they are', () => {
    const data = concat(command(40_000, 1), command(40_000, 2)).subarray(0, 70_000);

    expect(framesOf(data, MAX_WEBSOCKET_MESSAGE_BYTES)).toEqual([data]);
  });
});

describe('commandEndOf', () => {
  it('reads a length prefix of several bytes', () => {
    expect(commandEndOf(command(300, 1), 0)).toBe(302);
    expect(commandEndOf(concat(command(5, 1), command(70_000, 2)), 6)).toBe(6 + 3 + 70_000);
  });

  it('returns -1 for a prefix or a command that runs past the data', () => {
    expect(commandEndOf(Uint8Array.from([0x80, 0x80]), 0)).toBe(-1);
    expect(commandEndOf(command(300, 1).subarray(0, 301), 0)).toBe(-1);
    expect(commandEndOf(Uint8Array.from([0xff, 0xff, 0xff, 0xff, 0xff, 0x01]), 0)).toBe(-1);
  });
});

describe('splittingWebSocketOf', () => {
  class RecordingSocket {
    readonly sent: unknown[] = [];

    constructor(
      readonly url: string,
      readonly protocol?: string,
    ) {}

    send(data: unknown): void {
      this.sent.push(data);
    }
  }

  it('sends a long batch as several messages in order and anything else as it is', () => {
    const Splitting = splittingWebSocketOf(RecordingSocket);
    const socket = new Splitting('wss://gateway.example/connection/websocket', 'centrifuge-protobuf') as unknown as RecordingSocket;
    const short = command(10, 1);
    const long = concat(...Array.from({ length: 20 }, (_, i) => command(4_000, i)));

    socket.send(short);
    socket.send('text');
    socket.send(long);

    expect(socket.url).toBe('wss://gateway.example/connection/websocket');
    expect(socket.protocol).toBe('centrifuge-protobuf');
    expect(socket.sent[0]).toBe(short);
    expect(socket.sent[1]).toBe('text');
    const frames = socket.sent.slice(2) as Uint8Array[];
    expect(frames.length).toBe(2);
    expect(concat(...frames)).toEqual(long);
  });
});
