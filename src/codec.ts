import { Decoder, Encoder } from '@msgpack/msgpack';

import { RealtimeError } from './errors';

const EMPTY = new Uint8Array(0);
/** How deep arrays and maps may nest in data; the gateway refuses deeper data. */
const MAX_DEPTH = 64;

/** Turns app values into the MessagePack the channels read, and back. */
export class PayloadCodec {
  private readonly encoder: Encoder;
  private readonly decoder = new Decoder();

  constructor(forceFloat32: boolean) {
    this.encoder = new Encoder({ ignoreUndefined: true, forceFloat32, maxDepth: MAX_DEPTH });
  }

  /** MessagePack of a value; no bytes for undefined. */
  encode(value: unknown): Uint8Array {
    if (value === undefined) {
      return EMPTY;
    }
    try {
      return this.encoder.encode(value);
    } catch (cause) {
      throw new RealtimeError('BAD_REQUEST', `data cannot be sent as MessagePack: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
    }
  }

  /** The value of MessagePack bytes, which other users may have written; undefined for no bytes. */
  decode(bytes: Uint8Array | undefined): unknown {
    if (!bytes || bytes.length === 0) {
      return undefined;
    }
    try {
      assertWellFormed(bytes);
      return this.decoder.decode(bytes);
    } catch (cause) {
      throw new RealtimeError('DECODE_FAILED', 'data from the channel is not MessagePack', { cause });
    }
  }
}

/** A value's own bytes and how many values it holds. */
interface ValueHeader {
  size: number;
  children: number;
}

/**
 * Throws unless the bytes are exactly one MessagePack value. Every value takes at least a byte, so a container may not declare
 * more values than bytes remain: the decoder allocates a container's declared length before reading it, and a few kilobytes of
 * nested headers would otherwise make it allocate gigabytes.
 */
function assertWellFormed(bytes: Uint8Array): void {
  let position = 0;
  let pending = 1;
  while (pending > 0) {
    const header = headerAt(bytes, position);
    position += header.size;
    pending += header.children - 1;
    if (position > bytes.length || pending > bytes.length - position) {
      throw new Error('a length runs past the end');
    }
  }
  if (position !== bytes.length) {
    throw new Error('bytes after the value');
  }
}

function headerAt(bytes: Uint8Array, position: number): ValueHeader {
  const type = byteAt(bytes, position);
  if (type <= 0x7f || type >= 0xe0) {
    return { size: 1, children: 0 };
  }
  if (type <= 0x8f) {
    return { size: 1, children: 2 * (type & 0x0f) };
  }
  if (type <= 0x9f) {
    return { size: 1, children: type & 0x0f };
  }
  if (type <= 0xbf) {
    return { size: 1 + (type & 0x1f), children: 0 };
  }
  return headerOfTyped(bytes, position, type);
}

function headerOfTyped(bytes: Uint8Array, position: number, type: number): ValueHeader {
  switch (type) {
    case 0xc0:
    case 0xc2:
    case 0xc3:
      return { size: 1, children: 0 };
    case 0xc4:
    case 0xd9:
      return { size: 2 + lengthAt(bytes, position + 1, 1), children: 0 };
    case 0xc5:
    case 0xda:
      return { size: 3 + lengthAt(bytes, position + 1, 2), children: 0 };
    case 0xc6:
    case 0xdb:
      return { size: 5 + lengthAt(bytes, position + 1, 4), children: 0 };
    case 0xc7:
      return { size: 3 + lengthAt(bytes, position + 1, 1), children: 0 };
    case 0xc8:
      return { size: 4 + lengthAt(bytes, position + 1, 2), children: 0 };
    case 0xc9:
      return { size: 6 + lengthAt(bytes, position + 1, 4), children: 0 };
    case 0xdc:
      return { size: 3, children: lengthAt(bytes, position + 1, 2) };
    case 0xdd:
      return { size: 5, children: lengthAt(bytes, position + 1, 4) };
    case 0xde:
      return { size: 3, children: 2 * lengthAt(bytes, position + 1, 2) };
    case 0xdf:
      return { size: 5, children: 2 * lengthAt(bytes, position + 1, 4) };
    default:
      return { size: fixedSizeOf(type), children: 0 };
  }
}

/** The size of the numbers and fixed extensions, which carry no length. */
function fixedSizeOf(type: number): number {
  const sizes: Record<number, number> = {
    0xca: 5, 0xcb: 9, 0xcc: 2, 0xcd: 3, 0xce: 5, 0xcf: 9, 0xd0: 2, 0xd1: 3, 0xd2: 5, 0xd3: 9,
    0xd4: 3, 0xd5: 4, 0xd6: 6, 0xd7: 10, 0xd8: 18,
  };
  const size = sizes[type];
  if (size === undefined) {
    throw new Error(`type byte 0x${type.toString(16)} is not MessagePack`);
  }
  return size;
}

function lengthAt(bytes: Uint8Array, position: number, width: 1 | 2 | 4): number {
  let length = 0;
  for (let i = 0; i < width; i++) {
    length = length * 256 + byteAt(bytes, position + i);
  }
  return length;
}

function byteAt(bytes: Uint8Array, position: number): number {
  if (position >= bytes.length) {
    throw new Error('the value ends early');
  }
  return bytes[position] as number;
}
