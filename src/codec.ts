import { Decoder, Encoder } from '@msgpack/msgpack';

import { RealtimeError } from './errors';

const EMPTY = new Uint8Array(0);

/** Turns app values into the MessagePack the channels read, and back. */
export class PayloadCodec {
  private readonly encoder: Encoder;
  private readonly decoder = new Decoder();

  constructor(forceFloat32: boolean) {
    this.encoder = new Encoder({ ignoreUndefined: true, forceFloat32 });
  }

  /** MessagePack of a value; no bytes for undefined. */
  encode(value: unknown): Uint8Array {
    return value === undefined ? EMPTY : this.encoder.encode(value);
  }

  /** The value of MessagePack bytes; undefined for no bytes. */
  decode(bytes: Uint8Array | undefined): unknown {
    if (!bytes || bytes.length === 0) {
      return undefined;
    }
    try {
      return this.decoder.decode(bytes);
    } catch (cause) {
      throw new RealtimeError('DECODE_FAILED', 'data from the channel is not MessagePack', { cause });
    }
  }
}
