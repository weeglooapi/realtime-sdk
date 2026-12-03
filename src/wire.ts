import { RealtimeError } from './errors';

/** What the channel did with a sent message (proto `SendStatus`). */
export const SendStatus = {
  ACCEPTED: 1,
  DONE: 2,
  BUSY: 3,
  REJECTED: 4,
  DUPLICATE: 5,
} as const;

/** The reply of the RPC method "send" (proto `ClientSendReply`). */
export interface ClientSendReply {
  status: number;
  data: Uint8Array;
  reason: string;
}

const WIRE_VARINT = 0;
const WIRE_FIXED64 = 1;
const WIRE_LENGTH_DELIMITED = 2;
const WIRE_FIXED32 = 5;

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder();

/** Protobuf of a message to a channel (proto `ClientSend`): the data of the RPC method "send". */
export function encodeClientSend(channel: string, messageId: string, data: Uint8Array, salt: Uint8Array): Uint8Array {
  const fields = [lengthDelimited(1, utf8Encoder.encode(channel)), lengthDelimited(2, utf8Encoder.encode(messageId))];
  if (data.length > 0) {
    fields.push(lengthDelimited(3, data));
  }
  if (salt.length > 0) {
    fields.push(lengthDelimited(4, salt));
  }
  return concat(fields);
}

/** A server-side subscription the gateway is about to end, and why (proto `ServerUnsubscribe`). */
export interface ServerUnsubscribe {
  /** The engine channel: "<realtime id>:<channel>". */
  channel: string;
  reason: string;
  /** The code the gateway ends the subscription with; 0 when it sends none. */
  code: number;
}

/** Reads an asynchronous message from the gateway (proto `ServerMessage`); undefined for a kind this SDK does not know. */
export function decodeServerMessage(bytes: Uint8Array): ServerUnsubscribe | undefined {
  const reader = new ProtoReader(bytes);
  let unsubscribe: ServerUnsubscribe | undefined;
  while (!reader.done()) {
    const tag = reader.varint();
    if (tag === 1 * 8 + WIRE_LENGTH_DELIMITED) {
      unsubscribe = decodeServerUnsubscribe(reader.bytes());
    } else {
      reader.skip(tag % 8);
    }
  }
  return unsubscribe;
}

function decodeServerUnsubscribe(bytes: Uint8Array): ServerUnsubscribe {
  const reader = new ProtoReader(bytes);
  const unsubscribe: ServerUnsubscribe = { channel: '', reason: '', code: 0 };
  while (!reader.done()) {
    const tag = reader.varint();
    if (tag === 1 * 8 + WIRE_LENGTH_DELIMITED) {
      unsubscribe.channel = utf8Decoder.decode(reader.bytes());
    } else if (tag === 2 * 8 + WIRE_LENGTH_DELIMITED) {
      unsubscribe.reason = utf8Decoder.decode(reader.bytes());
    } else if (tag === 3 * 8 + WIRE_VARINT) {
      unsubscribe.code = reader.varint();
    } else {
      reader.skip(tag % 8);
    }
  }
  return unsubscribe;
}

/** Reads the reply data of the RPC method "send". */
export function decodeClientSendReply(bytes: Uint8Array): ClientSendReply {
  const reader = new ProtoReader(bytes);
  const reply: ClientSendReply = { status: 0, data: new Uint8Array(0), reason: '' };
  while (!reader.done()) {
    const tag = reader.varint();
    readField(reader, tag, reply);
  }
  return reply;
}

function readField(reader: ProtoReader, tag: number, reply: ClientSendReply): void {
  const field = Math.floor(tag / 8);
  const wireType = tag % 8;
  if (field === 1 && wireType === WIRE_VARINT) {
    reply.status = reader.varint();
  } else if (field === 2 && wireType === WIRE_LENGTH_DELIMITED) {
    reply.data = reader.bytes();
  } else if (field === 3 && wireType === WIRE_LENGTH_DELIMITED) {
    reply.reason = utf8Decoder.decode(reader.bytes());
  } else {
    reader.skip(wireType);
  }
}

function lengthDelimited(field: number, value: Uint8Array): Uint8Array {
  return concat([varint(field * 8 + WIRE_LENGTH_DELIMITED), varint(value.length), value]);
}

function varint(value: number): Uint8Array {
  const bytes: number[] = [];
  let rest = value;
  while (rest > 0x7f) {
    bytes.push((rest % 0x80) | 0x80);
    rest = Math.floor(rest / 0x80);
  }
  bytes.push(rest);
  return Uint8Array.from(bytes);
}

function concat(parts: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((size, part) => size + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

/** Reads protobuf fields from bytes, refusing reads past their end. */
class ProtoReader {
  private position = 0;

  constructor(private readonly input: Uint8Array) {}

  done(): boolean {
    return this.position >= this.input.length;
  }

  varint(): number {
    let value = 0;
    for (let shift = 0; shift < 64; shift += 7) {
      const byte = this.byte();
      value += (byte & 0x7f) * 2 ** shift;
      if (byte < 0x80) {
        return value;
      }
    }
    throw malformed();
  }

  bytes(): Uint8Array {
    const length = this.varint();
    const end = this.position + length;
    if (end > this.input.length) {
      throw malformed();
    }
    const value = this.input.subarray(this.position, end);
    this.position = end;
    return value;
  }

  skip(wireType: number): void {
    if (wireType === WIRE_VARINT) {
      this.varint();
    } else if (wireType === WIRE_LENGTH_DELIMITED) {
      this.bytes();
    } else if (wireType === WIRE_FIXED64 || wireType === WIRE_FIXED32) {
      this.advance(wireType === WIRE_FIXED64 ? 8 : 4);
    } else {
      throw malformed();
    }
  }

  private advance(count: number): void {
    if (this.position + count > this.input.length) {
      throw malformed();
    }
    this.position += count;
  }

  private byte(): number {
    if (this.done()) {
      throw malformed();
    }
    return this.input[this.position++] as number;
  }
}

function malformed(): RealtimeError {
  return new RealtimeError('DECODE_FAILED', 'the gateway sent bytes that are not the expected protobuf message');
}
