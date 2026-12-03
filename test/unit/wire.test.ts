import protobuf from 'protobufjs';
import { describe, expect, it } from 'vitest';

import { RealtimeError } from '../../src/errors';
import { decodeClientSendReply, decodeServerMessage, encodeClientSend, SendStatus } from '../../src/wire';

// The messages of realtime-engine/proto/realtimeengine/v1/client.proto and the SendStatus of channel.proto.
const root = protobuf.parse(`
  syntax = "proto3";
  package realtimeengine.v1;
  message ClientSend { string channel = 1; string message_id = 2; bytes data = 3; bytes message_salt = 4; }
  message ClientSendReply { SendStatus status = 1; bytes data = 2; string reason = 3; }
  message ServerUnsubscribe { string channel = 1; string reason = 2; uint32 code = 3; }
  message ServerMessage { oneof message { ServerUnsubscribe unsubscribe = 1; } }
  enum SendStatus {
    SEND_STATUS_UNSPECIFIED = 0; SEND_STATUS_ACCEPTED = 1; SEND_STATUS_DONE = 2;
    SEND_STATUS_BUSY = 3; SEND_STATUS_REJECTED = 4; SEND_STATUS_DUPLICATE = 5;
  }
`).root;
const ClientSend = root.lookupType('realtimeengine.v1.ClientSend');
const ClientSendReply = root.lookupType('realtimeengine.v1.ClientSendReply');
const ProtoSendStatus = root.lookupEnum('realtimeengine.v1.SendStatus');
const ServerMessage = root.lookupType('realtimeengine.v1.ServerMessage');

describe('encodeClientSend', () => {
  const salt = Uint8Array.from({ length: 16 }, (_, i) => 0xf0 + i);

  it('writes what protobuf reads as a ClientSend', () => {
    const data = new Uint8Array([0x81, 0xa1, 0x74, 0xa2, 0x68, 0x69]);
    const encoded = encodeClientSend('rt1:chat:room-1', '0d6f3c1e-message', data, salt);

    const decoded = ClientSend.toObject(ClientSend.decode(encoded), { bytes: Array });

    expect(decoded).toEqual({ channel: 'rt1:chat:room-1', messageId: '0d6f3c1e-message', data: [...data], messageSalt: [...salt] });
  });

  it('writes the same bytes as protobuf, with the salt and without the empty data field', () => {
    const expected = ClientSend.encode(ClientSend.create({ channel: 'rt1:chat:é', messageId: 'id', messageSalt: salt })).finish();

    expect([...encodeClientSend('rt1:chat:é', 'id', new Uint8Array(0), salt)]).toEqual([...expected]);
  });

  it('writes no salt field for an empty salt', () => {
    const expected = ClientSend.encode(ClientSend.create({ channel: 'rt1:chat:a', messageId: 'id', data: new Uint8Array([1]) })).finish();

    expect([...encodeClientSend('rt1:chat:a', 'id', new Uint8Array([1]), new Uint8Array(0))]).toEqual([...expected]);
  });

  it('writes lengths over 127 as multi-byte varints', () => {
    const data = new Uint8Array(70000).fill(7);

    const decoded = ClientSend.decode(encodeClientSend('rt1:chat:a', 'id', data, salt)) as unknown as { data: Uint8Array; messageSalt: Uint8Array };

    expect(decoded.data.length).toBe(70000);
    expect([...decoded.messageSalt]).toEqual([...salt]);
  });
});

describe('decodeClientSendReply', () => {
  it('reads each status the proto defines', () => {
    for (const [name, value] of Object.entries(SendStatus)) {
      const encoded = ClientSendReply.encode(ClientSendReply.create({ status: value })).finish();

      expect(decodeClientSendReply(encoded).status, name).toBe(ProtoSendStatus.values[`SEND_STATUS_${name}`]);
    }
  });

  it('reads the data and the reason', () => {
    const encoded = ClientSendReply.encode(ClientSendReply.create({ status: 4, data: new Uint8Array([1, 2]), reason: 'not joined' })).finish();

    const reply = decodeClientSendReply(encoded);

    expect({ ...reply, data: [...reply.data] }).toEqual({ status: 4, data: [1, 2], reason: 'not joined' });
  });

  it('skips fields it does not know', () => {
    const known = ClientSendReply.encode(ClientSendReply.create({ status: 2, reason: 'ok' })).finish();
    const unknown = new Uint8Array([0x20, 0x05, 0x2a, 0x02, 0x01, 0x02, 0x31, 1, 2, 3, 4, 5, 6, 7, 8, 0x3d, 1, 2, 3, 4]);

    expect(decodeClientSendReply(new Uint8Array([...unknown, ...known]))).toMatchObject({ status: 2, reason: 'ok' });
  });

  it('refuses bytes that end inside a field', () => {
    for (const bytes of [[0x08], [0x12, 0x05, 0x01], [0x08, 0xff], [0x0f]]) {
      expect(() => decodeClientSendReply(new Uint8Array(bytes)), String(bytes)).toThrowError(RealtimeError);
    }
  });

  it('reads no bytes as an unset reply', () => {
    expect(decodeClientSendReply(new Uint8Array(0))).toEqual({ status: 0, data: new Uint8Array(0), reason: '' });
  });
});

describe('decodeServerMessage', () => {
  it('reads the channel, the reason and the code of a ServerUnsubscribe', () => {
    const bytes = ServerMessage.encode({ unsubscribe: { channel: 'rt1:chat:room', reason: 'namespace deleted', code: 2100 } }).finish();

    expect(decodeServerMessage(bytes)).toEqual({ channel: 'rt1:chat:room', reason: 'namespace deleted', code: 2100 });
  });

  it('reads a ServerUnsubscribe without a code as code 0', () => {
    const bytes = ServerMessage.encode({ unsubscribe: { channel: 'rt1:chat:room', reason: 'cheating' } }).finish();

    expect(decodeServerMessage(bytes)).toEqual({ channel: 'rt1:chat:room', reason: 'cheating', code: 0 });
  });
});
