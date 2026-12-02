import protobuf from 'protobufjs';

// The centrifuge protocol messages the gateway reads and writes, with the field numbers of centrifuge-js.
const protocol = protobuf.parse(`
  syntax = "proto3";
  package protocol;
  message Publication { bytes data = 4; uint64 offset = 6; }
  message SubscribeRequest { string channel = 1; bool recover = 3; string epoch = 6; uint64 offset = 7; bytes data = 8; }
  message SubscribeResult {
    bool recoverable = 3; string epoch = 6; repeated Publication publications = 7; bool recovered = 8; uint64 offset = 9;
    bool positioned = 10; bytes data = 11; bool was_recovering = 12;
  }
  message ConnectRequest { string token = 1; map<string, SubscribeRequest> subs = 3; }
  message ConnectResult { string client = 1; string version = 2; map<string, SubscribeResult> subs = 6; }
  message UnsubscribeRequest { string channel = 1; }
  message UnsubscribeResult {}
  message Command { uint32 id = 1; ConnectRequest connect = 4; SubscribeRequest subscribe = 5; UnsubscribeRequest unsubscribe = 6; }
  message Unsubscribe { uint32 code = 2; string reason = 3; }
  message Subscribe { bool recoverable = 1; string epoch = 4; uint64 offset = 5; bool positioned = 6; bytes data = 7; }
  message Message { bytes data = 1; }
  message Push { string channel = 2; Publication pub = 4; Unsubscribe unsubscribe = 7; Message message = 8; Subscribe subscribe = 9; }
  message Reply { uint32 id = 1; Push push = 4; ConnectResult connect = 5; SubscribeResult subscribe = 6; UnsubscribeResult unsubscribe = 7; }
`).root;
const Command = protocol.lookupType('protocol.Command');
const Reply = protocol.lookupType('protocol.Reply');

// The ServerMessage of realtime-engine/proto/realtimeengine/v1/client.proto.
const ServerMessage = protobuf.parse(`
  syntax = "proto3";
  message ServerUnsubscribe { string channel = 1; string reason = 2; uint32 code = 3; }
  message ServerMessage { oneof message { ServerUnsubscribe unsubscribe = 1; } }
`).root.lookupType('ServerMessage');

/** The setTimeout of the platform, which fake timers leave in place. */
const realSetTimeout = globalThis.setTimeout;

/** A protocol message as a plain object. */
export type Fields = Record<string, unknown>;

/** Where a subscription starts in its channel's stream. */
export interface Position {
  offset: number;
  epoch: string;
}

/** What centrifuge-js uses of a WebSocket. */
interface Socket {
  binaryType: string;
  onopen: (() => void) | null;
  onmessage: ((event: { data: ArrayBuffer }) => void) | null;
  onclose: ((event: { code: number; reason: string }) => void) | null;
  onerror: ((event: unknown) => void) | null;
  send(data: Uint8Array): void;
  close(): void;
}

/** A gateway on an in-memory WebSocket: it answers the connect, subscribe and unsubscribe commands and writes the pushes it is given. */
export class InMemoryGateway {
  /** The commands the client sent, in order. */
  readonly commands: Fields[] = [];
  /** The result of a subscribe command. */
  onSubscribe: (request: Fields) => Fields = () => ({});
  /** The WebSocket class for the client's `websocket` option. */
  readonly WebSocket: new (url: string, protocol?: string) => Socket;
  private socket: Socket | undefined;

  constructor() {
    const open = (socket: Socket) => this.open(socket);
    const receive = (data: Uint8Array) => this.receive(data);
    const close = (socket: Socket) => this.close(socket);
    this.WebSocket = class InMemoryWebSocket implements Socket {
      binaryType = 'blob';
      onopen: Socket['onopen'] = null;
      onmessage: Socket['onmessage'] = null;
      onclose: Socket['onclose'] = null;
      onerror: Socket['onerror'] = null;

      constructor() {
        open(this);
      }

      send(data: Uint8Array): void {
        receive(data);
      }

      close(): void {
        close(this);
      }
    };
  }

  /** The subscribe commands the client sent, in order. */
  subscribes(): Fields[] {
    return this.commands.flatMap((command) => (command.subscribe ? [command.subscribe as Fields] : []));
  }

  /** Writes pushes in one WebSocket message, in order, and waits until the client handled them. */
  async push(...pushes: Fields[]): Promise<void> {
    this.write(pushes.map((push) => ({ push })));
    await settled();
  }

  private open(socket: Socket): void {
    this.socket = socket;
    queueMicrotask(() => socket.onopen?.());
  }

  private receive(data: Uint8Array): void {
    const reader = protobuf.Reader.create(data);
    while (reader.pos < reader.len) {
      const command = Command.toObject(Command.decodeDelimited(reader), { longs: Number });
      this.commands.push(command);
      this.answer(command);
    }
  }

  private answer(command: Fields): void {
    if (command.connect) {
      this.write([{ id: command.id, connect: { client: 'client-1', version: '0.0.0' } }]);
    } else if (command.subscribe) {
      this.write([{ id: command.id, subscribe: this.onSubscribe(command.subscribe as Fields) }]);
    } else if (command.unsubscribe) {
      this.write([{ id: command.id, unsubscribe: {} }]);
    }
  }

  private write(replies: Fields[]): void {
    const socket = this.socket;
    const writer = protobuf.Writer.create();
    for (const reply of replies) {
      Reply.encodeDelimited(Reply.fromObject(reply), writer);
    }
    const data = new Uint8Array(writer.finish()).buffer;
    queueMicrotask(() => socket?.onmessage?.({ data }));
  }

  private close(socket: Socket): void {
    if (this.socket === socket) {
      this.socket = undefined;
    }
    queueMicrotask(() => socket.onclose?.({ code: 1000, reason: '' }));
  }
}

/** Waits until the client handled what the gateway wrote, and the gateway answered what the client sent meanwhile. */
export function settled(): Promise<void> {
  return new Promise((resolve) => realSetTimeout(resolve, 0));
}

/** A push that subscribes the connection to a channel from position, with the join data. */
export function subscribePush(channel: string, position: Position, data: Uint8Array): Fields {
  return { channel, subscribe: { recoverable: true, positioned: true, ...position, data } };
}

/** A push of a publication. */
export function publicationPush(channel: string, data: Uint8Array, offset: number): Fields {
  return { channel, pub: { data, offset } };
}

/** A push that unsubscribes the connection from a channel. */
export function unsubscribePush(channel: string, code: number, reason: string): Fields {
  return { channel, unsubscribe: { code, reason } };
}

/** A push of the ServerMessage the gateway writes just before it ends a server-side subscription. */
export function serverUnsubscribePush(channel: string, code: number, reason: string): Fields {
  const data = ServerMessage.encode(ServerMessage.fromObject({ unsubscribe: { channel, reason, code } })).finish();
  return { message: { data } };
}
