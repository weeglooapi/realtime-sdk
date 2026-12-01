/** The longest WebSocket message the gateway reads; it closes the connection on a longer one. */
export const MAX_WEBSOCKET_MESSAGE_BYTES = 65_536;

/** What centrifuge-js needs of a WebSocket class: it constructs one and sends on it. */
export type WebSocketClass = new (url: string, protocols?: string | string[]) => { send(data: unknown): void };

/** A subclass of base whose send splits a batch of commands longer than one WebSocket message into several messages. */
export function splittingWebSocketOf(base: WebSocketClass): WebSocketClass {
  void base;
  throw new Error('Not yet implemented');
}

/** Cuts a stream of length-prefixed commands into pieces of whole commands, each at most limit bytes unless one command alone is longer. */
export function framesOf(data: Uint8Array, limit: number): Uint8Array[] {
  void [data, limit];
  throw new Error('Not yet implemented');
}

/** @internal Where the command whose length prefix starts at offset ends, or -1 when the prefix or the command runs past the data. */
export function commandEndOf(data: Uint8Array, offset: number): number {
  void [data, offset];
  throw new Error('Not yet implemented');
}
