/** The longest WebSocket message the gateway reads; it closes the connection on a longer one. */
export const MAX_WEBSOCKET_MESSAGE_BYTES = 65_536;

/** The longest length prefix of a command: a uint32 varint. */
const MAX_LENGTH_PREFIX_BYTES = 5;

/** What centrifuge-js needs of a WebSocket class: it constructs one and sends on it. */
export type WebSocketClass = new (...args: any[]) => { send(data: unknown): void };

/** A subclass of base whose send splits a batch of commands longer than one WebSocket message into several messages. */
export function splittingWebSocketOf(base: WebSocketClass): WebSocketClass {
  return class SplittingWebSocket extends base {
    override send(data: unknown): void {
      if (!(data instanceof Uint8Array)) {
        super.send(data);
        return;
      }
      for (const frame of framesOf(data, MAX_WEBSOCKET_MESSAGE_BYTES)) {
        super.send(frame);
      }
    }
  };
}

/** Cuts a stream of length-prefixed commands into pieces of whole commands, each at most limit bytes unless one command alone is longer. */
export function framesOf(data: Uint8Array, limit: number): Uint8Array[] {
  if (data.byteLength <= limit) {
    return [data];
  }
  const frames: Uint8Array[] = [];
  let start = 0;
  let end = 0;
  while (end < data.byteLength) {
    const next = commandEndOf(data, end);
    if (next < 0) {
      return [data];
    }
    if (next - start > limit && end > start) {
      frames.push(data.subarray(start, end));
      start = end;
    }
    end = next;
  }
  frames.push(data.subarray(start, end));
  return frames;
}

/** @internal Where the command whose length prefix starts at offset ends, or -1 when the prefix or the command runs past the data. */
export function commandEndOf(data: Uint8Array, offset: number): number {
  let length = 0;
  for (let i = 0; i < MAX_LENGTH_PREFIX_BYTES && offset + i < data.byteLength; i++) {
    const octet = data[offset + i];
    length += (octet & 0x7f) * 2 ** (7 * i);
    if (octet < 0x80) {
      const end = offset + i + 1 + length;
      return end <= data.byteLength ? end : -1;
    }
  }
  return -1;
}
