import { RealtimeError } from './errors';

const CHANNEL_PATTERN = /^[a-z][a-z0-9_-]{1,31}:[A-Za-z0-9_.:@=-]{1,128}$/;

const ID_PATTERN = /^[A-Za-z0-9_-]+$/;

/** Throws unless the name is `prefix:name` as Weegloo channels are named. */
export function assertChannelName(name: string): void {
  if (typeof name !== 'string' || !CHANNEL_PATTERN.test(name)) {
    throw new RealtimeError(
      'INVALID_CHANNEL',
      `"${String(name)}" is not a channel name: use "prefix:name", where the prefix is the namespace's and the name is up to 128 letters, digits and _ - . : @ =`,
    );
  }
}

/** Throws unless the value is a Weegloo id such as a Space or Realtime id. */
export function assertId(value: string, label: string): void {
  if (typeof value !== 'string' || !ID_PATTERN.test(value)) {
    throw new RealtimeError('BAD_REQUEST', `${label} must be a Weegloo id (letters, digits, _ and -)`);
  }
}

/** The channel name the engine knows: the Realtime id before the channel. */
export function engineChannelOf(realtimeId: string, name: string): string {
  return `${realtimeId}:${name}`;
}

/** The channel name an engine channel stands for, or undefined when it belongs to another Realtime. */
export function channelNameOf(realtimeId: string, engineChannel: string): string | undefined {
  const prefix = `${realtimeId}:`;
  return engineChannel.startsWith(prefix) ? engineChannel.slice(prefix.length) : undefined;
}
