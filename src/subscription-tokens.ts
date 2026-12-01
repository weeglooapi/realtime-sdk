import { UnauthorizedError } from 'centrifuge/build/protobuf';

import { RealtimeError } from './errors';
import type { SubscriptionToken, TokenClient } from './token-client';

const MAX_CHANNELS_PER_REQUEST = 20;
const GRANT_REUSE_MS = 60_000;

/** Access data the namespace's access Script reads, such as an invitation code. */
export type AccessData = Record<string, unknown>;

/** Learns why a channel got no subscription token. */
export type SubscriptionTokenRefusal = (channel: string, error: RealtimeError) => void;

/** Names the channels of a token group the client is in, which one request may cover. */
export type TokenGroupMembers = (group: string) => string[];

interface PendingRequest {
  channel: string;
  resolve: (token: string) => void;
  reject: (error: unknown) => void;
}

interface PendingBatch {
  data: AccessData | undefined;
  requests: PendingRequest[];
  channels: Set<string>;
}

/** A token granted for channels that have not asked for it yet. */
interface Grant {
  token: string;
  unused: Set<string>;
  until: number;
}

/**
 * The channels one subscription token may cover: those of a namespace subscribed with the same access data. Each group is asked
 * for apart, so a refusal of one namespace does not fail the channels of another.
 */
export function tokenGroupOf(channel: string, data: AccessData | undefined): string {
  const prefix = channel.slice(0, channel.indexOf(':'));
  return data === undefined ? prefix : `${prefix}\n${JSON.stringify(data)}`;
}

/**
 * Gets subscription tokens with as few requests as it can, since each request runs the namespace's access Script: the channels of
 * a group asking in the same turn share one request, a request also covers the group's other channels, and the token it brings is
 * handed to each of those once when it asks, as when its own token runs out or a retry comes.
 */
export class SubscriptionTokenBatcher {
  private readonly pending = new Map<string, PendingBatch>();
  private readonly grants = new Map<string, Grant>();

  constructor(
    private readonly tokens: TokenClient,
    private readonly onRefusal: SubscriptionTokenRefusal,
    private readonly membersOf: TokenGroupMembers,
  ) {}

  /** A subscription token that names the channel. A refusal fails as unauthorized; a temporary failure as itself. */
  request(channel: string, data: AccessData | undefined): Promise<string> {
    const group = tokenGroupOf(channel, data);
    const granted = this.takeGranted(group, channel);
    if (granted !== undefined) {
      return Promise.resolve(granted);
    }
    return new Promise((resolve, reject) => {
      const batch = this.batchOf(group, data);
      batch.requests.push({ channel, resolve, reject });
      batch.channels.add(channel);
      if (batch.channels.size >= MAX_CHANNELS_PER_REQUEST) {
        void this.flush(group, batch);
      }
    });
  }

  /** The token a recent request of the group brought for this channel, once. */
  private takeGranted(group: string, channel: string): string | undefined {
    const grant = this.grants.get(group);
    if (!grant || grant.until < Date.now() || !grant.unused.delete(channel)) {
      return undefined;
    }
    return grant.token;
  }

  private batchOf(group: string, data: AccessData | undefined): PendingBatch {
    const current = this.pending.get(group);
    if (current) {
      return current;
    }
    const batch: PendingBatch = { data, requests: [], channels: new Set() };
    this.pending.set(group, batch);
    setTimeout(() => void this.flush(group, batch), 0);
    return batch;
  }

  private async flush(group: string, batch: PendingBatch): Promise<void> {
    if (this.pending.get(group) !== batch) {
      return;
    }
    this.pending.delete(group);
    try {
      const granted = await this.tokens.createSubscriptionToken(this.withOtherMembers(group, batch.channels), batch.data);
      this.remember(group, granted, batch.channels);
      this.settle(batch, granted);
    } catch (error) {
      this.fail(batch, error);
    }
  }

  /** The channels that asked, then the group's other channels, up to what one request may name. */
  private withOtherMembers(group: string, asked: Set<string>): string[] {
    const channels = [...asked];
    for (const member of this.membersOf(group)) {
      if (channels.length >= MAX_CHANNELS_PER_REQUEST) {
        break;
      }
      if (!asked.has(member)) {
        channels.push(member);
      }
    }
    return channels;
  }

  private remember(group: string, granted: SubscriptionToken, asked: Set<string>): void {
    const unused = new Set(granted.channels.filter((channel) => !asked.has(channel)));
    this.grants.set(group, { token: granted.token, unused, until: Date.now() + GRANT_REUSE_MS });
  }

  private settle(batch: PendingBatch, granted: SubscriptionToken): void {
    const allowed = new Set(granted.channels);
    for (const request of batch.requests) {
      if (allowed.has(request.channel)) {
        request.resolve(granted.token);
      } else {
        this.refuse(request, new RealtimeError('FORBIDDEN', `the access Script did not allow ${request.channel}`));
      }
    }
  }

  private fail(batch: PendingBatch, error: unknown): void {
    const failure = error instanceof RealtimeError ? error : new RealtimeError('UNAVAILABLE', 'no subscription token', { cause: error });
    for (const request of batch.requests) {
      if (failure.retryable) {
        request.reject(failure);
      } else {
        this.refuse(request, failure);
      }
    }
  }

  private refuse(request: PendingRequest, error: RealtimeError): void {
    this.onRefusal(request.channel, error);
    request.reject(new UnauthorizedError(error.message));
  }
}
