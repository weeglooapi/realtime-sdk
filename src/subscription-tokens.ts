import { UnauthorizedError } from 'centrifuge/build/protobuf';

import { RealtimeError } from './errors';
import type { SubscriptionToken, TokenClient } from './token-client';

const MAX_CHANNELS_PER_REQUEST = 20;

/** Access data the namespace's access Script reads, such as an invitation code. */
export type AccessData = Record<string, unknown>;

/** Learns why a channel got no subscription token. */
export type SubscriptionTokenRefusal = (channel: string, error: RealtimeError) => void;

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

/**
 * Asks for the subscription tokens wanted in the same turn in one request per namespace and access data, so each access Script
 * runs once for them. One request per namespace keeps a refusal of one namespace from failing the channels of another.
 */
export class SubscriptionTokenBatcher {
  private readonly pending = new Map<string, PendingBatch>();

  constructor(
    private readonly tokens: TokenClient,
    private readonly onRefusal: SubscriptionTokenRefusal,
  ) {}

  /** A subscription token that names the channel. A refusal fails as unauthorized; a temporary failure as itself. */
  request(channel: string, data: AccessData | undefined): Promise<string> {
    return new Promise((resolve, reject) => {
      const key = keyOf(channel, data);
      const batch = this.batchOf(key, data);
      batch.requests.push({ channel, resolve, reject });
      batch.channels.add(channel);
      if (batch.channels.size >= MAX_CHANNELS_PER_REQUEST) {
        void this.flush(key, batch);
      }
    });
  }

  private batchOf(key: string, data: AccessData | undefined): PendingBatch {
    const current = this.pending.get(key);
    if (current) {
      return current;
    }
    const batch: PendingBatch = { data, requests: [], channels: new Set() };
    this.pending.set(key, batch);
    setTimeout(() => void this.flush(key, batch), 0);
    return batch;
  }

  private async flush(key: string, batch: PendingBatch): Promise<void> {
    if (this.pending.get(key) !== batch) {
      return;
    }
    this.pending.delete(key);
    try {
      this.settle(batch, await this.tokens.createSubscriptionToken([...batch.channels], batch.data));
    } catch (error) {
      this.fail(batch, error);
    }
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

function keyOf(channel: string, data: AccessData | undefined): string {
  const prefix = channel.slice(0, channel.indexOf(':'));
  return data === undefined ? prefix : `${prefix}\n${JSON.stringify(data)}`;
}
