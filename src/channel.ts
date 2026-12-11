import { unsubscribedCodes } from 'centrifuge/build/protobuf';
import type {
  Centrifuge,
  ClientInfo,
  PublicationContext,
  StreamPosition,
  SubscribedContext as CentrifugeSubscribedContext,
  Subscription,
  SubscriptionErrorContext,
} from 'centrifuge/build/protobuf';

import { callFailureOf, isCallError } from './call-errors';
import type { PayloadCodec } from './codec';
import { Emitter } from './emitter';
import { RealtimeError } from './errors';
import { sendMessage, type ResultWatch, type SendOptions, type SendResult } from './sender';
import type { AccessData } from './subscription-tokens';

/** Where a channel stands. `unsubscribed` is final: subscribe again for a new channel object. */
export type ChannelStatus = 'subscribing' | 'subscribed' | 'unsubscribed';

/** A connection in a channel. */
export interface Member {
  userId: string;
  clientId: string;
}

/** How many are in a channel. */
export interface PresenceStats {
  /** Connections. */
  clients: number;
  /** Distinct users. */
  users: number;
}

/** When a `state` event comes. */
export interface StateContext {
  channel: string;
  /** False for the first state of the subscription; true when it replaces a state the app built before. */
  resubscribed: boolean;
}

/** Where a message came from. */
export interface MessageContext {
  channel: string;
  /** Position in the channel's stream, in namespaces with recovery. */
  offset?: number;
  /**
   * The id of this client's sent message this answers: every broadcast of an immediate-mode message, and tick results the handler
   * tied to one. Only among the latest 1,000 messages the channel object sent; never for messages of other connections.
   */
  messageId?: string;
}

/** Why the subscription is being made again. */
export interface SubscribingContext {
  channel: string;
  code: number;
  reason: string;
}

/** The subscription that is in place. */
export interface SubscribedContext {
  channel: string;
  /** Every missed message comes next as `message` events, and no `state` came. */
  recovered: boolean;
}

/** Why a channel ended. */
export interface UnsubscribedContext {
  channel: string;
  /**
   * 0: `unsubscribe()`. 1: no subscription token (see `error`). 403: the channel refused the subscription (`reason`, such as
   * `forbidden`, `kicked`, `full`). 2000: the server took the connection out of the channel (`reason` tells why when it did). 2100: the
   * channel's namespace was deleted or made again under the same name. 2500: the server was to subscribe the connection to a channel
   * it put it in again (a resync) and did not within 10 s. Others: the gateway's codes.
   */
  code: number;
  reason: string;
  /** Details when the SDK knows more than the code. */
  error?: RealtimeError;
}

/** Events of a channel. */
export interface ChannelEvents {
  /** The data the channel's handler gives a new subscriber, such as the current state. Replace what the app built with it. */
  state: (data: unknown, context: StateContext) => void;
  /** A message of the channel, live or recovered after a reconnect, in order. */
  message: (data: unknown, context: MessageContext) => void;
  /** A connection joined (namespaces with Visible presence, subscribed with `presence: true`). */
  join: (member: Member) => void;
  /** A connection left. */
  leave: (member: Member) => void;
  /** The subscription is being made again, such as after a reconnect or a resync (code 2500). */
  subscribing: (context: SubscribingContext) => void;
  /** The subscription is in place. */
  subscribed: (context: SubscribedContext) => void;
  /** The channel ended for good. */
  unsubscribed: (context: UnsubscribedContext) => void;
  /** A problem the SDK is working around, such as a retry. */
  error: (error: RealtimeError) => void;
}

/** How to subscribe to a channel. */
export interface SubscribeOptions {
  /** Sent to the channel's handler with the subscription (MessagePack, at most 4 KiB). The handler may refuse on it. */
  data?: unknown;
  /** Receive `join` and `leave` events. Only namespaces with Visible presence send them. */
  presence?: boolean;
  /**
   * The namespace uses the Token policy: get a subscription token from Weegloo first. Its access Script runs then and again at each
   * token refresh (about every 10 minutes) with `accessData`, so it must give the same answer for the same data.
   */
  subscriptionToken?: boolean | { accessData?: AccessData };
}

/** What a channel needs from the client that holds it. @internal */
export interface ChannelHost {
  readonly codec: PayloadCodec;
  readonly timeout: number;
  isDisconnected(): boolean;
  /** The id the connection is known by, once connected. */
  userId(): string | undefined;
  centrifuge(): Centrifuge | undefined;
  subscriptionToken(channel: RealtimeChannel, data: AccessData | undefined): Promise<string>;
  release(channel: RealtimeChannel): void;
}

/** How a client-side channel subscribes. @internal */
export interface ChannelSubscription {
  data: Uint8Array | undefined;
  presence: boolean;
  token: { data: AccessData | undefined; group: string } | undefined;
}

interface StatusWaiter {
  resolve: () => void;
  reject: (error: RealtimeError) => void;
  timer: ReturnType<typeof setTimeout>;
}

/** A message on its way and the answer it got, once its publication came. */
interface ResultSlot {
  messageId: string;
  answer?: { data: unknown };
  notify?: () => void;
}

const SERVER_UNSUBSCRIBE_CODE = 2000;
/** The code of a server-side unsubscribe the gateway follows by subscribing the connection to the channel again, in place. */
const RESYNC_CODE = 2500;
/** How long a server-side channel waits for the subscription that follows a resync. */
const RESYNC_TIMEOUT_MS = 10000;
const TRANSPORT_CLOSED_CODE = 1;
/** The publication tag that holds the result tag of the message the publication answers. */
const RESULT_TAG = 'mid';
/** The publication tag that marks the data as the messages one tick of the channel batched, each [result tag or nil, data]. */
const BATCH_TAG = 'batch';
/** How many sent messages a channel still names by their result tags once their sending ended. */
const REMEMBERED_SENT_MESSAGES = 1000;
/** centrifuge-js reports these itself with the token error as a string; the SDK reports the error with its details instead. */
const TOKEN_ERROR_TYPES: ReadonlySet<string> = new Set(['subscribeToken', 'refreshToken']);

/** A channel the client is in: by its own subscription, or by the server's. */
export class RealtimeChannel extends Emitter<ChannelEvents> {
  /** The channel name, `prefix:name`. */
  readonly name: string;
  /** True when the server put the connection in the channel; only the server can take it out. */
  readonly serverSide: boolean;
  /** @internal */
  readonly engineChannel: string;
  private currentStatus: ChannelStatus = 'subscribing';
  private lastJoinData: unknown;
  private stateGiven = false;
  /** Where the channel's stream was at the latest subscription and message: what a resync continues from. */
  private streamOffset = 0;
  private streamEpoch = '';
  private resyncTimer: ReturnType<typeof setTimeout> | undefined;
  private subscription: Subscription | undefined;
  private tokenRefusal: RealtimeError | undefined;
  private readonly waiters = new Set<StatusWaiter>();
  /** The messages being sent, by their result tags. */
  private readonly results = new Map<string, ResultSlot>();
  /** The ids of the latest messages whose sending ended, by their result tags, oldest first. */
  private readonly sentMessageIds = new Map<string, string>();

  private constructor(
    private readonly host: ChannelHost,
    name: string,
    engineChannel: string,
    private readonly options: ChannelSubscription | undefined,
  ) {
    super();
    this.name = name;
    this.engineChannel = engineChannel;
    this.serverSide = options === undefined;
  }

  /** A channel of the client: subscribed by the client with `options`, or by the server without them. @internal */
  static create(host: ChannelHost, name: string, engineChannel: string, options: ChannelSubscription | undefined): RealtimeChannel {
    return new RealtimeChannel(host, name, engineChannel, options);
  }

  /** Where the channel stands. */
  get status(): ChannelStatus {
    return this.currentStatus;
  }

  /** The data of the latest `state` event: what the channel's handler gave on the latest subscription it could not recover. */
  get joinData(): unknown {
    return this.lastJoinData;
  }

  /** The token group of a channel subscribed with a subscription token. @internal */
  get tokenGroup(): string | undefined {
    return this.options?.token?.group;
  }

  /** Sends a message to the channel's handler, waiting for the subscription first. */
  send(data: unknown, options?: SendOptions): Promise<SendResult> {
    return sendMessage(
      {
        engineChannel: this.engineChannel,
        whenSubscribed: () => this.whenSubscribed(),
        userId: () => this.host.userId(),
        rpc: (request) => this.rpc(request),
        watchResult: (resultTag, messageId) => this.watchResult(resultTag, messageId),
      },
      this.host.codec,
      data,
      options,
    );
  }

  /** Who is in the channel (namespaces with Visible presence). */
  async presence(): Promise<Member[]> {
    const result = await this.askPresence(() => this.subscription?.presence() ?? this.requireCentrifuge().presence(this.engineChannel));
    return Object.values(result.clients).map(memberOf);
  }

  /** How many are in the channel (namespaces with Visible or Hidden presence). */
  async presenceStats(): Promise<PresenceStats> {
    const result = await this.askPresence(() => this.subscription?.presenceStats() ?? this.requireCentrifuge().presenceStats(this.engineChannel));
    return { clients: result.numClients, users: result.numUsers };
  }

  /** Leaves the channel. The channel object ends; subscribe again for a new one. */
  unsubscribe(): void {
    if (this.serverSide) {
      throw new RealtimeError('SERVER_SUBSCRIPTION', `the server put this connection in ${this.name}; only the server can take it out`);
    }
    if (this.currentStatus === 'unsubscribed') {
      return;
    }
    const centrifuge = this.host.centrifuge();
    if (this.subscription && centrifuge) {
      centrifuge.removeSubscription(this.subscription);
      return;
    }
    this.handleUnsubscribed(unsubscribedCodes.unsubscribeCalled, 'unsubscribe called');
  }

  /** Creates the client-side subscription on the client and starts it. @internal */
  attach(centrifuge: Centrifuge): void {
    if (!this.options || this.subscription || this.currentStatus === 'unsubscribed') {
      return;
    }
    const token = this.options.token;
    const subscription = centrifuge.newSubscription(this.engineChannel, {
      data: this.options.data,
      joinLeave: this.options.presence,
      getToken: token ? () => this.subscriptionToken(token.data) : null,
    });
    this.subscription = subscription;
    this.bind(subscription);
    subscription.subscribe();
  }

  /** Keeps why a subscription token was refused, for the unsubscribed event that follows. @internal */
  recordTokenRefusal(error: RealtimeError): void {
    this.tokenRefusal = error;
    this.emit('error', error);
  }

  /** @internal */
  handleSubscribing(code: number, reason: string): void {
    this.setStatus('subscribing');
    this.emit('subscribing', { channel: this.name, code, reason });
  }

  /**
   * Gives the join data as state unless the subscription recovered every missed message, or, after a resync, continues where the
   * channel was. The messages that came with the subscription follow it. @internal
   */
  handleSubscribed(context: Pick<CentrifugeSubscribedContext, 'wasRecovering' | 'recovered' | 'data' | 'streamPosition'>): void {
    const recovered = this.stopWaitingForResync() ? this.continuesAt(context.streamPosition) : context.wasRecovering && context.recovered;
    const resubscribed = this.stateGiven;
    this.moveTo(context.streamPosition);
    this.setStatus('subscribed');
    this.tokenRefusal = undefined;
    if (!(resubscribed && recovered)) {
      this.giveState(context.data, resubscribed);
    }
    if (this.currentStatus === 'subscribed') {
      this.emit('subscribed', { channel: this.name, recovered });
    }
  }

  /** @internal */
  handlePublication(context: Pick<PublicationContext, 'data' | 'offset' | 'tags'>): void {
    if (context.offset !== undefined) {
      this.streamOffset = context.offset;
    }
    if (context.tags?.[BATCH_TAG]) {
      this.emitDecoded(context.data, (batch) => this.deliverBatch(batch, context.offset));
      return;
    }
    this.deliverMessage(context.data, context.offset, context.tags?.[RESULT_TAG] || undefined);
  }

  /** @internal */
  handleJoin(info: ClientInfo): void {
    this.emit('join', memberOf(info));
  }

  /** @internal */
  handleLeave(info: ClientInfo): void {
    this.emit('leave', memberOf(info));
  }

  /** Ends the channel for good. @internal */
  handleUnsubscribed(code: number, reason: string): void {
    if (this.currentStatus === 'unsubscribed') {
      return;
    }
    this.stopWaitingForResync();
    this.setStatus('unsubscribed');
    this.removeSubscription();
    this.host.release(this);
    const error = code === unsubscribedCodes.unauthorized ? this.tokenRefusal : undefined;
    this.emit('unsubscribed', error ? { channel: this.name, code, reason, error } : { channel: this.name, code, reason });
  }

  /**
   * Ends a server-side channel the server took the connection out of, with the gateway's code when it sent one. A resync keeps the
   * channel for the subscription the gateway makes again in place. @internal
   */
  handleServerUnsubscribed(reason = 'unsubscribed by the server', code = SERVER_UNSUBSCRIBE_CODE): void {
    if (code === RESYNC_CODE) {
      this.waitForResync(reason);
    } else {
      this.handleUnsubscribed(code, reason);
    }
  }

  /** Fails the sends waiting for the subscription, which will not come while the client is disconnected. @internal */
  handleClientDisconnected(): void {
    this.settleWaiters(new RealtimeError('DISCONNECTED', 'the client was disconnected'));
  }

  /** Marks a server-side channel as subscribing again while the connection is down. @internal */
  handleServerSubscribing(): void {
    this.handleSubscribing(TRANSPORT_CLOSED_CODE, 'transport closed');
  }

  private giveState(bytes: Uint8Array | undefined, resubscribed: boolean): void {
    this.emitDecoded(bytes, (data) => {
      this.stateGiven = true;
      this.lastJoinData = data;
      this.emit('state', data, { channel: this.name, resubscribed });
    });
  }

  /** Keeps the channel, its listeners and its state for the subscription that follows a resync, and ends it when none comes in time. */
  private waitForResync(reason: string): void {
    if (this.currentStatus === 'unsubscribed' || this.resyncTimer !== undefined) {
      return;
    }
    this.resyncTimer = setTimeout(() => {
      this.resyncTimer = undefined;
      this.handleUnsubscribed(RESYNC_CODE, reason);
    }, RESYNC_TIMEOUT_MS);
    this.handleSubscribing(RESYNC_CODE, reason);
  }

  /** Stops waiting for the subscription that follows a resync; true when the channel was waiting for it. */
  private stopWaitingForResync(): boolean {
    if (this.resyncTimer === undefined) {
      return false;
    }
    clearTimeout(this.resyncTimer);
    this.resyncTimer = undefined;
    return true;
  }

  /**
   * Whether a subscription continues the channel's stream: it starts at a position of the same epoch and offset. The gateway starts a
   * recovered subscription at the position it recovered from, so the messages it brings come right after it.
   */
  private continuesAt(position: StreamPosition | undefined): boolean {
    return position !== undefined && position.offset !== 0 && position.offset === this.streamOffset && position.epoch === this.streamEpoch;
  }

  private moveTo(position: StreamPosition | undefined): void {
    this.streamOffset = position?.offset ?? 0;
    this.streamEpoch = position?.epoch ?? '';
  }

  /** Gets a subscription token, reporting a temporary failure with its details before centrifuge-js retries. */
  private async subscriptionToken(data: AccessData | undefined): Promise<string> {
    try {
      return await this.host.subscriptionToken(this, data);
    } catch (error) {
      if (error instanceof RealtimeError) {
        this.emit('error', error);
      }
      throw error;
    }
  }

  private removeSubscription(): void {
    if (this.subscription) {
      this.host.centrifuge()?.removeSubscription(this.subscription);
    }
  }

  private bind(subscription: Subscription): void {
    subscription.on('subscribing', (context) => this.handleSubscribing(context.code, context.reason));
    subscription.on('subscribed', (context) => this.handleSubscribed(context));
    subscription.on('publication', (context) => this.handlePublication(context));
    subscription.on('join', (context) => this.handleJoin(context.info));
    subscription.on('leave', (context) => this.handleLeave(context.info));
    subscription.on('unsubscribed', (context) => this.handleUnsubscribed(context.code, context.reason));
    subscription.on('error', (context) => this.reportSubscriptionError(context));
  }

  private reportSubscriptionError(context: SubscriptionErrorContext): void {
    if (!TOKEN_ERROR_TYPES.has(context.type)) {
      this.emit('error', new RealtimeError('UNAVAILABLE', `${context.type} failed: ${context.error.message}`, { reason: context.error.message }));
    }
  }

  private whenSubscribed(): Promise<void> {
    if (this.currentStatus === 'subscribed') {
      return Promise.resolve();
    }
    if (this.currentStatus === 'unsubscribed') {
      return Promise.reject(notSubscribed(this.name));
    }
    if (this.host.isDisconnected()) {
      return Promise.reject(new RealtimeError('DISCONNECTED', 'the client is disconnected: call connect()'));
    }
    return new Promise((resolve, reject) => {
      const waiter: StatusWaiter = {
        resolve,
        reject,
        timer: setTimeout(() => {
          this.waiters.delete(waiter);
          reject(new RealtimeError('TIMEOUT', `${this.name} did not get subscribed in time`));
        }, this.host.timeout),
      };
      this.waiters.add(waiter);
    });
  }

  private setStatus(status: ChannelStatus): void {
    this.currentStatus = status;
    if (status === 'subscribed') {
      this.settleWaiters();
    } else if (status === 'unsubscribed') {
      this.settleWaiters(notSubscribed(this.name));
      this.stopWaitingForResults();
    }
  }

  private settleWaiters(error?: RealtimeError): void {
    for (const waiter of this.waiters) {
      clearTimeout(waiter.timer);
      if (error) {
        waiter.reject(error);
      } else {
        waiter.resolve();
      }
    }
    this.waiters.clear();
  }

  /** Waits for the publication with a sent message's result tag, for the tick mode's accepted messages, and names the message in it. */
  private watchResult(resultTag: string, messageId: string): ResultWatch {
    const slot: ResultSlot = { messageId };
    this.results.set(resultTag, slot);
    return {
      wait: (timeout) => waitForAnswer(slot, timeout),
      stop: () => {
        if (this.results.get(resultTag) === slot) {
          this.results.delete(resultTag);
        }
        this.rememberSentMessage(resultTag, messageId);
      },
    };
  }

  /** Keeps naming a message whose sending ended in publications that answer it later, such as recovered ones, up to the latest 1,000. */
  private rememberSentMessage(resultTag: string, messageId: string): void {
    this.sentMessageIds.delete(resultTag);
    this.sentMessageIds.set(resultTag, messageId);
    if (this.sentMessageIds.size > REMEMBERED_SENT_MESSAGES) {
      this.sentMessageIds.delete(this.sentMessageIds.keys().next().value as string);
    }
  }

  /** The id of this client's message with the result tag, while it is being sent or among the latest it sent. */
  private sentMessageIdOf(resultTag: string | undefined): string | undefined {
    if (resultTag === undefined) {
      return undefined;
    }
    return this.results.get(resultTag)?.messageId ?? this.sentMessageIds.get(resultTag);
  }

  private answerResult(resultTag: string | undefined, data: unknown): void {
    const slot = resultTag === undefined ? undefined : this.results.get(resultTag);
    if (slot && !slot.answer) {
      slot.answer = { data };
      slot.notify?.();
    }
  }

  private stopWaitingForResults(): void {
    for (const slot of this.results.values()) {
      slot.notify?.();
    }
  }

  private async rpc(request: Uint8Array): Promise<Uint8Array> {
    const result = await this.requireCentrifuge().rpc('send', request);
    return result.data instanceof Uint8Array ? result.data : new Uint8Array(0);
  }

  private async askPresence<T>(request: () => Promise<T>): Promise<T> {
    if (this.currentStatus === 'unsubscribed') {
      throw notSubscribed(this.name);
    }
    try {
      return await request();
    } catch (error) {
      throw presenceFailureOf(error);
    }
  }

  private requireCentrifuge(): Centrifuge {
    const centrifuge = this.host.centrifuge();
    if (!centrifuge) {
      throw new RealtimeError('DISCONNECTED', 'the client has not connected yet: call connect()');
    }
    return centrifuge;
  }

  /** Gives the messages of a tick's batch in order, all at the batch's offset, dropping with an error each one it cannot read. */
  private deliverBatch(batch: unknown, offset: number | undefined): void {
    if (!Array.isArray(batch)) {
      this.emit('error', new RealtimeError('DECODE_FAILED', 'a batch from the channel is not a list of messages'));
      return;
    }
    for (const entry of batch) {
      if (this.currentStatus === 'unsubscribed') {
        return;
      }
      if (!isBatchEntry(entry)) {
        this.emit('error', new RealtimeError('DECODE_FAILED', 'a message in a batch from the channel is not [result tag, data]'));
        continue;
      }
      this.deliverMessage(entry[1], offset, entry[0] || undefined);
    }
  }

  /** Gives a message, answering the send of this client it answers by its result tag. */
  private deliverMessage(bytes: Uint8Array | undefined, offset: number | undefined, resultTag: string | undefined): void {
    const messageContext = messageContextOf(this.name, offset, this.sentMessageIdOf(resultTag));
    this.emitDecoded(bytes, (data) => {
      this.answerResult(resultTag, data);
      this.emit('message', data, messageContext);
    });
  }

  private emitDecoded(bytes: Uint8Array | undefined, deliver: (data: unknown) => void): void {
    let data: unknown;
    try {
      data = this.host.codec.decode(bytes);
    } catch (error) {
      this.emit('error', error as RealtimeError);
      return;
    }
    deliver(data);
  }
}

/** Whether an entry of a batch is [result tag or nil, data]. */
function isBatchEntry(entry: unknown): entry is [string | null, Uint8Array] {
  return Array.isArray(entry) && entry.length === 2 && (entry[0] === null || typeof entry[0] === 'string') && entry[1] instanceof Uint8Array;
}

function memberOf(info: ClientInfo): Member {
  return { userId: info.user, clientId: info.client };
}

function notSubscribed(name: string): RealtimeError {
  return new RealtimeError('NOT_SUBSCRIBED', `not subscribed to ${name}`);
}

function messageContextOf(channel: string, offset: number | undefined, messageId: string | undefined): MessageContext {
  const messageContext: MessageContext = { channel };
  if (offset !== undefined) {
    messageContext.offset = offset;
  }
  if (messageId !== undefined) {
    messageContext.messageId = messageId;
  }
  return messageContext;
}

/** Resolves with the answer once it comes, or with nothing when the time is up or the channel ended. */
function waitForAnswer(slot: ResultSlot, timeout: number): Promise<{ data: unknown } | undefined> {
  if (slot.answer) {
    return Promise.resolve(slot.answer);
  }
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      slot.notify = undefined;
      resolve(undefined);
    }, timeout);
    slot.notify = () => {
      clearTimeout(timer);
      slot.notify = undefined;
      resolve(slot.answer);
    };
  });
}

function presenceFailureOf(error: unknown): RealtimeError {
  if (error instanceof RealtimeError) {
    return error;
  }
  if (!isCallError(error)) {
    return new RealtimeError('UNAVAILABLE', 'presence failed', { cause: error });
  }
  const failure = callFailureOf(error, 'presence request').error;
  return failure.code === 'FORBIDDEN'
    ? new RealtimeError('FORBIDDEN', 'the channel does not share its presence: the list needs Visible presence, the counts Visible or Hidden', { reason: failure.reason })
    : failure;
}
