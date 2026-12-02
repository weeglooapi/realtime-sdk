import { Centrifuge, disconnectedCodes, UnauthorizedError } from 'centrifuge/build/protobuf';
import type { ErrorContext as CentrifugeErrorContext, MessageContext as CentrifugeMessageContext, ServerSubscribedContext } from 'centrifuge/build/protobuf';

import { RealtimeChannel, type ChannelHost, type ChannelSubscription, type SubscribeOptions } from './channel';
import { assertChannelName, assertId, channelNameOf, engineChannelOf } from './channel-name';
import { PayloadCodec } from './codec';
import { Emitter } from './emitter';
import { splittingWebSocketOf, type WebSocketClass } from './frame-splitter';
import { RealtimeError } from './errors';
import type { SendOptions, SendResult } from './sender';
import { SubscriptionTokenBatcher, tokenGroupOf, type AccessData } from './subscription-tokens';
import { TokenClient, type ConnectionToken, type WeeglooTokenSource } from './token-client';
import { VERSION } from './version';
import { decodeServerMessage, type ServerUnsubscribe } from './wire';

const DEFAULT_BASE_URL = 'https://realtime.weegloo.com';
const DEFAULT_TIMEOUT_MS = 5000;
const TOKEN_REQUEST_TIMEOUT_MS = 10000;
const FIRST_TOKEN_MIN_DELAY_MS = 500;
const FIRST_TOKEN_MAX_DELAY_MS = 20000;
const MAX_SUBSCRIBE_DATA_BYTES = 4096;
const CLIENT_NAME = 'weegloo-realtime-js';
/** centrifuge-js reports these itself with the token error as a string; the SDK reports the error with its details instead. */
const TOKEN_ERROR_TYPES: ReadonlySet<string> = new Set(['connectToken', 'refreshToken']);

/** How to reach a Weegloo Realtime. */
export interface RealtimeOptions {
  /** The Space of the Realtime. */
  spaceId: string;
  /** The Realtime to connect to. */
  realtimeId: string;
  /**
   * Gives the Weegloo token the SDK exchanges for connection and subscription tokens: a signed-in member's access token
   * (ServiceLogin, such as `auth.getAccessToken()`) or a SpaceAccessToken. Called whenever a new token is needed.
   * Returning nothing stops the client as unauthorized; throwing is retried.
   */
  getToken?: WeeglooTokenSource;
  /** A fixed Weegloo token, such as a SpaceAccessToken, in place of `getToken`. */
  token?: string;
  /** The Weegloo Realtime API. Default `https://realtime.weegloo.com`. */
  baseUrl?: string;
  /** A WebSocket constructor where there is no global one, such as `ws` on Node.js 20. */
  websocket?: unknown;
  /** The fetch to call the Realtime API with. Default: the global fetch. */
  fetch?: typeof fetch;
  /** How long to wait for an answer, in ms; at least 5000, the default. */
  timeout?: number;
  /** Encode fractional numbers as 32-bit floats, as games often do for positions. Default false. */
  forceFloat32?: boolean;
  /** Log the protocol traffic to the console, tokens included. */
  debug?: boolean;
}

/** Where the connection stands. */
export type ConnectionStatus = 'disconnected' | 'connecting' | 'connected';

/** Why the client is connecting. */
export interface ConnectingContext {
  code: number;
  reason: string;
}

/** The connection that opened. */
export interface ConnectedContext {
  clientId: string;
  /** The id the connection is known by: the member's id, or for a SpaceAccessToken one made for the connection. */
  userId: string | undefined;
}

/** Why the client stopped; it does not reconnect on its own. */
export interface DisconnectedContext {
  /**
   * 0: `disconnect()`. 1: connecting cannot work — the Weegloo token was refused, or the setup is wrong (see `error`). 3: the gateway
   * closed the connection over a WebSocket message longer than it takes (64 KiB); the client keeps its messages within that, so the
   * gateway takes less than this version expects. 3500: the gateway refused the token. 3503: the Realtime was turned off or deleted, or
   * the Organization is suspended. 3504: the Organization has as many connections as its plan allows.
   */
  code: number;
  reason: string;
  error?: RealtimeError;
}

/** Events of the client. */
export interface RealtimeEvents {
  /** The client is connecting, or reconnecting after the connection dropped. */
  connecting: (context: ConnectingContext) => void;
  connected: (context: ConnectedContext) => void;
  disconnected: (context: DisconnectedContext) => void;
  /** The server put this connection in a channel. Add the channel's listeners in this callback; its first `state` follows. */
  serverSubscribed: (channel: RealtimeChannel) => void;
  /** A problem the SDK is working around, such as a failed attempt it will retry. */
  error: (error: RealtimeError) => void;
}

interface ConnectWaiter {
  resolve: () => void;
  reject: (error: RealtimeError) => void;
}

/** A connection to a Weegloo Realtime and the channels it is in. */
export class WeeglooRealtime extends Emitter<RealtimeEvents> {
  /** The SDK version. */
  static readonly VERSION = VERSION;
  readonly spaceId: string;
  readonly realtimeId: string;
  private readonly timeout: number;
  private readonly debug: boolean;
  private readonly websocket: unknown;
  private readonly codec: PayloadCodec;
  private readonly tokens: TokenClient;
  private readonly subscriptionTokens: SubscriptionTokenBatcher;
  private readonly host: ChannelHost;
  private readonly channelsByName = new Map<string, RealtimeChannel>();
  private readonly serverUnsubscribes = new Map<string, ServerUnsubscribe>();
  private connectWaiters = new Set<ConnectWaiter>();
  private client: Centrifuge | undefined;
  private currentStatus: ConnectionStatus = 'disconnected';
  private starting = false;
  private generation = 0;
  private authFailure: RealtimeError | undefined;
  private latestTokenSubject: string | undefined;
  private connectedUserId: string | undefined;

  constructor(options: RealtimeOptions) {
    super();
    assertId(options.spaceId, 'spaceId');
    assertId(options.realtimeId, 'realtimeId');
    this.spaceId = options.spaceId;
    this.realtimeId = options.realtimeId;
    this.timeout = timeoutOf(options.timeout);
    this.debug = options.debug === true;
    this.websocket = options.websocket;
    this.codec = new PayloadCodec(options.forceFloat32 === true);
    this.tokens = new TokenClient({
      baseUrl: baseUrlOf(options.baseUrl),
      spaceId: options.spaceId,
      realtimeId: options.realtimeId,
      getToken: tokenSourceOf(options),
      fetch: fetchOf(options.fetch),
      timeout: TOKEN_REQUEST_TIMEOUT_MS,
    });
    this.subscriptionTokens = new SubscriptionTokenBatcher(
      this.tokens,
      (name, error) => this.channelsByName.get(name)?.recordTokenRefusal(error),
      (group) => this.channelsOfTokenGroup(group),
    );
    this.host = this.createHost();
  }

  /** Where the connection stands. */
  get status(): ConnectionStatus {
    return this.currentStatus;
  }

  /**
   * The id the connection is known by, once connected: the member's id, which `Personal` channels are named with. For a
   * SpaceAccessToken it is made for the connection and changes when the client connects with a new token.
   */
  get userId(): string | undefined {
    return this.connectedUserId;
  }

  /** Connects, and reconnects on its own until `disconnect()` or a final refusal. Resolves once connected. */
  connect(): Promise<void> {
    if (this.currentStatus === 'connected') {
      return Promise.resolve();
    }
    const connected = this.waitForConnection();
    this.authFailure = undefined;
    if (this.client) {
      this.reconnect(this.client);
    } else if (!this.starting) {
      void this.start(this.generation);
    }
    return connected;
  }

  /** Closes the connection. Channels stay and subscribe again on the next `connect()`. */
  disconnect(): void {
    this.generation++;
    this.starting = false;
    if (this.client) {
      this.client.disconnect();
    } else if (this.currentStatus !== 'disconnected') {
      this.handleDisconnected(disconnectedCodes.disconnectCalled, 'disconnect called');
    }
  }

  /** Joins a channel, `prefix:name`. Subscribing before `connect()` is fine: the subscription starts once connected. */
  subscribe(name: string, options: SubscribeOptions = {}): RealtimeChannel {
    assertChannelName(name);
    if (this.channelsByName.has(name)) {
      throw new RealtimeError('ALREADY_SUBSCRIBED', `already subscribed to ${name}: use channel("${name}")`);
    }
    const channel = RealtimeChannel.create(this.host, name, engineChannelOf(this.realtimeId, name), this.subscriptionOf(name, options));
    this.channelsByName.set(name, channel);
    if (this.client) {
      channel.attach(this.client);
    }
    return channel;
  }

  /** The channel the client is in by this name, by its own subscription or the server's. */
  channel(name: string): RealtimeChannel | undefined {
    return this.channelsByName.get(name);
  }

  /** The channels the client is in. */
  channels(): RealtimeChannel[] {
    return [...this.channelsByName.values()];
  }

  /** Sends a message to a channel the client is in. */
  send(name: string, data: unknown, options?: SendOptions): Promise<SendResult> {
    const channel = this.channelsByName.get(name);
    if (!channel) {
      return Promise.reject(new RealtimeError('NOT_SUBSCRIBED', `not subscribed to ${name}: subscribe first`));
    }
    return channel.send(data, options);
  }

  private createHost(): ChannelHost {
    return {
      codec: this.codec,
      timeout: this.timeout,
      isDisconnected: () => this.currentStatus === 'disconnected',
      userId: () => this.connectedUserId,
      centrifuge: () => this.client,
      subscriptionToken: (channel: RealtimeChannel, data: AccessData | undefined) => this.subscriptionTokens.request(channel.name, data),
      release: (channel: RealtimeChannel) => this.release(channel),
    };
  }

  private subscriptionOf(name: string, options: SubscribeOptions): ChannelSubscription {
    const data = options.data === undefined ? undefined : this.codec.encode(options.data);
    if (data && data.length > MAX_SUBSCRIBE_DATA_BYTES) {
      throw new RealtimeError('TOO_LARGE', `subscribe data is ${data.length} bytes; at most ${MAX_SUBSCRIBE_DATA_BYTES}`);
    }
    return { data, presence: options.presence === true, token: tokenOptionsOf(name, options.subscriptionToken) };
  }

  /** The client-side channels still in a token group, which a subscription token request may cover. */
  private channelsOfTokenGroup(group: string): string[] {
    return this.channels()
      .filter((channel) => channel.status !== 'unsubscribed' && channel.tokenGroup === group)
      .map((channel) => channel.name);
  }

  /** Gets the first token and opens the client; ends `starting` before any event, so a listener's connect() starts anew. */
  private async start(generation: number): Promise<void> {
    this.starting = true;
    this.enterConnecting(0, 'connect called');
    let first: ConnectionToken;
    try {
      first = await this.firstConnectionToken(generation);
    } catch (error) {
      if (generation === this.generation) {
        this.starting = false;
        this.failConnecting(asRealtimeError(error));
      }
      return;
    }
    if (generation === this.generation) {
      this.starting = false;
      this.latestTokenSubject = first.subject;
      this.open(first);
    }
  }

  private async firstConnectionToken(generation: number): Promise<ConnectionToken> {
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.tokens.createConnectionToken();
      } catch (error) {
        const failure = asRealtimeError(error);
        if (!failure.retryable || generation !== this.generation) {
          throw failure;
        }
        this.emit('error', failure);
        await sleep(backoffOf(attempt));
        if (generation !== this.generation) {
          throw failure;
        }
      }
    }
  }

  /** Creates the centrifuge client and connects it; the channels subscribe on it once it is known to work. */
  private open(first: ConnectionToken): void {
    const client = new Centrifuge(first.endpoint, {
      token: first.token,
      getToken: () => this.nextConnectionToken(),
      timeout: this.timeout,
      debug: this.debug,
      name: CLIENT_NAME,
      version: VERSION,
      ...websocketOptionOf(this.websocket),
    });
    this.bind(client);
    try {
      client.connect();
    } catch (error) {
      this.failConnecting(setupFailureOf(error));
      return;
    }
    this.client = client;
    for (const channel of this.channelsByName.values()) {
      channel.attach(client);
    }
  }

  private reconnect(client: Centrifuge): void {
    try {
      client.connect();
    } catch (error) {
      this.failConnecting(setupFailureOf(error));
    }
  }

  private async nextConnectionToken(): Promise<string> {
    try {
      const next = await this.tokens.createConnectionToken();
      this.latestTokenSubject = next.subject;
      return next.token;
    } catch (error) {
      const failure = asRealtimeError(error);
      if (failure.retryable) {
        this.emit('error', failure);
        throw failure;
      }
      this.authFailure = failure;
      throw new UnauthorizedError(failure.message);
    }
  }

  /** Stops for good with code 1: connecting cannot work as things stand. */
  private failConnecting(error: RealtimeError): void {
    this.authFailure = error;
    this.handleDisconnected(disconnectedCodes.unauthorized, error.message);
  }

  private bind(client: Centrifuge): void {
    client.on('connecting', (context) => this.enterConnecting(context.code, context.reason));
    client.on('connected', (context) => this.handleConnected(context.client));
    client.on('disconnected', (context) => this.handleDisconnected(context.code, context.reason));
    client.on('error', (context) => this.reportClientError(context));
    client.on('message', (context) => this.handleServerMessage(context));
    client.on('subscribed', (context) => this.handleServerSubscribed(context));
    client.on('subscribing', (context) => this.serverChannelOf(context.channel)?.handleServerSubscribing());
    client.on('unsubscribed', (context) => this.handleServerUnsubscribed(context.channel));
    client.on('publication', (context) => this.serverChannelOf(context.channel)?.handlePublication(context));
    client.on('join', (context) => this.serverChannelOf(context.channel)?.handleJoin(context.info));
    client.on('leave', (context) => this.serverChannelOf(context.channel)?.handleLeave(context.info));
  }

  private reportClientError(context: CentrifugeErrorContext): void {
    if (!TOKEN_ERROR_TYPES.has(context.type)) {
      this.emit('error', new RealtimeError('UNAVAILABLE', `${context.type} failed: ${context.error.message}`, { reason: context.error.message }));
    }
  }

  private enterConnecting(code: number, reason: string): void {
    if (this.currentStatus === 'connecting') {
      return;
    }
    this.currentStatus = 'connecting';
    this.emit('connecting', { code, reason });
  }

  private handleConnected(clientId: string): void {
    this.authFailure = undefined;
    this.connectedUserId = this.latestTokenSubject;
    this.currentStatus = 'connected';
    const waiters = this.takeConnectWaiters();
    this.emit('connected', { clientId, userId: this.connectedUserId });
    settle(waiters);
  }

  /** Settles the connect() calls made before it, so one a listener makes connects anew. */
  private handleDisconnected(code: number, reason: string): void {
    const error = code === disconnectedCodes.unauthorized ? this.authFailure ?? new RealtimeError('UNAUTHORIZED', 'the Weegloo token was refused') : undefined;
    this.currentStatus = 'disconnected';
    const waiters = this.takeConnectWaiters();
    for (const channel of this.channelsByName.values()) {
      channel.handleClientDisconnected();
    }
    this.emit('disconnected', error ? { code, reason, error } : { code, reason });
    settle(waiters, error ?? new RealtimeError('DISCONNECTED', `disconnected: ${reason} (${code})`, { reason }));
  }

  private handleServerSubscribed(context: ServerSubscribedContext): void {
    const name = channelNameOf(this.realtimeId, context.channel);
    if (name === undefined) {
      return;
    }
    this.serverUnsubscribes.delete(context.channel);
    const existing = this.channelsByName.get(name);
    if (existing && !existing.serverSide) {
      return;
    }
    (existing ?? this.addServerChannel(name, context.channel)).handleSubscribed(context);
  }

  private addServerChannel(name: string, engineChannel: string): RealtimeChannel {
    const channel = RealtimeChannel.create(this.host, name, engineChannel, undefined);
    this.channelsByName.set(name, channel);
    this.emit('serverSubscribed', channel);
    return channel;
  }

  /**
   * Ends a server-side channel: the server took the connection out, or did not let it back in on reconnect. One the gateway marked as
   * a resync (2500) stays for the subscription the gateway makes again right after.
   */
  private handleServerUnsubscribed(engineChannel: string): void {
    const unsubscribe = this.serverUnsubscribes.get(engineChannel);
    this.serverUnsubscribes.delete(engineChannel);
    this.serverChannelOf(engineChannel)?.handleServerUnsubscribed(unsubscribe?.reason || undefined, unsubscribe?.code || undefined);
  }

  /** Keeps why and with which code the gateway is about to end a server-side subscription; centrifuge-js passes neither on. */
  private handleServerMessage(context: CentrifugeMessageContext): void {
    try {
      const unsubscribe = decodeServerMessage(context.data instanceof Uint8Array ? context.data : new Uint8Array(0));
      if (unsubscribe && this.serverChannelOf(unsubscribe.channel)) {
        this.serverUnsubscribes.set(unsubscribe.channel, unsubscribe);
      }
    } catch (error) {
      this.emit('error', asRealtimeError(error));
    }
  }

  private serverChannelOf(engineChannel: string): RealtimeChannel | undefined {
    const name = channelNameOf(this.realtimeId, engineChannel);
    const channel = name === undefined ? undefined : this.channelsByName.get(name);
    return channel?.serverSide ? channel : undefined;
  }

  private release(channel: RealtimeChannel): void {
    if (this.channelsByName.get(channel.name) === channel) {
      this.channelsByName.delete(channel.name);
    }
  }

  private waitForConnection(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.connectWaiters.add({ resolve, reject });
    });
  }

  private takeConnectWaiters(): Set<ConnectWaiter> {
    const waiters = this.connectWaiters;
    this.connectWaiters = new Set();
    return waiters;
  }
}

function settle(waiters: Set<ConnectWaiter>, error?: RealtimeError): void {
  for (const waiter of waiters) {
    if (error) {
      waiter.reject(error);
    } else {
      waiter.resolve();
    }
  }
}

function timeoutOf(timeout: number | undefined): number {
  if (timeout === undefined) {
    return DEFAULT_TIMEOUT_MS;
  }
  if (!Number.isFinite(timeout) || timeout < DEFAULT_TIMEOUT_MS) {
    throw new RealtimeError('BAD_REQUEST', `timeout must be at least ${DEFAULT_TIMEOUT_MS} ms: the gateway answers within 4 s`);
  }
  return timeout;
}

function baseUrlOf(baseUrl: string | undefined): string {
  return (baseUrl ?? DEFAULT_BASE_URL).replace(/\/+$/, '');
}

function tokenSourceOf(options: RealtimeOptions): WeeglooTokenSource {
  if (typeof options.getToken === 'function') {
    return options.getToken;
  }
  if (typeof options.token === 'string' && options.token.length > 0) {
    const token = options.token;
    return () => token;
  }
  throw new RealtimeError('BAD_REQUEST', 'pass getToken (a member token) or token (a SpaceAccessToken)');
}

function fetchOf(custom: typeof fetch | undefined): typeof fetch {
  const target = custom ?? (typeof globalThis.fetch === 'function' ? globalThis.fetch : undefined);
  if (!target) {
    throw new RealtimeError('BAD_REQUEST', 'no fetch in this environment: pass the fetch option');
  }
  return (input, init) => target.call(globalThis, input, init);
}

function tokenOptionsOf(name: string, option: SubscribeOptions['subscriptionToken']): ChannelSubscription['token'] {
  if (option !== true && (typeof option !== 'object' || option === null)) {
    return undefined;
  }
  const data = option === true ? undefined : option.accessData;
  return { data, group: tokenGroupOf(name, data) };
}

function asRealtimeError(error: unknown): RealtimeError {
  return error instanceof RealtimeError ? error : new RealtimeError('UNAVAILABLE', 'connecting failed', { cause: error });
}

/** The WebSocket class of the client, the given one or the global one, made to send a long batch of commands as several messages. */
function websocketOptionOf(websocket: unknown): { websocket?: unknown } {
  const base = websocket ?? (globalThis as { WebSocket?: unknown }).WebSocket;
  if (typeof base !== 'function') {
    return websocket === undefined ? {} : { websocket };
  }
  return { websocket: splittingWebSocketOf(base as WebSocketClass) };
}

/** A setup no retry can fix, such as no WebSocket in Node.js 20 without the websocket option. */
function setupFailureOf(error: unknown): RealtimeError {
  const message = error instanceof Error ? error.message : String(error);
  return new RealtimeError('BAD_REQUEST', `the client cannot connect as set up: ${message}`, { cause: error, retryable: false });
}

/** A delay that doubles per attempt from 0.5–1 s up to 20 s, spread at random so clients that failed together retry apart. */
function backoffOf(attempt: number): number {
  const ceiling = Math.min(FIRST_TOKEN_MAX_DELAY_MS, FIRST_TOKEN_MIN_DELAY_MS * 2 ** (attempt + 1));
  return FIRST_TOKEN_MIN_DELAY_MS + Math.random() * (ceiling - FIRST_TOKEN_MIN_DELAY_MS);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
