import type { PayloadCodec } from './codec';
import { RealtimeError } from './errors';
import { decodeClientSendReply, encodeClientSend, SendStatus, type ClientSendReply } from './wire';

const DEFAULT_ATTEMPTS = 3;
const DEFAULT_RESULT_TIMEOUT_MS = 2000;
const RESEND_BASE_DELAY_MS = 250;
const MAX_MESSAGE_ID_BYTES = 128;
const MAX_WEBSOCKET_MESSAGE_BYTES = 65536;
const COMMAND_OVERHEAD_BYTES = 64;

const utf8 = new TextEncoder();

/** How to send one message. */
export interface SendOptions {
  /**
   * Makes a resend harmless: the channel processes one id of a user once. A UUID is made unless you pass one (at most 128 bytes),
   * for example to resend across page loads; it must be unique for the user across tabs and devices.
   */
  messageId?: string;
  /** How many times to send in all while no answer comes or the channel is busy. Default 3. */
  attempts?: number;
  /**
   * Tick-mode channels accept a message and answer it with a publication on a later tick. True: wait for the publication that
   * carries the message's id, give it as `publication`, and send the message again when none comes in `resultTimeout`. Only for
   * handlers that answer each message that way (the built-in chat-room and relay do). Default false: resolve with `accepted`.
   */
  waitForResult?: boolean;
  /** With `waitForResult`, how long to wait for the publication before sending the message again, in ms. Default 2000. */
  resultTimeout?: number;
}

/** What the channel did with a message. */
export interface SendResult {
  /** `done`: processed. `duplicate`: this id was already processed or accepted. `accepted`: queued for a tick of a tick-mode channel. */
  status: 'done' | 'accepted' | 'duplicate';
  messageId: string;
  /** The handler's reply to the sender, in immediate mode. */
  reply?: unknown;
  /** The publication that answered the message, in tick mode with `waitForResult`. It also comes as a `message` event. */
  publication?: unknown;
}

/** Waits for the publication that answers a sent message. */
export interface ResultWatch {
  /** The answer, or nothing when the time is up or the channel ended. */
  wait(timeout: number): Promise<{ data: unknown } | undefined>;
  stop(): void;
}

/** Where a message goes. */
export interface SendTarget {
  readonly engineChannel: string;
  /** Resolves once the channel takes messages, or fails when it will not. */
  whenSubscribed(): Promise<void>;
  /** Calls the RPC method "send" with its data and gives the reply data. */
  rpc(data: Uint8Array): Promise<Uint8Array>;
  watchResult(messageId: string): ResultWatch;
}

/** Centrifuge's error shape for calls that failed. */
interface CallError {
  code: number;
  message?: string;
  temporary?: boolean;
}

/** A failure and whether sending the same message again may still go through. */
interface SendFailure {
  error: RealtimeError;
  resend: boolean;
}

/** What one sending of a message came to. */
type Attempt = { kind: 'result'; result: SendResult } | { kind: 'retry'; error: RealtimeError } | { kind: 'unanswered' };

/** One message on its way: the request and how to send it. */
interface Delivery {
  target: SendTarget;
  codec: PayloadCodec;
  messageId: string;
  request: Uint8Array;
  options: SendOptions;
  watch: ResultWatch;
}

/** Sends a message, and sends it again with the same id while no answer comes. */
export async function sendMessage(target: SendTarget, codec: PayloadCodec, data: unknown, options: SendOptions = {}): Promise<SendResult> {
  const messageId = options.messageId ?? newMessageId();
  assertMessageId(messageId);
  const request = encodeClientSend(target.engineChannel, messageId, codec.encode(data));
  assertFitsWebSocketMessage(request);
  const watch = target.watchResult(messageId);
  try {
    return await sendUntilAnswered({ target, codec, messageId, request, options, watch });
  } finally {
    watch.stop();
  }
}

async function sendUntilAnswered(delivery: Delivery): Promise<SendResult> {
  const attempts = Math.max(1, delivery.options.attempts ?? DEFAULT_ATTEMPTS);
  for (let attempt = 1; ; attempt++) {
    const outcome = await sendOnce(delivery);
    if (outcome.kind === 'result') {
      return outcome.result;
    }
    if (attempt >= attempts) {
      return lastOutcomeOf(outcome, delivery.messageId);
    }
    if (outcome.kind === 'retry') {
      await sleep(resendDelayOf(attempt));
    }
  }
}

async function sendOnce(delivery: Delivery): Promise<Attempt> {
  try {
    await delivery.target.whenSubscribed();
    const reply = decodeClientSendReply(await delivery.target.rpc(delivery.request));
    return await outcomeOf(reply, delivery);
  } catch (thrown) {
    const failure = sendFailureOf(thrown);
    if (!failure.resend) {
      throw failure.error;
    }
    return { kind: 'retry', error: failure.error };
  }
}

async function outcomeOf(reply: ClientSendReply, delivery: Delivery): Promise<Attempt> {
  if (delivery.options.waitForResult !== true || !isAnsweredByPublication(reply.status)) {
    return { kind: 'result', result: resultOf(reply, delivery.messageId, delivery.codec) };
  }
  const accepted = reply.status === SendStatus.ACCEPTED;
  const answer = await delivery.watch.wait(accepted ? delivery.options.resultTimeout ?? DEFAULT_RESULT_TIMEOUT_MS : 0);
  if (answer) {
    return { kind: 'result', result: { status: 'done', messageId: delivery.messageId, publication: answer.data } };
  }
  return accepted ? { kind: 'unanswered' } : { kind: 'result', result: resultOf(reply, delivery.messageId, delivery.codec) };
}

/** An accepted message, or one accepted before a resend, is answered by a publication rather than by the reply. */
function isAnsweredByPublication(status: number): boolean {
  return status === SendStatus.ACCEPTED || status === SendStatus.DUPLICATE;
}

/** An accepted message still unanswered stays accepted; any other failure is thrown. */
function lastOutcomeOf(outcome: Exclude<Attempt, { kind: 'result' }>, messageId: string): SendResult {
  if (outcome.kind === 'unanswered') {
    return { status: 'accepted', messageId };
  }
  throw outcome.error;
}

function resultOf(reply: ClientSendReply, messageId: string, codec: PayloadCodec): SendResult {
  switch (reply.status) {
    case SendStatus.DONE:
      return { status: 'done', messageId, reply: codec.decode(reply.data) };
    case SendStatus.ACCEPTED:
      return { status: 'accepted', messageId };
    case SendStatus.DUPLICATE:
      return { status: 'duplicate', messageId };
    case SendStatus.BUSY:
      throw new RealtimeError('BUSY', 'the channel is busy; send again later', { reason: reply.reason || undefined });
    case SendStatus.REJECTED:
      throw new RealtimeError('REJECTED', `the channel rejected the message: ${reply.reason || 'no reason given'}`, { reason: reply.reason || undefined });
    default:
      throw new RealtimeError('REJECTED', `the channel answered an unknown status ${reply.status}`);
  }
}

function sendFailureOf(thrown: unknown): SendFailure {
  if (thrown instanceof RealtimeError) {
    return { error: thrown, resend: thrown.code === 'TIMEOUT' || thrown.code === 'BUSY' };
  }
  if (isCallError(thrown)) {
    return callFailureOf(thrown);
  }
  return { error: new RealtimeError('UNAVAILABLE', 'the message could not be sent', { cause: thrown }), resend: false };
}

function callFailureOf(error: CallError): SendFailure {
  const reason = error.message || undefined;
  switch (error.code) {
    case 1:
      return { error: new RealtimeError('TIMEOUT', 'no answer to the message in time', { reason }), resend: true };
    case 2:
    case 10:
    case 11:
      return { error: new RealtimeError('UNAVAILABLE', 'the connection closed while sending', { reason }), resend: true };
    case 3:
    case 4:
      return { error: new RealtimeError('DISCONNECTED', 'the client was disconnected', { reason }), resend: false };
    case 103:
      return { error: new RealtimeError('FORBIDDEN', 'the channel is not open to this connection', { reason }), resend: false };
    case 106:
      return { error: new RealtimeError('TOO_LARGE', 'the message is larger than the Organization allows', { reason }), resend: false };
    case 107:
      return { error: new RealtimeError('BAD_REQUEST', 'the gateway could not read the message', { reason }), resend: false };
    case 111:
      return { error: new RealtimeError('RATE_LIMITED', 'the connection sent faster than it may', { reason }), resend: false };
    default:
      return { error: new RealtimeError('UNAVAILABLE', `sending failed (${error.code})`, { reason, retryable: error.temporary === true }), resend: error.temporary === true };
  }
}

function isCallError(value: unknown): value is CallError {
  return typeof value === 'object' && value !== null && typeof (value as CallError).code === 'number';
}

/** A larger message would make the gateway close the connection instead of refusing the message. */
function assertFitsWebSocketMessage(request: Uint8Array): void {
  if (request.length + COMMAND_OVERHEAD_BYTES > MAX_WEBSOCKET_MESSAGE_BYTES) {
    throw new RealtimeError('TOO_LARGE', `the message is ${request.length} bytes; a WebSocket message holds at most ${MAX_WEBSOCKET_MESSAGE_BYTES - COMMAND_OVERHEAD_BYTES}`);
  }
}

function assertMessageId(messageId: string): void {
  if (typeof messageId !== 'string' || messageId.length === 0 || utf8.encode(messageId).length > MAX_MESSAGE_ID_BYTES) {
    throw new RealtimeError('BAD_REQUEST', `messageId must be 1 to ${MAX_MESSAGE_ID_BYTES} bytes of UTF-8`);
  }
}

/** A random message id. */
function newMessageId(): string {
  if (typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) => byte.toString(16).padStart(2, '0')).join('');
}

function resendDelayOf(attempt: number): number {
  const base = RESEND_BASE_DELAY_MS * 2 ** (attempt - 1);
  return base / 2 + Math.random() * base;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
