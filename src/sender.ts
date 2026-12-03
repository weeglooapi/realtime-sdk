import { callFailureOf, isCallError, type CallFailure } from './call-errors';
import type { PayloadCodec } from './codec';
import { RealtimeError } from './errors';
import { MAX_WEBSOCKET_MESSAGE_BYTES } from './frame-splitter';
import { derivedMessageSaltOf, MESSAGE_SALT_BYTES, newMessageSalt, resultTagOf } from './result-tag';
import { decodeClientSendReply, encodeClientSend, SendStatus, type ClientSendReply } from './wire';

const DEFAULT_ATTEMPTS = 3;
const DEFAULT_RESULT_TIMEOUT_MS = 2000;
const RESEND_BASE_DELAY_MS = 250;
const BUSY_RESEND_BASE_DELAY_MS = 1000;
/** A channel knows a message id again for 10 seconds after it last saw it; a later resend could be processed a second time. */
const RESEND_WINDOW_MS = 9000;
const MAX_MESSAGE_ID_BYTES = 128;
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
   * answers the message, give it as `publication`, and send the message again when none comes in `resultTimeout`. Only for
   * handlers that answer each message that way (the built-in ChatRoom and Relay do). Default false: resolve with `accepted`.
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
  /** The id the connection is known by, once connected. */
  userId(): string | undefined;
  /** Calls the RPC method "send" with its data and gives the reply data. */
  rpc(data: Uint8Array): Promise<Uint8Array>;
  /** Waits for the publication with the result tag of a message, and names the message in the publications with that tag. */
  watchResult(resultTag: string, messageId: string): ResultWatch;
}

/** What one sending of a message came to. */
type Attempt = { kind: 'result'; result: SendResult } | { kind: 'retry'; error: RealtimeError } | { kind: 'unanswered' };

/** One message on its way: its data and how to send it. */
interface Delivery {
  target: SendTarget;
  codec: PayloadCodec;
  messageId: string;
  /** The data in MessagePack. */
  payload: Uint8Array;
  options: SendOptions;
  /** What the first sending fixed for the later ones, once it went out. */
  sending?: Sending;
}

/** The request every sending of a message sends, salted at the first one, the watch for its answer, and when it first went out. */
interface Sending {
  request: Uint8Array;
  watch: ResultWatch;
  firstSentAt: number;
}

/** Sends a message, and sends it again with the same id and salt while no answer comes. */
export async function sendMessage(target: SendTarget, codec: PayloadCodec, data: unknown, options: SendOptions = {}): Promise<SendResult> {
  const messageId = options.messageId ?? newMessageId();
  assertMessageId(messageId);
  const payload = codec.encode(data);
  assertFitsWebSocketMessage(target.engineChannel, messageId, payload);
  const delivery: Delivery = { target, codec, messageId, payload, options };
  try {
    return await sendUntilAnswered(delivery);
  } finally {
    delivery.sending?.watch.stop();
  }
}

async function sendUntilAnswered(delivery: Delivery): Promise<SendResult> {
  const attempts = Math.max(1, delivery.options.attempts ?? DEFAULT_ATTEMPTS);
  for (let attempt = 1; ; attempt++) {
    const outcome = await sendOnce(delivery);
    if (outcome.kind === 'result') {
      return outcome.result;
    }
    const delay = outcome.kind === 'retry' ? resendDelayOf(attempt, outcome.error) : 0;
    if (attempt >= attempts || !isResendInWindow(delivery, delay)) {
      return lastOutcomeOf(outcome, delivery.messageId);
    }
    await sleep(delay);
  }
}

/** A resend after the delay still reaches the channel while it knows the message id from the first sending. */
function isResendInWindow(delivery: Delivery, delay: number): boolean {
  return delivery.sending === undefined || Date.now() + delay - delivery.sending.firstSentAt <= RESEND_WINDOW_MS;
}

async function sendOnce(delivery: Delivery): Promise<Attempt> {
  try {
    await delivery.target.whenSubscribed();
    const sending = (delivery.sending ??= firstSendingOf(delivery));
    const reply = decodeClientSendReply(await delivery.target.rpc(sending.request));
    return await outcomeOf(reply, delivery, sending.watch);
  } catch (thrown) {
    const failure = sendFailureOf(thrown);
    if (!failure.retry) {
      throw failure.error;
    }
    return { kind: 'retry', error: failure.error };
  }
}

/**
 * Salts the message right before it first goes out, once the connection's user id is known, and from then on watches for the
 * publication with its result tag. It takes no turn of the event loop, so messages go out in the order the channel let them.
 */
function firstSendingOf(delivery: Delivery): Sending {
  const { target, messageId } = delivery;
  const salt = saltOf(delivery);
  return {
    request: encodeClientSend(target.engineChannel, messageId, delivery.payload, salt),
    watch: target.watchResult(resultTagOf(salt, messageId), messageId),
    firstSentAt: Date.now(),
  };
}

/** A new salt for a message whose id the SDK made; one derived from the app's own id, which a resend after a reload derives again. */
function saltOf({ target, messageId, options }: Delivery): Uint8Array {
  return options.messageId === undefined ? newMessageSalt() : derivedMessageSaltOf(target.engineChannel, target.userId() ?? '', messageId);
}

async function outcomeOf(reply: ClientSendReply, delivery: Delivery, watch: ResultWatch): Promise<Attempt> {
  if (delivery.options.waitForResult !== true || !isAnsweredByPublication(reply.status)) {
    return { kind: 'result', result: resultOf(reply, delivery.messageId, delivery.codec) };
  }
  const accepted = reply.status === SendStatus.ACCEPTED;
  const answer = await watch.wait(accepted ? delivery.options.resultTimeout ?? DEFAULT_RESULT_TIMEOUT_MS : 0);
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

function sendFailureOf(thrown: unknown): CallFailure {
  if (thrown instanceof RealtimeError) {
    return { error: thrown, retry: thrown.code === 'TIMEOUT' || thrown.code === 'BUSY' };
  }
  if (isCallError(thrown)) {
    return callFailureOf(thrown, 'message');
  }
  return { error: new RealtimeError('UNAVAILABLE', 'the message could not be sent', { cause: thrown }), retry: false };
}

/** A larger message would make the gateway close the connection instead of refusing the message. Its salt, made later, has a fixed size. */
function assertFitsWebSocketMessage(engineChannel: string, messageId: string, payload: Uint8Array): void {
  const size = encodeClientSend(engineChannel, messageId, payload, new Uint8Array(MESSAGE_SALT_BYTES)).length;
  if (size + COMMAND_OVERHEAD_BYTES > MAX_WEBSOCKET_MESSAGE_BYTES) {
    throw new RealtimeError('TOO_LARGE', `the message is ${size} bytes; a WebSocket message holds at most ${MAX_WEBSOCKET_MESSAGE_BYTES - COMMAND_OVERHEAD_BYTES}`);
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

/** A busy channel or Organization needs longer to free up than a lost answer takes to send again. */
function resendDelayOf(attempt: number, error: RealtimeError): number {
  const base = (error.code === 'BUSY' ? BUSY_RESEND_BASE_DELAY_MS : RESEND_BASE_DELAY_MS) * 2 ** (attempt - 1);
  return base / 2 + Math.random() * base;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
