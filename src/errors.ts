/** Why a connection, subscription or message failed. */
export type RealtimeErrorCode =
  /** The Weegloo token is missing, expired or refused. */
  | 'UNAUTHORIZED'
  /** The caller may not use this Realtime or channel. */
  | 'FORBIDDEN'
  /** The Space or Realtime does not exist. */
  | 'NOT_FOUND'
  /** The server refused a request as malformed. */
  | 'BAD_REQUEST'
  /** A temporary failure of the network or the server. */
  | 'UNAVAILABLE'
  /** The channel name breaks the naming rule. */
  | 'INVALID_CHANNEL'
  /** The client already holds a subscription to the channel. */
  | 'ALREADY_SUBSCRIBED'
  /** The client holds no subscription to the channel. */
  | 'NOT_SUBSCRIBED'
  /** The server holds the subscription; the client cannot end it. */
  | 'SERVER_SUBSCRIPTION'
  /** The channel's queue is full or the Organization is over its budget. */
  | 'BUSY'
  /** The channel refused the message. */
  | 'REJECTED'
  /** The message is larger than the Organization allows. */
  | 'TOO_LARGE'
  /** The connection sent faster than it may, or the app is sending more than its bandwidth. */
  | 'RATE_LIMITED'
  /** No answer came in time. */
  | 'TIMEOUT'
  /** The client was disconnected. */
  | 'DISCONNECTED'
  /** Data from the server is not MessagePack. */
  | 'DECODE_FAILED';

/** What is known about a failure besides its code. */
export interface RealtimeErrorDetails {
  /** HTTP status of a failed Weegloo API call. */
  status?: number;
  /** Weegloo error code, such as `WGL403012`. */
  weeglooCode?: string;
  /** The server's own words for the failure. */
  reason?: string;
  /** Whether trying again later may succeed. Defaults by code. */
  retryable?: boolean;
  /** The underlying error. */
  cause?: unknown;
}

const RETRYABLE_CODES: ReadonlySet<RealtimeErrorCode> = new Set<RealtimeErrorCode>(['UNAVAILABLE', 'BUSY', 'RATE_LIMITED', 'TIMEOUT']);

/** An error of the Weegloo Realtime SDK. */
export class RealtimeError extends Error {
  readonly code: RealtimeErrorCode;
  readonly status?: number;
  readonly weeglooCode?: string;
  readonly reason?: string;
  readonly retryable: boolean;

  constructor(code: RealtimeErrorCode, message: string, details: RealtimeErrorDetails = {}) {
    super(message, details.cause === undefined ? undefined : { cause: details.cause });
    this.name = 'RealtimeError';
    this.code = code;
    this.status = details.status;
    this.weeglooCode = details.weeglooCode;
    this.reason = details.reason;
    this.retryable = details.retryable ?? RETRYABLE_CODES.has(code);
  }
}
