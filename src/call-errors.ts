import { errorCodes } from 'centrifuge/build/protobuf';

import { RealtimeError, type RealtimeErrorCode } from './errors';

/** Error codes of the centrifuge protocol the gateway answers calls with. */
const SERVER_PERMISSION_DENIED = 103;
const SERVER_LIMIT_EXCEEDED = 106;
const SERVER_BAD_REQUEST = 107;
const SERVER_TOO_MANY_REQUESTS = 111;

/** How centrifuge-js fails a call: an error the server replied with, or a failure on the client side. */
export interface CallError {
  code: number;
  message?: string;
  temporary?: boolean;
}

/** The SDK error for a failed call, and whether making the same call again may still work. */
export interface CallFailure {
  error: RealtimeError;
  retry: boolean;
}

/** Tells a centrifuge call failure apart from other thrown values. */
export function isCallError(value: unknown): value is CallError {
  return typeof value === 'object' && value !== null && typeof (value as CallError).code === 'number';
}

/** The SDK error of a failed call of the kind named by `call`, such as "send" or "presence". */
export function callFailureOf(error: CallError, call: string): CallFailure {
  const reason = error.message || undefined;
  const fail = (code: RealtimeErrorCode, message: string, retry: boolean, retryable = retry): CallFailure => ({
    error: new RealtimeError(code, message, { reason, retryable }),
    retry,
  });
  switch (error.code) {
    case errorCodes.timeout:
      return fail('TIMEOUT', `no answer to the ${call} in time`, true);
    case errorCodes.transportClosed:
    case errorCodes.transportWriteError:
    case errorCodes.connectionClosed:
      return fail('UNAVAILABLE', `the connection closed during the ${call}`, true);
    case errorCodes.clientDisconnected:
    case errorCodes.clientClosed:
      return fail('DISCONNECTED', 'the client was disconnected', false);
    case SERVER_PERMISSION_DENIED:
      return fail('FORBIDDEN', `the gateway refused the ${call}`, false);
    case SERVER_LIMIT_EXCEEDED:
      return fail('TOO_LARGE', `the ${call} is larger than the Organization allows`, false);
    case SERVER_BAD_REQUEST:
      return fail('BAD_REQUEST', `the gateway could not read the ${call}`, false);
    case SERVER_TOO_MANY_REQUESTS:
      return fail('RATE_LIMITED', 'the connection made calls faster than it may, or the app is sending more than its bandwidth', false, true);
    default:
      return fail('UNAVAILABLE', `the ${call} failed (${error.code})`, error.temporary === true);
  }
}
