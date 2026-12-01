import { RealtimeError, type RealtimeErrorCode } from './errors';

const utf8Decoder = new TextDecoder();

/** A token to connect to the Realtime and the address to connect to. */
export interface ConnectionToken {
  token: string;
  endpoint: string;
  /** The token's subject, which the gateway takes as the connection's user id. */
  subject: string | undefined;
}

/** A token that lets the caller into channels of `Token` namespaces. */
export interface SubscriptionToken {
  token: string;
  channels: string[];
}

/** Gives the Weegloo token the SDK exchanges: a member's access token or a SpaceAccessToken. */
export type WeeglooTokenSource = () => string | null | undefined | Promise<string | null | undefined>;

/** What the token client needs to call the Realtime API. */
export interface TokenClientConfig {
  baseUrl: string;
  spaceId: string;
  realtimeId: string;
  getToken: WeeglooTokenSource;
  fetch: typeof fetch;
  /** How long getToken, and then the request with its body, may take, in ms. */
  timeout: number;
}

/** The body of a Weegloo API error. */
interface WeeglooErrorBody {
  sys?: { code?: string };
  reason?: string;
}

/** Calls the Weegloo Realtime API that turns a Weegloo token into connection and subscription tokens. */
export class TokenClient {
  constructor(private readonly config: TokenClientConfig) {}

  /** Exchanges the Weegloo token for a connection token. */
  async createConnectionToken(): Promise<ConnectionToken> {
    const body = await this.post('tokens');
    const token = stringOf(body, 'token');
    return { token, endpoint: stringOf(body, 'endpoint'), subject: subjectOf(token) };
  }

  /** Asks the namespaces' access Scripts for a token to the channels; only the allowed channels come back. */
  async createSubscriptionToken(channels: string[], data: Record<string, unknown> | undefined): Promise<SubscriptionToken> {
    const body = await this.post('subscription-tokens', data === undefined ? { channels } : { channels, data });
    return { token: stringOf(body, 'token'), channels: stringsOf(body, 'channels') };
  }

  private async post(resource: string, payload?: unknown): Promise<Record<string, unknown>> {
    const weeglooToken = await this.weeglooToken();
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.config.timeout);
    try {
      const response = await this.send(resource, weeglooToken, payload, controller.signal);
      return okBodyOf(response, await bodyOf(response));
    } finally {
      clearTimeout(timer);
    }
  }

  private async send(resource: string, weeglooToken: string, payload: unknown, signal: AbortSignal): Promise<Response> {
    const { baseUrl, spaceId, realtimeId } = this.config;
    try {
      return await this.config.fetch(`${baseUrl}/v1/spaces/${spaceId}/realtimes/${realtimeId}/${resource}`, {
        method: 'POST',
        headers: headersOf(weeglooToken, payload !== undefined),
        body: payload === undefined ? undefined : JSON.stringify(payload),
        signal,
      });
    } catch (cause) {
      throw new RealtimeError('UNAVAILABLE', 'the Realtime API could not be reached', { cause });
    }
  }

  private async weeglooToken(): Promise<string> {
    let token: string | null | undefined;
    try {
      token = await withTimeout(Promise.resolve().then(this.config.getToken), this.config.timeout);
    } catch (cause) {
      throw new RealtimeError('UNAVAILABLE', 'getToken failed or did not answer in time', { cause });
    }
    if (typeof token !== 'string' || token.length === 0) {
      throw new RealtimeError('UNAUTHORIZED', 'getToken gave no Weegloo token: sign the member in, or pass a SpaceAccessToken');
    }
    return token;
  }
}

function headersOf(weeglooToken: string, hasBody: boolean): Record<string, string> {
  const headers: Record<string, string> = { Authorization: `Bearer ${weeglooToken}` };
  if (hasBody) {
    headers['Content-Type'] = 'application/json';
  }
  return headers;
}

function withTimeout<T>(promise: Promise<T>, timeout: number): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`no answer in ${timeout} ms`)), timeout);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

/** The JSON body of a successful answer, or the error the answer stands for. */
function okBodyOf(response: Response, body: unknown): Record<string, unknown> {
  if (!response.ok) {
    throw httpFailureOf(response.status, body);
  }
  if (typeof body !== 'object' || body === null) {
    throw new RealtimeError('UNAVAILABLE', 'the Realtime API answered without JSON', { status: response.status });
  }
  return body as Record<string, unknown>;
}

/** The `sub` claim of a JWT, read without verifying it: the SDK only names the connection with it. */
function subjectOf(token: string): string | undefined {
  const payload = token.split('.')[1];
  if (!payload) {
    return undefined;
  }
  try {
    const binary = atob(payload.replace(/-/g, '+').replace(/_/g, '/'));
    const claims = JSON.parse(utf8Decoder.decode(Uint8Array.from(binary, (char) => char.charCodeAt(0)))) as { sub?: unknown };
    return typeof claims.sub === 'string' ? claims.sub : undefined;
  } catch {
    return undefined;
  }
}

async function bodyOf(response: Response): Promise<unknown> {
  try {
    return await response.json();
  } catch {
    return undefined;
  }
}

function httpFailureOf(status: number, body: unknown): RealtimeError {
  const error = (typeof body === 'object' && body !== null ? body : {}) as WeeglooErrorBody;
  const code = errorCodeOf(status);
  return new RealtimeError(code, error.reason ?? `the Realtime API answered ${status}`, {
    status,
    weeglooCode: error.sys?.code,
    reason: error.reason,
    retryable: code === 'UNAVAILABLE',
  });
}

function errorCodeOf(status: number): RealtimeErrorCode {
  switch (status) {
    case 401:
      return 'UNAUTHORIZED';
    case 403:
      return 'FORBIDDEN';
    case 404:
      return 'NOT_FOUND';
    case 408:
    case 425:
    case 429:
      return 'UNAVAILABLE';
    default:
      return status >= 500 ? 'UNAVAILABLE' : 'BAD_REQUEST';
  }
}

function stringOf(body: Record<string, unknown>, key: string): string {
  const value = body[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new RealtimeError('UNAVAILABLE', `the Realtime API answered without "${key}"`);
  }
  return value;
}

function stringsOf(body: Record<string, unknown>, key: string): string[] {
  const value = body[key];
  if (!Array.isArray(value) || !value.every((item) => typeof item === 'string')) {
    throw new RealtimeError('UNAVAILABLE', `the Realtime API answered without "${key}"`);
  }
  return value as string[];
}
