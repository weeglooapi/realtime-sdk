import { encode } from '@msgpack/msgpack';
import protobuf from 'protobufjs';
import { describe, expect, it, vi } from 'vitest';

import { PayloadCodec } from '../../src/codec';
import { RealtimeError } from '../../src/errors';
import { sendMessage, type ResultWatch, type SendTarget } from '../../src/sender';

const root = protobuf.parse(`
  syntax = "proto3";
  message ClientSend { string channel = 1; string message_id = 2; bytes data = 3; }
  message ClientSendReply { int32 status = 1; bytes data = 2; string reason = 3; }
`).root;
const ClientSend = root.lookupType('ClientSend');
const ClientSendReply = root.lookupType('ClientSendReply');

const ACCEPTED = 1;
const DONE = 2;
const BUSY = 3;
const REJECTED = 4;
const DUPLICATE = 5;

type Step = { status: number; data?: unknown; reason?: string } | { error: unknown };

const codec = new PayloadCodec(false);

function replyOf(step: { status: number; data?: unknown; reason?: string }): Uint8Array {
  return ClientSendReply.encode(ClientSendReply.create({ status: step.status, data: step.data === undefined ? undefined : encode(step.data), reason: step.reason })).finish();
}

/** A channel that answers each send with the next step, and lets the test answer accepted messages. */
function targetWith(steps: Step[], whenSubscribed: () => Promise<void> = () => Promise.resolve()) {
  const requests: Uint8Array[] = [];
  const answers = new Map<string, unknown>();
  const notifiers = new Map<string, () => void>();
  const stopped: string[] = [];
  const target: SendTarget = {
    engineChannel: 'rt1:chat:room',
    whenSubscribed,
    rpc: vi.fn(async (request: Uint8Array) => {
      requests.push(request);
      const step = steps.shift();
      if (!step) throw new Error('no more steps');
      if ('error' in step) throw step.error;
      return replyOf(step);
    }),
    watchResult: (messageId: string): ResultWatch => ({
      wait: (timeout) =>
        new Promise((resolve) => {
          if (answers.has(messageId)) return resolve({ data: answers.get(messageId) });
          const timer = setTimeout(() => resolve(undefined), timeout);
          notifiers.set(messageId, () => {
            clearTimeout(timer);
            resolve({ data: answers.get(messageId) });
          });
        }),
      stop: () => stopped.push(messageId),
    }),
  };
  const answer = (messageId: string, data: unknown) => {
    answers.set(messageId, data);
    notifiers.get(messageId)?.();
  };
  return { target, requests, answer, stopped };
}

function decodedRequest(request: Uint8Array) {
  return ClientSend.toObject(ClientSend.decode(request), { bytes: Array }) as { channel: string; messageId: string; data?: number[] };
}

describe('sendMessage', () => {
  it('sends a ClientSend with a new UUID and gives the handler reply of a processed message', async () => {
    const { target, requests, stopped } = targetWith([{ status: DONE, data: { ok: true } }]);

    const result = await sendMessage(target, codec, { text: 'hi' });

    expect(result).toEqual({ status: 'done', messageId: expect.stringMatching(/^[0-9a-f-]{36}$/), reply: { ok: true } });
    const request = decodedRequest(requests[0]!);
    expect(request.channel).toBe('rt1:chat:room');
    expect(request.messageId).toBe(result.messageId);
    expect(codec.decode(Uint8Array.from(request.data ?? []))).toEqual({ text: 'hi' });
    expect(stopped).toEqual([result.messageId]);
  });

  it('takes a duplicate as success', async () => {
    const { target } = targetWith([{ status: DUPLICATE }]);

    await expect(sendMessage(target, codec, 1, { messageId: 'm1' })).resolves.toEqual({ status: 'duplicate', messageId: 'm1' });
  });

  it('gives accepted at once for a tick-mode message by default', async () => {
    const { target, requests } = targetWith([{ status: ACCEPTED }]);

    await expect(sendMessage(target, codec, 'move', { messageId: 'm1' })).resolves.toEqual({ status: 'accepted', messageId: 'm1' });
    expect(requests).toHaveLength(1);
  });

  it('waits for the publication that answers an accepted message when asked', async () => {
    const { target, answer } = targetWith([{ status: ACCEPTED }]);

    const sending = sendMessage(target, codec, 'move', { messageId: 'm1', waitForResult: true });
    await vi.waitFor(() => expect(target.rpc).toHaveBeenCalledTimes(1));
    answer('m1', { moved: true });

    await expect(sending).resolves.toEqual({ status: 'done', messageId: 'm1', publication: { moved: true } });
  });

  it('sends an unanswered accepted message again with the same id', async () => {
    const { target, requests } = targetWith([{ status: ACCEPTED }, { status: DUPLICATE }]);

    await expect(sendMessage(target, codec, 'move', { messageId: 'm1', waitForResult: true, resultTimeout: 10 })).resolves.toEqual({ status: 'duplicate', messageId: 'm1' });
    expect(requests).toHaveLength(2);
    expect([...requests[1]!]).toEqual([...requests[0]!]);
  });

  it('stays accepted when every sending was accepted without an answer', async () => {
    const { target } = targetWith([{ status: ACCEPTED }, { status: ACCEPTED }]);

    await expect(sendMessage(target, codec, 'move', { messageId: 'm1', waitForResult: true, resultTimeout: 10, attempts: 2 })).resolves.toEqual({ status: 'accepted', messageId: 'm1' });
  });

  it('takes the answer that came while the resend was on its way', async () => {
    const { target, answer } = targetWith([{ status: ACCEPTED }, { status: DUPLICATE }]);
    const rpc = target.rpc;
    let sends = 0;
    target.rpc = async (request) => {
      sends += 1;
      if (sends === 2) answer('m1', 'late');
      return rpc(request);
    };

    await expect(sendMessage(target, codec, 'move', { messageId: 'm1', waitForResult: true, resultTimeout: 10 })).resolves.toEqual({
      status: 'done',
      messageId: 'm1',
      publication: 'late',
    });
  });

  it('sends again while the channel is busy, then fails as BUSY', { timeout: 10000 }, async () => {
    const recovered = targetWith([{ status: BUSY }, { status: DONE }]);
    const busy = targetWith([{ status: BUSY }, { status: BUSY }, { status: BUSY }]);

    await expect(sendMessage(recovered.target, codec, 1)).resolves.toMatchObject({ status: 'done' });
    await expect(sendMessage(busy.target, codec, 1)).rejects.toMatchObject({ code: 'BUSY', retryable: true });
    expect(busy.requests).toHaveLength(3);
  });

  it('fails as REJECTED with the reason, without sending again', async () => {
    const { target, requests } = targetWith([{ status: REJECTED, reason: 'not joined' }]);

    await expect(sendMessage(target, codec, 1)).rejects.toMatchObject({ code: 'REJECTED', reason: 'not joined' });
    expect(requests).toHaveLength(1);
  });

  it('sends again after a timeout or a closed connection, with the same bytes', async () => {
    const { target, requests } = targetWith([{ error: { code: 1, message: 'timeout' } }, { error: { code: 11, message: 'connection closed' } }, { status: DONE }]);

    await expect(sendMessage(target, codec, 'x')).resolves.toMatchObject({ status: 'done' });
    expect(new Set(requests.map((request) => request.join(','))).size).toBe(1);
  });

  it.each([
    [{ code: 3, message: 'disconnected' }, 'DISCONNECTED'],
    [{ code: 106, message: 'limit exceeded' }, 'TOO_LARGE'],
    [{ code: 107, message: 'bad request' }, 'BAD_REQUEST'],
    [{ code: 111, message: 'too many requests' }, 'RATE_LIMITED'],
    [{ code: 103, message: 'permission denied' }, 'FORBIDDEN'],
  ])('fails at once on %o as %s', async (error, code) => {
    const { target, requests } = targetWith([{ error }]);

    await expect(sendMessage(target, codec, 'x')).rejects.toMatchObject({ code });
    expect(requests).toHaveLength(1);
  });

  it('stops sending again once the channel would no longer know the message id', async () => {
    vi.useFakeTimers();
    try {
      const requests: Uint8Array[] = [];
      const target: SendTarget = {
        engineChannel: 'rt1:chat:room',
        whenSubscribed: () => Promise.resolve(),
        rpc: (request) => {
          requests.push(request);
          return new Promise((_, reject) => setTimeout(() => reject({ code: 1, message: 'timeout' }), 5000));
        },
        watchResult: () => ({ wait: async () => undefined, stop: () => undefined }),
      };

      const sending = sendMessage(target, codec, 'x').catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(20000);

      expect(await sending).toMatchObject({ code: 'TIMEOUT' });
      expect(requests).toHaveLength(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it('sends again after a temporary server error only', async () => {
    const temporary = targetWith([{ error: { code: 100, message: 'internal', temporary: true } }, { status: DONE }]);

    await expect(sendMessage(temporary.target, codec, 'x')).resolves.toMatchObject({ status: 'done' });
  });

  it('refuses message ids over 128 bytes of UTF-8 and empty ones before sending', async () => {
    const { target } = targetWith([]);

    for (const messageId of ['', 'x'.repeat(129), '가'.repeat(43)]) {
      await expect(sendMessage(target, codec, 1, { messageId })).rejects.toMatchObject({ code: 'BAD_REQUEST' });
    }
    await expect(sendMessage(targetWith([{ status: DONE }]).target, codec, 1, { messageId: '가'.repeat(42) })).resolves.toMatchObject({ status: 'done' });
    expect(target.rpc).not.toHaveBeenCalled();
  });

  it('refuses a message larger than a WebSocket message before sending', async () => {
    const { target } = targetWith([]);

    await expect(sendMessage(target, codec, new Uint8Array(2 * 1024 * 1024))).rejects.toMatchObject({ code: 'TOO_LARGE' });
    expect(target.rpc).not.toHaveBeenCalled();
  });

  it('leaves the largest message a plan allows to the gateway, and refuses one that a WebSocket message cannot hold', async () => {
    await expect(sendMessage(targetWith([{ status: DONE }]).target, codec, new Uint8Array(64_000))).resolves.toMatchObject({ status: 'done' });
    await expect(sendMessage(targetWith([]).target, codec, new Uint8Array(65_536))).rejects.toMatchObject({ code: 'TOO_LARGE' });
  });

  it('does not send to a channel that will not take it', async () => {
    const { target } = targetWith([], () => Promise.reject(new RealtimeError('NOT_SUBSCRIBED', 'gone')));

    await expect(sendMessage(target, codec, 1)).rejects.toMatchObject({ code: 'NOT_SUBSCRIBED' });
    expect(target.rpc).not.toHaveBeenCalled();
  });
});
