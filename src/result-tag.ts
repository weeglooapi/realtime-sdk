import { hmac } from '@noble/hashes/hmac';
import { sha256 } from '@noble/hashes/sha2';
import { bytesToHex, concatBytes, hexToBytes, utf8ToBytes } from '@noble/hashes/utils';

/** How long the salt of a message is (proto `ClientSend.message_salt`). */
export const MESSAGE_SALT_BYTES = 16;
/** How much of the SHA-256 of a message's salt and id the tag of its answer holds. */
const RESULT_TAG_BYTES = 9;
const DEVICE_SECRET_BYTES = 32;
const DEVICE_SECRET_KEY = 'weegloo-realtime:device-secret';
const DEVICE_SECRET_PATTERN = /^[0-9a-f]{64}$/;
const SEPARATOR = new Uint8Array([0]);

let deviceSecret: Uint8Array | undefined;

/** A random salt, for a message whose id the SDK made. */
export function newMessageSalt(): Uint8Array {
  return crypto.getRandomValues(new Uint8Array(MESSAGE_SALT_BYTES));
}

/**
 * The salt of a message with the app's own id: the same for the same channel, user and id on every page of this browser, so a
 * resend after a reload is answered with the tag the first sending got.
 */
export function derivedMessageSaltOf(engineChannel: string, userId: string, messageId: string): Uint8Array {
  const input = concatBytes(utf8ToBytes(engineChannel), SEPARATOR, utf8ToBytes(userId), SEPARATOR, utf8ToBytes(messageId));
  return hmac(sha256, deviceSecretOf(), input).slice(0, MESSAGE_SALT_BYTES);
}

/** The tag of the publications that answer a message: the sender, who knows the salt, makes it; others cannot read the id from it. */
export function resultTagOf(salt: Uint8Array, messageId: string): string {
  return base64UrlOf(sha256(concatBytes(salt, utf8ToBytes(messageId))).subarray(0, RESULT_TAG_BYTES));
}

/** The secret this browser keeps for message salts, made on first use; where localStorage cannot keep it, one for this page. */
function deviceSecretOf(): Uint8Array {
  deviceSecret ??= storedDeviceSecret() ?? storeDeviceSecret(crypto.getRandomValues(new Uint8Array(DEVICE_SECRET_BYTES)));
  return deviceSecret;
}

function storedDeviceSecret(): Uint8Array | undefined {
  const stored = withLocalStorage((storage) => storage.getItem(DEVICE_SECRET_KEY));
  return typeof stored === 'string' && DEVICE_SECRET_PATTERN.test(stored) ? hexToBytes(stored) : undefined;
}

function storeDeviceSecret(secret: Uint8Array): Uint8Array {
  withLocalStorage((storage) => storage.setItem(DEVICE_SECRET_KEY, bytesToHex(secret)));
  return secret;
}

/** Runs an operation on localStorage; undefined where there is none, or where the page may not use it and reading it throws. */
function withLocalStorage<T>(operation: (storage: Storage) => T): T | undefined {
  try {
    return typeof localStorage === 'object' && localStorage !== null ? operation(localStorage) : undefined;
  } catch {
    return undefined;
  }
}

/** Base64url without padding. */
function base64UrlOf(bytes: Uint8Array): string {
  return btoa(String.fromCharCode(...bytes)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}
