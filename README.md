# weegloo-realtime

**Chat rooms, live cursors and small multiplayer games on a Weegloo Realtime, from the browser or Node.js.** The SDK connects with a signed-in member's token or a SpaceAccessToken, joins channels, sends messages to the channel's handler, and keeps the app's view of each channel right across reconnects.

JavaScript SDK for **Weegloo Realtime**, the WebSocket channels of a [Weegloo](https://weegloo.com) Space. Each channel's handler, set on its namespace, decides what a message does and who receives what.

- Connects with a ServiceLogin member's token ([`weegloo-service-user`](https://www.npmjs.com/package/weegloo-service-user)) or a SpaceAccessToken, and renews the connection token by itself.
- Joins `Public`, `Personal` and `Token` channels; for `Token` channels it asks Weegloo for subscription tokens and shares one request across channels.
- `send()` resolves with what the handler did, and sends again safely (same message id) after a timeout, a dropped connection or a busy channel.
- Keeps each channel's view right across reconnects: `state` replaces, `message` adds.
- Presence, and channels the server puts a user in (matchmaking).
- MessagePack on the wire. ESM, CommonJS and a `<script>` build; TypeScript types included.

It is a thin layer over [centrifuge-js](https://github.com/centrifugal/centrifuge-js) (the WebSocket client of the engine's gateway) that adds what Weegloo needs on top: the token exchange, subscription tokens, MessagePack payloads, message ids with safe resends, and the reconnect rule for channel state.

---

## What you need

- **A Realtime in your Space.** Its id is the `realtimeId` option.
- **A namespace for each kind of channel.** A namespace is the channel name's prefix (`chat` in `chat:lobby`) and sets the channel's handler (such as the built-in `ChatRoom` or `Relay`), who may join (`Public`, `Personal` or `Token`) and presence (`Visible`, `Hidden` or `Off`).
- **A token**, one of:
  - a signed-in member's access token, from `weegloo-service-user` (pass `getToken`);
  - a SpaceAccessToken (pass `token`). Anyone who opens a public page can read it, so bind it to a role that allows nothing but `Execute` on the Realtime.

---

## Install

### With a bundler or Node.js

```bash
npm install weegloo-realtime
```

```js
import { WeeglooRealtime } from 'weegloo-realtime';
```

Node.js 22+ works as is. On Node.js 20, pass a WebSocket: `new WeeglooRealtime({ ..., websocket: WebSocket })` with `import WebSocket from 'ws'`.

### With a `<script>` tag (static sites, Weegloo WebHosting)

The `<script>` build is `dist/weegloo-realtime.min.js`. It has no dependencies and defines the global `WeeglooRealtime`, the client class, with `WeeglooRealtime.RealtimeError` and `WeeglooRealtime.RealtimeChannel` on it.

Load it from a CDN that serves npm packages, pinned to an exact version. Take the `integrity` value of that version from its `dist/manifest.json` (`https://cdn.jsdelivr.net/npm/weegloo-realtime@VERSION/dist/manifest.json`), so the browser refuses a file that is not the one you tested:

```html
<script
  src="https://cdn.jsdelivr.net/npm/weegloo-realtime@VERSION/dist/weegloo-realtime.min.js"
  integrity="INTEGRITY_FROM_MANIFEST"
  crossorigin="anonymous"></script>
<script>
  const realtime = new WeeglooRealtime({ spaceId: SPACE_ID, realtimeId: REALTIME_ID, token: 'SPCAT...' });
</script>
```

Or serve the file with your site: copy `node_modules/weegloo-realtime/dist/weegloo-realtime.min.js` into it. For a long cache, copy the content-addressed `dist/weegloo-realtime.<hash>.min.js` instead (its name is `pinned` in `dist/manifest.json`); a new build gets a new name.

---

## A chat room

```js
import WeeglooServiceLogin from 'weegloo-service-user';
import { WeeglooRealtime } from 'weegloo-realtime';

const auth = WeeglooServiceLogin.init({ spaceId: SPACE_ID, provider: 'google' });

const realtime = new WeeglooRealtime({
  spaceId: SPACE_ID,
  realtimeId: REALTIME_ID,
  getToken: () => auth.getAccessToken(), // the member's token; a SpaceAccessToken works too: `token: 'SPCAT...'`
});

const room = realtime.subscribe('chat:lobby', { presence: true });

let lines = [];
room.on('state', (recent) => {
  lines = recent ?? []; // the handler's join data: REPLACE what you had
  render(lines);
});
room.on('message', (line) => {
  lines.push(line); // { u: userId, t: text, at: ms } — live and recovered lines, in order
  render(lines);
});
room.on('join', (member) => showJoined(member.userId));
room.on('unsubscribed', ({ code, reason }) => showLeftRoom(code, reason));

await realtime.connect();

document.querySelector('form').onsubmit = async (event) => {
  event.preventDefault();
  try {
    const result = await room.send({ t: input.value }); // the line shows up when it comes back as a 'message'
    if (result.reply?.e) showError(result.reply.e); // the room refused it: 'format' | 'length' | 'flood'
  } catch (error) {
    showError(error.code); // e.g. 'BUSY', 'RATE_LIMITED', 'DISCONNECTED'
  }
};
```

The channel's handler decides what a subscriber gets on joining, what a message does and who receives what. This example uses the built-in `ChatRoom` handler (the namespace's `handler` is `{ "type": "Builtin", "builtin": "ChatRoom" }`): it takes `{ t: text }`, broadcasts `{ u: userId, t: text, at: ms }` to the room, answers a refused line with `{ e: reason }`, and gives a joining subscriber the recent lines, oldest first.

### The same chat room in plain JavaScript

No Node.js, npm or bundler: one HTML file with two `<script>` tags. Fill in the two ids and `VERSION` / `INTEGRITY_FROM_MANIFEST` (see [Install](#with-a-script-tag-static-sites-weegloo-webhosting)), serve the page over `http(s)://` (the sign-in callback does not work from `file://`), and set it as the ServiceLogin's `callbackUrl` (see [`weegloo-service-user`](https://www.npmjs.com/package/weegloo-service-user)).

```html
<!doctype html>
<meta charset="utf-8">
<title>Lobby</title>

<button id="login">Sign in</button>
<button id="logout" hidden>Sign out</button>
<ul id="lines"></ul>
<form id="form" hidden>
  <input id="text" autocomplete="off">
  <button>Send</button>
</form>
<p id="status"></p>

<script src="https://weegloo-media.com/static/libs/service-login/service-login.min.js"></script>
<script
  src="https://cdn.jsdelivr.net/npm/weegloo-realtime@VERSION/dist/weegloo-realtime.min.js"
  integrity="INTEGRITY_FROM_MANIFEST"
  crossorigin="anonymous"></script>
<script>
  const SPACE_ID = 'YOUR_SPACE_ID';
  const REALTIME_ID = 'YOUR_REALTIME_ID';

  const $ = (selector) => document.querySelector(selector);
  const auth = WeeglooServiceLogin.init({ spaceId: SPACE_ID, provider: 'google' });

  $('#login').onclick = () => auth.login();
  $('#logout').onclick = async () => {
    await auth.logout();
    location.reload();
  };

  function showLine(line) {
    const item = document.createElement('li');
    item.textContent = `${line.u}: ${line.t}`; // textContent, never innerHTML: other users wrote this text
    $('#lines').append(item);
  }

  async function joinLobby() {
    const realtime = new WeeglooRealtime({
      spaceId: SPACE_ID,
      realtimeId: REALTIME_ID,
      getToken: () => auth.getAccessToken(),
    });
    realtime.on('disconnected', ({ code, error }) => {
      $('#status').textContent = `Disconnected (${code}${error ? `, ${error.code}` : ''})`;
    });

    const room = realtime.subscribe('chat:lobby');
    room.on('state', (recent) => {
      $('#lines').replaceChildren(); // state REPLACES what the page shows
      (recent ?? []).forEach(showLine);
    });
    room.on('message', showLine); // a message ADDS one line
    room.on('unsubscribed', ({ code, reason }) => {
      $('#status').textContent = `Left the room (${code} ${reason})`;
    });

    $('#form').onsubmit = async (event) => {
      event.preventDefault();
      const text = $('#text').value.trim();
      if (!text) return;
      $('#text').value = '';
      try {
        const result = await room.send({ t: text }); // the line shows up when it comes back as a message
        if (result.reply?.e) $('#status').textContent = `Not sent: ${result.reply.e}`;
      } catch (error) {
        $('#status').textContent = `Not sent: ${error.code}`;
      }
    };

    await realtime.connect();
    $('#form').hidden = false;
  }

  (async () => {
    // The sign-in returns to this page with ?exchangeToken=...: trade it first.
    if (location.search.includes('exchangeToken=')) {
      try { await auth.handleCallback(); } catch (error) { console.error(error); }
    }
    if (!auth.isLoggedIn()) return;
    $('#login').hidden = true;
    $('#logout').hidden = false;
    try {
      await joinLobby();
    } catch (error) {
      $('#status').textContent = `Could not connect: ${error.code}`;
    }
  })();
</script>
```

Without sign-in (a public page with a SpaceAccessToken), leave out the `service-login` script and the `auth` lines, call `joinLobby()` directly, and pass `token: 'SPCAT...'` in place of `getToken`. Each connection then gets its own user id.

---

## The rules that matter

### State replaces, messages add

A channel emits two kinds of data:

| Event | What it is | What the app does |
|---|---|---|
| `state` | The handler's join data, such as the current state of a room | **Replace** everything it built for the channel |
| `message` | A publication of the channel, live or recovered after a reconnect | **Add** it on top |

`state` comes on the first subscription and again whenever the SDK could not recover what was missed — after a reconnect to a channel without recovery, after a gap too old to recover, after the server dropped the connection's session (code 3014), after a resync that could not pick up where the channel was (code 2500, see [When a channel ends](#when-a-channel-ends)). When a reconnect or a resync recovers every missed message, there is no new `state`: the missed messages arrive as `message` events, in order. Messages that come with a subscription always follow its `state`. Handling `state` as "replace" and `message` as "add" is all it takes to stay correct; adding the join data to what the app had would show messages twice.

### Channel names

`prefix:name`, where `prefix` is a namespace of the Realtime (lowercase letter first, then lowercase letters, digits, `_`, `-`; 2–32 characters) and `name` is up to 128 letters, digits and `_ - . : @ =`. Names are case-sensitive and ASCII only. The SDK refuses other names with `INVALID_CHANNEL`.

### Who may join

The namespace's access policy decides:

| Policy | Subscribe with |
|---|---|
| `Public` | `realtime.subscribe('chat:lobby')` |
| `Personal` | `realtime.subscribe('inbox:' + realtime.userId)` after `connect()` — the name after the prefix must be the connection's user id |
| `Token` | `realtime.subscribe('match:42', { subscriptionToken: true })` — the SDK asks Weegloo for a subscription token, which runs the namespace's access Script. Pass what the Script reads with `subscriptionToken: { accessData: { inviteCode } }` |

Channels of one namespace with the same `accessData` share token requests (up to 20 channels a request): a request also covers the other channels of the group, which then use that token when theirs runs out. So the access Script runs about once per group, not once per channel. A channel the Script does not allow ends with `unsubscribed` code `1` and `error.code === 'FORBIDDEN'`.

A subscription token lasts as long as a connection token (10 minutes), and the SDK gets a new one before it runs out. So the access Script runs again with the same `accessData` about every 10 minutes per subscription, counted in the Organization's Script executions. Write it to give the same answer for the same data: check membership rather than use up a one-time code.

The channel's handler can also refuse a subscriber (`unsubscribed` code `403`, `reason` such as `forbidden`, `kicked`, `full`). A channel that kept no state in the last 24 hours (a new room) is also refused with `403` when the Organization has used up its storage for channel state (`storage limit`), or when the user — for an anonymous connection, its network — opened too many new rooms in a day (`user storage limit`). Rooms that kept state still take joins.

### Sending and what comes back

`send(data)` resolves with what the channel did:

| `status` | Meaning |
|---|---|
| `done` | Processed. `reply` is the handler's reply to the sender, if it gave one |
| `accepted` | Tick mode: queued for the channel's next tick |
| `duplicate` | A message with this id was already processed or accepted — treat it as sent |

Each message has an id: a UUID, or your own `messageId` (at most 128 bytes), which must be unique for the user across tabs and devices — the channel takes a repeated id of the same user as a duplicate. The SDK sends the same message again, with the same id, when no answer comes in time, when the connection drops while sending, and when the channel is `BUSY`; 3 tries by default (`attempts`). Publications that answer one of your messages give its id as `context.messageId` in the `message` event, so the sender can tell its own message apart.

A publication does not carry the id itself but a tag (`mid`) made from the id and a random salt the SDK sends with the message; only the sender can match it, so other subscribers cannot read the id from it. The SDK matches the tags of the latest 1,000 messages a channel object sent: a publication that answers an older one (such as one recovered after a long reconnect) or a message another tab sent comes without `messageId`. With your own `messageId`, the SDK derives the salt from the channel, the user and the id with a random secret it keeps in `localStorage` (key `weegloo-realtime:device-secret`), so the answer to a message sent again after a reload is named too; where `localStorage` cannot be written, the secret lasts for the page.

A channel knows a message id again for 10 seconds after it last saw it, so the SDK sends a message again only within 9 seconds of the first sending; after that it gives up with the last error (or `accepted`).

In a **tick-mode** channel, a message is `accepted` at once and processed on the next tick; what it caused comes as `message` events. What a tick sends to the channel may come in one publication; the SDK gives each item as its own `message` event. A handler can tie a result to the message (the built-in `ChatRoom` and `Relay` do). Then `{ waitForResult: true }` makes `send()` wait for that publication, give it as `publication`, and send the message again when none comes in `resultTimeout` (2 s). Leave it off for handlers that answer with a state per tick: every message would be sent twice.

One connection may send 50 KiB a second (bursts of 100 KiB). A message counts its data and `messageId` in whole KiB, at least one, and a `presence()` or `presenceStats()` call counts one. For input sampled on every frame, send the latest state at a fixed rate instead. Handle every `send()` promise: one rejected with nobody awaiting it is an unhandled rejection.

The Organization also has a peak bandwidth for what its connections receive. Over it, the messages of a channel with recovery come late, up to 5 seconds' worth, and beyond that the SDK recovers them by subscribing again; the messages of a channel without recovery, `join` and `leave` events and messages to chosen users are dropped; `presence()` and `presenceStats()` fail with `RATE_LIMITED`. `send()` is not refused for it.

Failures reject with a `RealtimeError`: `REJECTED` (the handler refused, see `error.reason`), `BUSY` (the channel stayed busy through the resends — such as when it takes as many messages a second as its namespace allows, or when the Organization is over what its plan gives the channel's server for the moment: the processing of its handlers, or the messages they may send a second), `RATE_LIMITED` (more than 50 KiB a second of messages on one connection; for `presence()` and `presenceStats()`, also the Organization over its peak bandwidth), `TOO_LARGE` (`data` takes more than 64,000 bytes as MessagePack), `BAD_REQUEST` (the data nests arrays and objects more than 64 deep, or holds a value MessagePack cannot carry), `NOT_SUBSCRIBED`, `TIMEOUT`, `DISCONNECTED`.

### Channels the server puts you in

A channel's handler can put a user in another channel — matchmaking moving players into a match, for example. The SDK gives such a channel through `serverSubscribed`; add its listeners in the callback, and its first `state` follows:

```js
realtime.on('serverSubscribed', (match) => {
  match.on('state', startMatch);
  match.on('message', applyMove);
  match.on('unsubscribed', endMatch);
});
```

`channel.serverSide` is `true` for these. You can send to them like any channel, but only the server can take the connection out (`unsubscribe()` throws `SERVER_SUBSCRIPTION`); a kick tells why in the `unsubscribed` event's `reason`. A listener added later can read the latest join data from `channel.joinData`.

### When a channel ends

`unsubscribed` is final: the SDK does not subscribe again, and the channel object is done. Subscribe again for a new one.

| `code` | Why |
|---|---|
| `0` | `unsubscribe()` |
| `1` | No subscription token: the access Script refused, or the caller lost access (see `error`) |
| `106` | The connection already holds as many channels as it may (128), or `data` is over 4 KiB |
| `403` | The channel refused the subscription (`reason`) |
| `2000` | The server took the connection out of the channel, such as a kick by the handler or the Space's admin |
| `2100` | The channel's namespace was deleted, or made again under the same name (`reason`: `namespace deleted`) |
| `2500` | A channel the server put you in was resynced, and the server did not put the connection back in it within 10 seconds |

A `subscribing` event with code `2500` is a resync, not an end: the server takes the connection out of the channel and puts it back in at once, which it does when it cannot vouch that the connection got every message in order — after the channel's server restarted, for example. The channel object, its listeners and its state stay. After `subscribing` comes `subscribed`: with `recovered: true` and no `state` when the new subscription picks up where the channel was, or after a `state` with the new join data (replace) when it does not. The messages that came with the subscription follow as `message` events, in order. A client-side channel subscribes again by itself; a server-side channel waits for the server and ends with `2500` only when the server does not put the connection back within 10 seconds.

While a namespace is being replaced, or while a channel cannot take a join for a moment (it is moving to another server, the store that keeps its state does not answer, or the Organization is over its budget on that server, as for `BUSY`), joining fails for a moment: the channel reports an `error` (`UNAVAILABLE`, `reason` `namespace changed` or `busy`) and the SDK subscribes again by itself.

### Connection

`connect()` resolves once connected. Then `realtime.userId` is the connection's user id: the member's id, or for a SpaceAccessToken an id made for the connection, which changes when it connects again with a new token. The SDK reconnects on its own until `disconnect()` or a final refusal; `disconnect()` also rejects a `connect()` still waiting, with `DISCONNECTED`. `disconnected` tells why it stopped:

| `code` | Why |
|---|---|
| `0` | `disconnect()` |
| `1` | Connecting cannot work: the Weegloo token was refused (`error.code`: `UNAUTHORIZED`, `FORBIDDEN` — no permission, the Organization's Realtime is suspended or over its monthly data transfer — or `NOT_FOUND`), or the setup is wrong (`BAD_REQUEST`, such as no WebSocket on Node.js 20) |
| `3` | The gateway closed the connection over a WebSocket message longer than it takes (64 KiB). The client keeps every message within that, so the gateway takes less than this version of the client expects |
| `3500` | The gateway refused the connection token |
| `3503` | The Realtime was turned off or deleted, or the Organization was suspended |
| `3504` | The Organization has as many connections as its plan allows |

`getToken` is called whenever a new token is needed: to connect, every few minutes before the connection token expires, and when the server drops the session because the member's access changed. Return the member's current access token; return nothing to stop as unauthorized. A failed call (throwing) is retried and reported as an `error` event, so log those.

A SpaceAccessToken in a public page is readable by anyone who opens it. Bind it to a role that allows nothing but `Execute` on the Realtime.

---

## Presence

In namespaces with `Visible` presence:

```js
const room = realtime.subscribe('chat:lobby', { presence: true }); // join and leave events
room.on('join', ({ userId, clientId }) => {});
room.on('leave', ({ userId, clientId }) => {});
const members = await room.presence();            // [{ userId, clientId }]
const { clients, users } = await room.presenceStats();
```

`Hidden` presence gives only `presenceStats()`; `Off` gives neither (`FORBIDDEN`).

---

## API

### `new WeeglooRealtime(options)`

| Option | |
|---|---|
| `spaceId`, `realtimeId` | Required |
| `getToken` | `() => string \| null \| Promise<…>`: a member's access token or a SpaceAccessToken |
| `token` | A fixed token (SpaceAccessToken) in place of `getToken` |
| `baseUrl` | Default `https://realtime.weegloo.com` |
| `websocket` | WebSocket constructor where there is none (Node.js 20) |
| `fetch` | Default: the global `fetch` |
| `timeout` | Answer timeout in ms, at least and by default 5000 |
| `forceFloat32` | Encode fractional numbers as 32-bit floats (smaller game updates) |
| `debug` | Log the protocol traffic. The log holds the connection token, valid for 10 minutes: do not share it |

Methods: `connect()`, `disconnect()`, `subscribe(name, { data, presence, subscriptionToken })`, `channel(name)`, `channels()`, `send(name, data, options)`. Properties: `status` (`'disconnected' | 'connecting' | 'connected'`), `userId`. Events: `connecting`, `connected` (`{ clientId, userId }`), `disconnected`, `serverSubscribed`, `error` (problems the SDK retries; for logging).

### `RealtimeChannel`

Methods: `send(data, { messageId, attempts, waitForResult, resultTimeout })`, `presence()`, `presenceStats()`, `unsubscribe()`. Properties: `name`, `status` (`'subscribing' | 'subscribed' | 'unsubscribed'`), `serverSide`, `joinData` (the data of the latest `state` event). Events: `state`, `message`, `join`, `leave`, `subscribing`, `subscribed` (`{ recovered }`), `unsubscribed`, `error`.

`on(event, listener)` returns a function that removes the listener. A listener that throws does not break the SDK; the error is rethrown outside it, where the runtime reports uncaught errors.

### Data

Values go over the wire as MessagePack: objects, arrays, strings, numbers, booleans, `null`, `Uint8Array` and `Date`. `undefined` properties are left out, as in JSON. Arrays and objects nest at most 64 deep. The subscription's `data` is at most 4 KiB.

---

## Development

```bash
npm install
npm run build      # dist/: ESM, CommonJS, the <script> build, manifest.json, type declarations
npm test           # unit tests
npm run test:e2e   # end-to-end tests against a fake gateway; needs Go (GO_BINARY or go on PATH)
```

The fake gateway (`test/e2e/fake-gateway`) runs the gateway's client-facing contract on the same centrifuge server library and serves the Realtime token API. Keep it in step with the gateway when the contract changes.
