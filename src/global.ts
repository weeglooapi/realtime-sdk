import { RealtimeChannel } from './channel';
import { RealtimeError } from './errors';
import { WeeglooRealtime } from './realtime';

/** The `<script>` build: the global `WeeglooRealtime` is the client class, with the error and channel classes on it. */
(globalThis as Record<string, unknown>).WeeglooRealtime = Object.assign(WeeglooRealtime, { RealtimeError, RealtimeChannel });
