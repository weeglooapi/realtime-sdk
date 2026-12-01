// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Listener = (...args: any[]) => void;

/** Typed events whose listeners cannot break the emitter: a throwing listener is reported, not propagated. */
export class Emitter<Events extends { [E in keyof Events]: Listener }> {
  private readonly listeners = new Map<keyof Events, Map<Listener, Listener>>();

  /** Calls the listener on each event; returns a function that stops it. */
  on<E extends keyof Events>(event: E, listener: Events[E]): () => void {
    return this.add(event, listener, listener);
  }

  /** Calls the listener on the next event only; returns a function that stops it. */
  once<E extends keyof Events>(event: E, listener: Events[E]): () => void {
    const call: Listener = (...args) => {
      this.off(event, listener);
      listener(...args);
    };
    return this.add(event, listener, call);
  }

  /** Stops calling the listener, whether added with `on` or `once`. */
  off<E extends keyof Events>(event: E, listener: Events[E]): void {
    this.listeners.get(event)?.delete(listener);
  }

  /** Calls the listeners of an event in the order they were added. */
  protected emit<E extends keyof Events>(event: E, ...args: Parameters<Events[E]>): void {
    const calls = this.listeners.get(event);
    if (!calls) {
      return;
    }
    for (const call of [...calls.values()]) {
      try {
        call(...args);
      } catch (error) {
        reportListenerFailure(error);
      }
    }
  }

  private add<E extends keyof Events>(event: E, listener: Events[E], call: Listener): () => void {
    let calls = this.listeners.get(event);
    if (!calls) {
      calls = new Map();
      this.listeners.set(event, calls);
    }
    calls.set(listener, call);
    return () => this.off(event, listener);
  }
}

/** Rethrows a listener's error outside the SDK's call, where the runtime reports uncaught errors. */
function reportListenerFailure(error: unknown): void {
  setTimeout(() => {
    throw error;
  }, 0);
}
