import { type ReactiveNode } from '@angular/core/primitives/signals';

/**
 * Callbacks fired when a reactive node gains its first live consumer
 * (`onWatched`) or loses its last one (`onUnwatched`).
 */
export interface LiveConsumerHooks {
  onWatched: () => void;
  onUnwatched: () => void;
}

/** Disposes {@link installLiveConsumerHooks}, restoring a plain data property. */
export type UninstallHooks = () => void;

/**
 * Angular has no public `watched`/`unwatched` hook on the reactive graph. But a
 * producer node's set of *live* consumers is the plain field `node.consumers`
 * (a linked list; `undefined` when empty). Inspecting the graph internals, that
 * field is written to a defined value *only* on the 0->1 transition (first live
 * consumer) and set back to `undefined` *only* on the true 1->0 transition; any
 * head-swap while the count stays > 0 leaves it defined. See
 * `producerAddLiveConsumer` / `producerRemoveLiveConsumerLink` in
 * `@angular/core/primitives/signals`.
 *
 * So redefining `consumers` as an accessor lets us observe those two crossings
 * exactly, giving push-based `onWatched`/`onUnwatched` with no polling. As a
 * bonus, passive reads (a bare `signal()` in an event handler, or a read from an
 * unwatched `computed`) never create a live-consumer link, so they never fire
 * `onWatched` — passive-read filtering falls out for free.
 *
 * This relies on private (unstable) framework internals; it is expected to be
 * paired with a public-API fallback strategy behind a common interface.
 */
export function installLiveConsumerHooks(
  node: ReactiveNode,
  hooks: LiveConsumerHooks,
): UninstallHooks {
  // Back the accessor with a private field seeded from the current value.
  let store: ReactiveNode['consumers'] = node.consumers;

  Object.defineProperty(node, 'consumers', {
    configurable: true,
    enumerable: true,
    get(): ReactiveNode['consumers'] {
      return store;
    },
    set(next: ReactiveNode['consumers']): void {
      const wasWatched = store !== undefined;
      const nowWatched = next !== undefined;
      store = next;
      // Fire only on the undefined <-> defined boundary; ignore head-swaps.
      if (!wasWatched && nowWatched) {
        hooks.onWatched();
      } else if (wasWatched && !nowWatched) {
        hooks.onUnwatched();
      }
    },
  });

  return () => {
    Object.defineProperty(node, 'consumers', {
      configurable: true,
      enumerable: true,
      writable: true,
      value: store,
    });
  };
}
