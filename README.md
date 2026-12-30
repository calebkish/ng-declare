# ng-declare

Declarative data loading for Angular, built on RxJS and signals.

You declare where data comes from, when to load it again, and how local changes update it. The library supplies the loading state, the error state, the sharing, and the cleanup.

| Function | Use it to |
| --- | --- |
| [`rxQuery`](#read-data-rxquery) | Read data, share it, and load it again |
| [`rxMutationStore`](#change-data-rxmutationstore) | Change data and tell other code about each success |
| [`rxAction`](#start-work-from-the-ui-rxaction) | Start work from an event and show its state |
| [`keyedMemo`](#one-query-for-each-id) | Keep one query or action for each ID |
| [`rxLoadable`](#derive-data-rxloadable) | Derive a new value from a query |
| [`rxShared`](#share-an-observable-rxshared) | Share an observable that has no loading state |
| [`combineLoadables` and others](#work-with-loadables) | Combine and map loading states |
| [`toSignalRefCounted`](#convert-an-observable-to-a-signal-tosignalrefcounted) | Convert an observable to a signal that subscribes only while it is in use |

The library uses `@angular/core` and `rxjs`. The examples import from `ng-declare`. Change this name if your project uses a different package name or path.

## Quick start

This example reads a list of banners, creates a banner, and deletes a banner. The first version uses the Angular `rxResource`. The second version does the same work with this library. In both versions, `BannerApi` is a service that sends the HTTP requests with `HttpClient`.

### Before: use Angular `rxResource`

`rxResource` manages the loading state and the error state of the list. It is for reads only, so the service manages the state of each create and delete with signals:

```ts
// banner.service.ts (before)
import { inject, Injectable, signal } from '@angular/core';
import { rxResource } from '@angular/core/rxjs-interop';
import { finalize } from 'rxjs';
import { BannerApi, CreateBannerRequest } from './banner-api';

@Injectable({ providedIn: 'root' })
export class BannerService {
  private readonly api = inject(BannerApi);

  readonly banners = rxResource({ stream: () => this.api.getAll$() });

  readonly creating = signal(false);
  readonly createError = signal<unknown>(undefined);
  readonly deleting = signal(false);
  readonly deleteError = signal<unknown>(undefined);

  create(request: CreateBannerRequest): void {
    this.creating.set(true);
    this.createError.set(undefined);
    this.api
      .create$(request)
      .pipe(finalize(() => this.creating.set(false)))
      .subscribe({
        next: () => this.banners.reload(),
        error: (error) => this.createError.set(error),
      });
  }

  delete(id: string): void {
    this.deleting.set(true);
    this.deleteError.set(undefined);
    this.api
      .delete$(id)
      .pipe(finalize(() => this.deleting.set(false)))
      .subscribe({
        next: () => {
          if (this.banners.hasValue()) {
            this.banners.update((banners) => banners?.filter((banner) => banner.id !== id));
          }
        },
        error: (error) => this.deleteError.set(error),
      });
  }
}
```

The component reads the signals:

```ts
// banner-list.component.ts (before)
import { ChangeDetectionStrategy, Component, inject } from '@angular/core';
import { BannerService } from './banner.service';

@Component({
  selector: 'app-banner-list',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    @if (service.banners.error()) {
      <p>The banners did not load.</p>
      <button type="button" (click)="service.banners.reload()">Try again</button>
    }

    @if (service.banners.hasValue()) {
      @for (banner of service.banners.value(); track banner.id) {
        <p>{{ banner.message }}</p>
        <button type="button" [disabled]="service.deleting()" (click)="service.delete(banner.id)">
          Delete
        </button>
      } @empty {
        <p>There are no banners.</p>
      }
    } @else if (service.banners.isLoading()) {
      <p>Loading...</p>
    }
  `,
})
export class BannerListComponent {
  protected readonly service = inject(BannerService);
}
```

For a simple read, `rxResource` is sufficient. When changes also affect the data, this version has these limits:

- **Repeated code for changes:** Each type of change needs its own signals and callbacks.
- **Incorrect state:** If two deletes run at the same time, `deleting` becomes `false` when the first one ends.
- **Missed reloads:** `reload()` does nothing while a load is in progress. If a create succeeds at that time, the new banner can be missing from the list.
- **Conflicts between a delete and a load:** During a reload, `update()` cancels the load, so the list does not get the new data. During the first load, there is no list to update, and the response can still contain the deleted banner.
- **Loss of old data:** If a reload fails, the resource no longer has the old list to show.
- **Data for the full session:** In a root service, the resource loads when the service is created, even if no component shows the banners. It keeps the data until the application is destroyed.

You can correct each limit with more code, but you must do it again in each service.

### After: declare the behavior

A query declares how to read the data and what changes it. Create and delete become mutations, and actions start them from the UI:

```ts
// banner.service.ts
import { inject, Injectable } from '@angular/core';
import { rxAction, rxMutationStore, rxQuery } from 'ng-declare';
import { map, merge, Subject } from 'rxjs';
import { Banner, BannerApi, CreateBannerRequest } from './banner-api';

@Injectable({ providedIn: 'root' })
export class BannerService {
  private readonly api = inject(BannerApi);
  private readonly retry$ = new Subject<void>();

  private readonly createMutation = rxMutationStore((request: CreateBannerRequest) =>
    this.api.create$(request),
  );
  private readonly deleteMutation = rxMutationStore((id: string) => this.api.delete$(id));

  readonly banners = rxQuery({
    $: this.api.getAll$(),
    refetchOn: () => merge(this.retry$, this.createMutation.success$),
    patch$: this.deleteMutation.success$.pipe(
      map(({ args: [id] }) => (banners: Banner[]) => banners.filter((banner) => banner.id !== id)),
    ),
  });

  readonly createBanner = rxAction(
    (request: CreateBannerRequest) => this.createMutation.getMutation(request).$,
  );
  readonly deleteBanner = rxAction((id: string) => this.deleteMutation.getMutation(id).$);

  retry(): void {
    this.retry$.next();
  }
}
```

The component reads the signals. It has no subscriptions to manage.

```ts
// banner-list.component.ts
import { ChangeDetectionStrategy, Component, inject } from '@angular/core';
import { BannerService } from './banner.service';

@Component({
  selector: 'app-banner-list',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    @let banners = service.banners.loadable();
    @let deletion = service.deleteBanner.signal();

    @if (banners.error) {
      <p>The banners did not load.</p>
      <button type="button" (click)="service.retry()">Try again</button>
    }

    @if (banners.data; as list) {
      @for (banner of list; track banner.id) {
        <p>{{ banner.message }}</p>
        <button
          type="button"
          [disabled]="deletion.loading"
          (click)="service.deleteBanner.trigger(banner.id)"
        >
          Delete
        </button>
      } @empty {
        <p>There are no banners.</p>
      }
    } @else if (banners.loading) {
      <p>Loading...</p>
    }
  `,
})
export class BannerListComponent {
  protected readonly service = inject(BannerService);
}
```

The parts of the first version change as follows:

| Before | After |
| --- | --- |
| `banners.value()`, `banners.isLoading()`, and `banners.error()` | `banners.loadable()` |
| `creating` and `createError` | `createBanner.signal()` |
| `deleting` and `deleteError` | `deleteBanner.signal()` |
| `banners.reload()` after a create | `refetchOn`, which also replaces a load that is in progress |
| `banners.update(...)` after a delete | `patch$`, which does not cancel a load and also corrects its response |
| `banners.reload()` from the "Try again" button | `retry()`, which emits on `retry$` |

Actions of the same type run one after the other, so the state stays correct. If a reload fails, `loadable()` contains the error and the old list. The query loads when the first component reads it, and releases the data 5 seconds after the last one closes.

### Why a declarative style helps

Imperative code changes a value from a different place, after the value is declared. Declarative code describes the full behavior of a value in its declaration.

In the first version, `rxResource` declares how the banners load, but the declaration is not complete. `create()` calls `banners.reload()`, and `delete()` calls `banners.update()`. All code that can access `banners` can do the same. To know why the list changed, you must find all of these calls.

In the second version, the declaration of `banners` contains the source, each reason to load again, and each local change. This has these advantages:

- **You can understand a value in one place.** If the list is incorrect, start at its declaration, not at each event handler.
- **Changes stay local.** Mutations do not know which queries use them. If banners can also be imported, add the new mutation to the query. The code that starts the import does not have to reload the list:

  ```ts
  refetchOn: () => merge(
    this.retry$,
    this.createMutation.success$,
    this.importMutation.success$,
  ),
  ```

- **The library can control the timing.** The query knows all of its inputs, so it can cancel an old load or apply a delete to a response that arrives later. With separate commands, each caller must handle these conditions.
- **Derived values stay correct.** A value from `computed` or `rxLoadable` follows its source. A copy in a second signal must be updated each time the source changes.

Some imperative code is always necessary, because a user event must start the work. Keep that code small: call `trigger()` or `retry()` in the event handler, and declare the results of the event in the queries that use it.

## The `Loadable` type

Most functions use this type to describe the state of asynchronous work:

```ts
interface Loadable<T> {
  loading: boolean;
  data?: T;
  error?: any;
}
```

`data` and `error` can stay set during a new load. Thus, you can show old data while new data loads:

| State | `loading` | `data` | `error` |
| --- | --- | --- | --- |
| First load | `true` | not set | not set |
| Loaded | `false` | new data | `undefined` |
| Loading again | `true` | old data | `undefined` |
| Second load failed | `false` | old data | the error |
| Loading again after a failure | `true` | old data | old error |

To show a loading indicator only for the first load, check `loading` and `data` together.

## Read data: `rxQuery`

```ts
rxQuery({ $, refetchOn?, patch$? })
```

It returns the same data in four forms:

| Property | Type | On an error |
| --- | --- | --- |
| `loadable` | `Signal<Loadable<T>>` | Sets `error` |
| `s` | `Signal<T \| undefined>` | Keeps the last data |
| `loadable$` | `Observable<Loadable<T>>` | Emits a state with `error`, and stays active |
| `$` | `Observable<T>` | Throws the error to the subscriber |

Use `loadable` in templates. Use `s` when you need only the data.

### When a query loads

- A query does nothing until something uses it: a template, an `effect`, a `computed` that one of them reads, or a subscription.
- **A read in an event handler does not start a query.** If nothing else uses the query, the signal gives its initial value.
- All users share one load.
- The query keeps its data for 5 seconds after the last user leaves. After that, the next user starts a new load.

To keep data for the full session, add `shareReplay(1)` to the source. Do this only for data that does not change, because `refetchOn` then gets the saved value. `shareReplay` does not save an error, so a refetch after a failure sends a new request.

```ts
// category.service.ts
import { inject, Injectable } from '@angular/core';
import { rxQuery } from 'ng-declare';
import { shareReplay } from 'rxjs';
import { CategoryApi } from './category-api';

@Injectable({ providedIn: 'root' })
export class CategoryService {
  readonly categories = rxQuery({
    $: inject(CategoryApi).getAll$().pipe(shareReplay(1)),
  });
}
```

### Load again: `refetchOn`

`refetchOn` returns an observable. The query loads again each time that observable emits. A new load cancels a load that is in progress.

The function receives `data$` and `loadable$` of the query, so the data can control the next load. This query loads again 5 seconds after each response, until the job is complete:

```ts
// job-status.ts
import { rxQuery } from 'ng-declare';
import { EMPTY, Observable, switchMap, timer } from 'rxjs';

interface Job {
  status: 'running' | 'complete';
}

export function jobQuery(getJob$: Observable<Job>) {
  return rxQuery({
    $: getJob$,
    refetchOn: (job$) =>
      job$.pipe(switchMap((job) => (job.status === 'running' ? timer(5000) : EMPTY))),
  });
}
```

`data$` skips failed loads. In this example, a failure stops the polling. Use `loadable$` to react to errors.

### Update locally: `patch$`

`patch$` emits functions that receive the current data and return the new data. Use it when you know the result of a change and do not need a new request.

If a patch arrives while a load is in progress, the query also applies it to the next response, because that response can be older than the patch. Thus, a patch can run on data that already contains its change. Obey these rules:

- Do not change the input. Return a new object.
- Make the patch safe to apply two times. Set a value, or remove an item by ID. Before you add an item, make sure that its ID is not in the list.
- Return the same object when there is no change. The query then does not emit.

**Declare the mutation stores before the query.** `patch$` is read immediately when the class creates its fields. `refetchOn` is a function that runs later, so it does not have this limit.

### One query for each ID

Use `keyedMemo` to create one query for each key. It calls the function one time for each different set of arguments, and then returns the same result. The arguments must be strings, numbers, or booleans. The function must not return `undefined`. `keyedMemo` compares arguments as text, so `1` and `'1'` are the same key.

A mutation success includes the arguments of the mutation. Use them to update only the correct query:

```ts
// document.service.ts
import { DestroyRef, inject, Injectable } from '@angular/core';
import { keyedMemo, rxAction, rxMutationStore, rxQuery } from 'ng-declare';
import { filter, map } from 'rxjs';
import { DocumentApi, DocumentItem } from './document-api';

@Injectable({ providedIn: 'root' })
export class DocumentService {
  private readonly api = inject(DocumentApi);
  private readonly destroyRef = inject(DestroyRef);

  private readonly renameMutation = rxMutationStore(
    (folderId: string, documentId: string, name: string) =>
      this.api.rename$(folderId, documentId, name),
  );

  readonly documents = keyedMemo((folderId: string) =>
    rxQuery({
      $: this.api.getDocuments$(folderId),
      patch$: this.renameMutation.success$.pipe(
        filter(({ args: [changedFolderId] }) => changedFolderId === folderId),
        map(({ args: [, documentId, name] }) => (documents: DocumentItem[]) =>
          documents.map((doc) => (doc.id === documentId ? { ...doc, name } : doc)),
        ),
      ),
    }),
  );

  // Each document has its own action, so each row can show its own state.
  // keyedMemo calls this function later, outside the injection context, so cleanup is necessary.
  readonly renameDocument = keyedMemo((folderId: string, documentId: string) =>
    rxAction((name: string) => this.renameMutation.getMutation(folderId, documentId, name).$, {
      cleanup: this.destroyRef,
    }),
  );
}
```

In a component, call the function in a `computed`. When the input changes, the component uses the new query and releases the old one:

```ts
// document-list.component.ts
import { ChangeDetectionStrategy, Component, computed, inject, input } from '@angular/core';
import { DocumentService } from './document.service';

@Component({
  selector: 'app-document-list',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    @for (doc of documents().data; track doc.id) {
      <p>{{ doc.name }}</p>
    }
  `,
})
export class DocumentListComponent {
  private readonly service = inject(DocumentService);
  readonly folderId = input.required<string>();
  protected readonly documents = computed(() => this.service.documents(this.folderId()).loadable());
}
```

`keyedMemo` keeps each query object until the service is destroyed. The data of an unused query is still released after 5 seconds.

## Change data: `rxMutationStore`

```ts
rxMutationStore(factory, options?)
```

| Member | Description |
| --- | --- |
| `getMutation(...args)` | Returns `{ $, loadable$ }` for one mutation. The work starts when you subscribe. |
| `success$` | Emits `{ data, args }` after each success of any mutation from this store. |

`$` and `loadable$` share one execution. A failure does not emit on `success$`.

`getMutation` alone does not send a request. Usually, an `rxAction` subscribes to it, as in the quick start.

### Synchronize browser tabs

Set `broadcastKey` to send each success to the other tabs and windows of the same origin. Queries that use `success$` then update in all of them.

```ts
// note-mutations.ts
import { rxMutationStore } from 'ng-declare';
import { Observable } from 'rxjs';

export function deleteNoteStore(delete$: (id: string) => Observable<void>) {
  return rxMutationStore(delete$, { broadcastKey: 'delete-note' });
}
```

- The result and the arguments must be compatible with the structured clone algorithm. Functions are not compatible.
- Use a different key for each store.
- The store does not close its channel. Create it in a root service, not in a component.

## Start work from the UI: `rxAction`

```ts
rxAction(work, { cleanup? })
```

| Member | Description |
| --- | --- |
| `trigger(payload)` | Starts the work and returns an observable of its result. |
| `signal` | A `Signal<Loadable<T>>` with the state of the action. |

- `trigger` starts the work even if you do not subscribe to its result. If you subscribe, the work does not start a second time.
- Actions run one after the other. A second `trigger` waits for the first to end.
- The action uses only the first value of the work. If the work completes without a value, `loading` becomes `false`, `error` is cleared, and `data` does not change.
- An error does not stop later actions.
- When its `DestroyRef` is destroyed, the action cancels the current work, discards the work that waits, and completes the result observables.

By default, an action has the lifetime of the class that creates it. Create the action in a root service if a save must continue after the component closes. Create it in the component if the save must stop.

Set `cleanup` to a `DestroyRef` in these conditions:

- You call `rxAction` outside an injection context, for example in a function that you give to `keyedMemo`. Without `cleanup`, Angular throws an error.
- You want a different lifetime.

Use `signal` to show state. Subscribe to `trigger` when one caller must react to its own result. In this example, `AlertService` is a service of your application that shows a short message, for example with the Angular Material `MatSnackBar`:

```ts
// banner-form.component.ts
import { ChangeDetectionStrategy, Component, inject, output } from '@angular/core';
import { AlertService } from './alert.service';
import { BannerService } from './banner.service';

@Component({
  selector: 'app-banner-form',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <input #message />
    <button type="button" [disabled]="creation().loading" (click)="save(message.value)">Save</button>
  `,
})
export class BannerFormComponent {
  private readonly service = inject(BannerService);
  private readonly alerts = inject(AlertService);
  readonly saved = output<void>();
  protected readonly creation = this.service.createBanner.signal;

  protected save(message: string): void {
    this.service.createBanner.trigger({ message, isActive: true }).subscribe({
      next: () => this.saved.emit(),
      error: () => this.alerts.error('The banner was not saved.'),
    });
  }
}
```

If you subscribe, include an `error` function. Without it, RxJS reports the failure as an unhandled error.

## Derive data: `rxLoadable`

`rxLoadable` converts an `Observable<Loadable<T>>` to the same four forms that `rxQuery` returns. Use it with `mapLoadableData` to derive a value from a query and keep its loading and error states:

```ts
// active-banner.service.ts
import { inject, Injectable } from '@angular/core';
import { mapLoadableData, rxLoadable } from 'ng-declare';
import { BannerService } from './banner.service';

@Injectable({ providedIn: 'root' })
export class ActiveBannerService {
  readonly activeBanner = rxLoadable(
    inject(BannerService).banners.loadable$.pipe(
      // Use null for "no value". undefined means "not loaded".
      mapLoadableData((banners) => banners.find((banner) => banner.isActive) ?? null),
    ),
  );
}
```

This does not send a second request, because it uses the shared query. If you need the value only in one component, a `computed` is simpler.

## Share an observable: `rxShared`

`rxShared` is for a source that has no loading state, such as a browser event. It returns the observable `$` and the signal `s`. All users share one subscription, and it closes when the last user leaves.

```ts
// window-width.ts
import { rxShared } from 'ng-declare';
import { fromEvent, map, startWith } from 'rxjs';

export const windowWidth = rxShared(
  fromEvent(window, 'resize').pipe(
    startWith(null),
    map(() => window.innerWidth),
  ),
  0, // optional: the value of `s` while the source is not in use
);
```

Without the second argument, the type of `s` includes `undefined`.

## Work with loadables

| Function | Input | Result |
| --- | --- | --- |
| `loadable(mapError?)` | RxJS operator on `Observable<T>` | `Observable<Loadable<T>>` |
| `deLoadable$(loadable$)` | `Observable<Loadable<T>>` | `Observable<T>` that throws on an error state |
| `mapLoadableData(mapper)` | RxJS operator on `Observable<Loadable<T>>` | Maps `data`. It does not map the same object again. |
| `mapLoadableDataFn(value, mapper)` | One `Loadable<T>` | Maps `data` |
| `toDataLoadable(data)` | A value | A loaded `Loadable` |
| `combineLoadables(record)` | A record of `Loadable` values | One `Loadable` |
| `combineLoadables$(record)` | A record of observables, with or without `Loadable` values | `Observable<Loadable>` |

Use `combineLoadables` in a `computed` when a view needs more than one query:

```ts
// library.service.ts
import { computed, inject, Injectable } from '@angular/core';
import { combineLoadables } from 'ng-declare';
import { BannerService } from './banner.service';
import { CategoryService } from './category.service';

@Injectable({ providedIn: 'root' })
export class LibraryService {
  private readonly banners = inject(BannerService);
  private readonly categories = inject(CategoryService);

  // data: { banners: Banner[]; categories: Category[] } | undefined
  readonly page = computed(() =>
    combineLoadables({
      banners: this.banners.banners.loadable(),
      categories: this.categories.categories.loadable(),
    }),
  );

  readonly isSaving = computed(
    () =>
      combineLoadables({
        creation: this.banners.createBanner.signal(),
        deletion: this.banners.deleteBanner.signal(),
      }).loading,
  );
}
```

- `loading` is `true` while any input loads.
- `data` is `undefined` until all inputs have data.
- `error` is an object with the error of each failed input, for example `error.categories`. It is `undefined` if there are no errors.

## Convert an observable to a signal: `toSignalRefCounted`

The Angular `toSignal` stays subscribed until its context is destroyed. In a root service, that is the full session. `toSignalRefCounted` subscribes only while a template, an `effect`, or a watched `computed` uses the signal.

`rxQuery`, `rxLoadable`, and `rxShared` already use it. Call it directly only when you need a signal and no shared observable.

```ts
// clock.ts
import { toSignalRefCounted } from 'ng-declare';
import { interval, map } from 'rxjs';

export const now = toSignalRefCounted(interval(1000).pipe(map(() => Date.now())), {
  initialValue: 0,
  keepAlive: 5000,
});
```

| Option | Description |
| --- | --- |
| `initialValue` | The value before the first emission and after the signal unsubscribes. The default is `undefined`. |
| `keepAlive` | How long to stay subscribed after the last user leaves, in milliseconds. By default, the signal unsubscribes immediately after the current work. |
| `equal` | The equality function of the signal. |
| `injector` | Also unsubscribes when this injector is destroyed. |
| `rejectErrors` | Throws source errors asynchronously. The default is `true`. Set it to `false` to ignore them. |

You can call it outside an injection context.

### Dependency on Angular internals

Angular has no public API that tells when a signal is in use. This library reads a private field of the signal graph, and does a check of that field one time at runtime. If a new Angular version changes the field, the library writes a warning to the console and subscribes immediately instead, like `toSignal`. In that condition, these functions need an injection context, and unused queries do not release their data until that context is destroyed.

Test this after each Angular update:

```ts
// angular-support.spec.ts
import { isLiveConsumerHooksSupported } from 'ng-declare';
import { expect, it } from 'vitest';

it('supports this Angular version', () => {
  expect(isLiveConsumerHooksSupported()).toBe(true);
});
```

The package also exports the parts of this mechanism: `installLiveConsumerHooks`, `liveConsumerHooksProbe`, `alwaysActiveProbe`, `defaultRefCountProbe`, and `resetLiveConsumerHooksSupport`. Most applications do not need them.

## Development

```sh
npm install
npm test            # run all tests one time
npm run test:watch  # run the tests again after each change
```
