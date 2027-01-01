import { Effect, Equal, Option, Queue, Stream } from 'effect'

// Tells only those who follow a key that it changed. What it changed to is read afterwards, so a slow
// follower skips values that are already out of date and always ends up with the latest.
export function makeListeners<Key>() {
	const listeners = new Map<Key, Set<Queue.Queue<void>>>()
	return {
		/** Emits once to begin with, and then after each change. */
		follow: (keys: readonly Key[]): Stream.Stream<void> =>
			Stream.unwrap(
				Effect.gen(function* () {
					const queue = yield* Effect.acquireRelease(Queue.sliding<void>(1), Queue.shutdown)
					yield* Effect.acquireRelease(
						Effect.sync(() => {
							for (const key of keys) {
								const followers = listeners.get(key) ?? new Set()
								listeners.set(key, followers.add(queue))
							}
						}),
						() =>
							Effect.sync(() => {
								for (const key of keys) {
									const followers = listeners.get(key)
									followers?.delete(queue)
									if (!followers?.size) {
										listeners.delete(key)
									}
								}
							}),
					)
					Queue.offerUnsafe(queue, undefined)
					return Stream.fromQueue(queue)
				}),
			),
		notify: (key: Key) => {
			for (const queue of listeners.get(key) ?? []) {
				Queue.offerUnsafe(queue, undefined)
			}
		},
	}
}

/** State with many keys, such as the source on each output. A change reaches only those who follow that key. */
export interface LiveMap<Key, Value> {
	readonly get: (key: Key) => Effect.Effect<Option.Option<Value>>
	/** Follows one value, starting with the current one. */
	readonly follow: (key: Key) => Stream.Stream<Option.Option<Value>>
	/** Everything that is known now. */
	readonly all: Effect.Effect<ReadonlyMap<Key, Value>>
	/** Follows everything, starting with what is known now. */
	readonly changes: Stream.Stream<ReadonlyMap<Key, Value>>
	/** Sets these values together. `undefined` removes one. */
	readonly set: (entries: Iterable<readonly [Key, Value | undefined]>) => Effect.Effect<void>
	readonly clear: Effect.Effect<void>
}

const make = <Key, Value>(): Effect.Effect<LiveMap<Key, Value>> =>
	Effect.sync(() => {
		const values = new Map<Key, Value>()
		const one = makeListeners<Key>()
		const every = makeListeners<'every'>()
		const read = (key: Key) => Option.fromUndefinedOr(values.get(key))
		const set = (entries: Iterable<readonly [Key, Value | undefined]>) =>
			Effect.sync(() => {
				const changed: Key[] = []
				for (const [key, value] of entries) {
					if (Equal.equals(values.get(key), value)) {
						continue
					}
					if (value === undefined) {
						values.delete(key)
					} else {
						values.set(key, value)
					}
					changed.push(key)
				}
				// Nobody sees half of it.
				changed.forEach(one.notify)
				if (changed.length) {
					every.notify('every')
				}
			})
		return {
			get: (key) => Effect.sync(() => read(key)),
			follow: (key) =>
				one.follow([key]).pipe(
					Stream.map(() => read(key)),
					Stream.changes,
				),
			all: Effect.sync(() => new Map(values)),
			changes: every.follow(['every']).pipe(Stream.map(() => new Map(values))),
			set,
			clear: Effect.suspend(() => set([...values.keys()].map((key) => [key, undefined] as const))),
		}
	})

export const LiveMap = { make }
