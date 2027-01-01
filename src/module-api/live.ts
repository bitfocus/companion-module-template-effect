import { Effect, Option, Stream } from 'effect'

interface Source<A, E, R, E2, R2> {
	/** Fetches the current value. */
	readonly initial: Effect.Effect<NoInfer<A>, E, R>
	/** Later values, without a current one of their own. Filter it down to the value you follow. */
	readonly updates: Stream.Stream<A, E2, R2>
}

/**
 * Follows a value that is fetched from one place and updated from another. It listens before it fetches, so
 * nothing is missed in between. An update that arrives during the fetch is newer, so the fetched value is dropped.
 */
const from = <A, E = never, R = never, E2 = never, R2 = never>({ initial, updates }: Source<A, E, R, E2, R2>) =>
	Stream.unwrap(
		Effect.gen(function* () {
			let updated = false
			const arrivals = updates.pipe(
				Stream.tap(() =>
					Effect.sync(() => {
						updated = true
					}),
				),
			)
			const queue = yield* Stream.toQueue(arrivals, { capacity: 256 })
			// Let it start listening before the fetch begins.
			yield* Effect.yieldNow
			const first = initial.pipe(
				Effect.asSome,
				// Without an update there is nothing to show, so a failed fetch has to be tried again.
				Effect.catch((error) => (updated ? Effect.succeedNone : Effect.fail(error))),
				Effect.map(Option.filter(() => !updated)),
			)
			return Stream.merge(
				Stream.fromQueue(queue),
				Stream.fromEffect(first).pipe(Stream.flatMap((value) => Stream.fromIterable(Option.toArray(value)))),
			)
		}),
	)

export const Live = { from }
