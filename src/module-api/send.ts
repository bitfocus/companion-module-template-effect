import { Clock, Context, Duration, Effect, Option, Queue, Stream } from 'effect'

/**
 * Decides when collected changes go to Companion. Every element it lets through sends whatever has
 * changed since the last time, so a strategy can skip elements without losing a value.
 */
export type SendStrategy<Change extends object = object> = (changes: Stream.Stream<Change>) => Stream.Stream<unknown>

const immediately = <Change>(changes: Stream.Stream<Change>): Stream.Stream<Change> => changes

/** The first change at once, then at most one send per interval. */
const every =
	(interval: Duration.Duration) =>
	<Change>(changes: Stream.Stream<Change>): Stream.Stream<Change> =>
		changes.pipe(
			Stream.buffer({ capacity: 1, strategy: 'sliding' }),
			Stream.flatMap((change) =>
				Stream.concat(Stream.make(change), Stream.fromEffectDrain(Effect.sleep(interval))),
			),
		)

/** Waits until nothing has changed for a while. Sends anyway after `atMost`, or a busy value would never arrive. */
const whenQuiet =
	(quiet: Duration.Duration, { atMost = Duration.seconds(1) }: { readonly atMost?: Duration.Duration } = {}) =>
	<Change>(changes: Stream.Stream<Change>): Stream.Stream<Change> =>
		Stream.unwrap(
			Effect.gen(function* () {
				const queue = yield* Stream.toQueue(changes, { capacity: 1, strategy: 'sliding' })
				const settle = Effect.gen(function* () {
					let latest = yield* Queue.take(queue)
					const deadline = (yield* Clock.currentTimeMillis) + Duration.toMillis(atMost)
					while (true) {
						const left = Duration.millis(Math.max(0, deadline - (yield* Clock.currentTimeMillis)))
						const next = yield* Queue.take(queue).pipe(Effect.timeoutOption(Duration.min(quiet, left)))
						if (Option.isNone(next)) {
							return latest
						}
						latest = next.value
					}
				})
				return Stream.fromEffectRepeat(settle)
			}),
		)

export const Send = { immediately, every, whenQuiet }

/** Used by domains that do not choose a strategy themselves. Set it with `send` in Module.define. */
export const DefaultSend = Context.Reference<SendStrategy>('companion/DefaultSend', {
	defaultValue: () => every(Duration.millis(50)),
})
