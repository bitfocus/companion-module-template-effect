import { Duration, Effect, Fiber, Schedule, type Scope, Stream } from 'effect'

export interface Message {
	readonly message: string
}
export const warn = ({ message }: Message) => Effect.logWarning(message)

const retry = Schedule.min([Schedule.exponential(Duration.seconds(1)), Schedule.spaced(Duration.seconds(30))])

/** Shows each value of a stream. After a failure it clears what was shown, and starts the stream again later. */
export const keepFollowing = <A, E extends Message, R, R2>(
	source: Stream.Stream<A, E, R>,
	show: (value: A) => Effect.Effect<void, never, R2>,
	clear: Effect.Effect<void>,
) =>
	source.pipe(
		Stream.runForEach(show),
		Effect.tapError((error) => Effect.andThen(warn(error), clear)),
		Effect.retry(retry),
		Effect.ignore,
		Effect.catchDefect((defect) =>
			Effect.andThen(Effect.logError('This stopped because of a bug in the module.', defect), clear),
		),
		Effect.scoped,
		Effect.interruptible,
	)

// Stopping can include a last message to the remote, and nobody has to wait for that.
export const stopFollowing = (fiber: Fiber.Fiber<void> | undefined, lifetime: Scope.Scope) =>
	fiber ? Effect.asVoid(Effect.forkIn(Fiber.interrupt(fiber), lifetime, { startImmediately: true })) : Effect.void
