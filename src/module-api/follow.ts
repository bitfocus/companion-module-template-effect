import type { CompanionFeedbackInfo } from '@companion-module/base'
import { Duration, Effect, Equal, Fiber, Predicate, Schedule, type Schema, type Scope, Stream } from 'effect'
import { Json } from './json.ts'

interface Message {
	readonly message: string
}

// What the buttons of a domain need from it.
export interface ButtonHost {
	readonly lifetime: Scope.Scope
	// Asks Companion to read one button again, after the variables that changed with it.
	readonly check: (buttonId: string) => Effect.Effect<void>
}

// One feedback on one button, with the options that somebody chose for it.
interface Button<Output> {
	readonly options: unknown
	latest: Output
	answered: boolean
	fiber?: Fiber.Fiber<void>
}

const retry = Schedule.min([Schedule.exponential(Duration.seconds(1)), Schedule.spaced(Duration.seconds(30))])

/**
 * Companion asks for the state of a button, and a stream tells it. Each button gets its own stream, which
 * starts when Companion first asks and stops when the button is removed or the domain closes.
 */
export function follow<Input, Result, Output, E extends Message, R>(
	{ lifetime, check }: ButtonHost,
	endpoint: string,
	control: {
		readonly options: Schema.Decoder<Input>
		readonly source: (input: Input, event: CompanionFeedbackInfo) => Stream.Stream<Result, E, R>
		// Shown until the first value arrives.
		readonly fallback: Output
		readonly encode: (result: Result) => Effect.Effect<Output, Schema.SchemaError>
	},
) {
	const { source, fallback, encode } = control
	const decode = Json.decode(control.options)
	const buttons = new Map<string, Button<Output>>()
	const warn = ({ message }: Message) => Effect.logWarning(message)

	const listen = (input: Input, event: CompanionFeedbackInfo, button: Button<Output>) => {
		const show = (output: Output) =>
			Effect.suspend(() => {
				if (Equal.equals(button.latest, output)) {
					return Effect.void
				}
				button.latest = output
				return button.answered ? check(event.id) : Effect.void
			})
		return Stream.suspend(() => source(input, event)).pipe(
			Stream.runForEach((result) =>
				Effect.matchEffect(encode(result), { onFailure: warn, onSuccess: (output) => show(output) }),
			),
			Effect.tapError((error) => Effect.andThen(warn(error), show(fallback))),
			Effect.retry(retry),
			Effect.ignore,
			Effect.catchDefect((defect) =>
				Effect.andThen(Effect.logError('This stopped because of a bug in the module.', defect), show(fallback)),
			),
			Effect.scoped,
			Effect.interruptible,
		)
	}
	// Stopping can include a last message to the remote, and nobody has to wait for that.
	const stop = (button: Button<Output> | undefined) =>
		button?.fiber
			? Effect.asVoid(Effect.forkIn(Fiber.interrupt(button.fiber), lifetime, { startImmediately: true }))
			: Effect.void

	const callback = (event: CompanionFeedbackInfo) =>
		Effect.suspend(() => {
			if (Predicate.isTagged(lifetime.state, 'Closed')) {
				return Effect.succeed(fallback)
			}
			const previous = buttons.get(event.id)
			if (previous && Equal.equals(previous.options, event.options)) {
				return Effect.succeed(previous.latest)
			}
			const button: Button<Output> = { options: event.options, latest: fallback, answered: false }
			buttons.set(event.id, button)
			return decode(event.options).pipe(
				Effect.flatMap((input) =>
					Effect.forkIn(listen(input, event, button), lifetime, { startImmediately: true }),
				),
				Effect.match({
					onFailure: (error) => error,
					onSuccess: (fiber) => {
						button.fiber = fiber
					},
				}),
				Effect.flatMap((error) => (error ? warn(error) : Effect.void)),
				// The new stream starts first, so a subscription they share stays open.
				Effect.andThen(stop(previous)),
				Effect.map(() => {
					button.answered = true
					return button.latest
				}),
			)
		}).pipe(Effect.uninterruptible, Effect.annotateLogs({ endpoint }))

	const unsubscribe = ({ id }: CompanionFeedbackInfo) =>
		Effect.suspend(() => {
			const button = buttons.get(id)
			buttons.delete(id)
			return stop(button)
		})
	return { callback, unsubscribe }
}
