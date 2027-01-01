import type { CompanionFeedbackInfo } from '@companion-module/base'
import { Duration, Effect, Equal, Fiber, Predicate, Result, Schedule, type Schema, type Scope, Stream } from 'effect'
import type { DomainServices } from './domain.ts'
import { Json } from './json.ts'
import type { LiveForm } from './live-form.ts'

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
	readonly event: CompanionFeedbackInfo
	// The options as they fit the choices of this moment, or why they do not.
	chosen: ReturnType<LiveForm['read']>
	latest: Output
	answered: boolean
	fiber?: Fiber.Fiber<void>
}

const retry = Schedule.min([Schedule.exponential(Duration.seconds(1)), Schedule.spaced(Duration.seconds(30))])

/**
 * Companion asks for the state of a button, and a stream tells it. Each button gets its own stream, which
 * starts when Companion first asks and stops when the button is removed or the domain closes.
 */
export function follow<Input, Result, Output, E extends Message, R extends DomainServices>(
	{ lifetime, check }: ButtonHost,
	form: LiveForm,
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

	const showOn = (button: Button<Output>) => (output: Output) =>
		Effect.suspend(() => {
			if (Equal.equals(button.latest, output)) {
				return Effect.void
			}
			button.latest = output
			return button.answered ? check(button.event.id) : Effect.void
		})
	const listen = (input: Input, button: Button<Output>) => {
		const show = showOn(button)
		return Stream.suspend(() => source(input, button.event)).pipe(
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
	const stop = (fiber: Fiber.Fiber<void> | undefined) =>
		fiber ? Effect.asVoid(Effect.forkIn(Fiber.interrupt(fiber), lifetime, { startImmediately: true })) : Effect.void
	const start = (button: Button<Output>) =>
		Effect.fromResult(button.chosen).pipe(
			Effect.flatMap(decode),
			Effect.flatMap((input) => Effect.forkIn(listen(input, button), lifetime, { startImmediately: true })),
			Effect.matchEffect({
				onFailure: (error) => Effect.andThen(warn(error), showOn(button)(fallback)),
				onSuccess: (fiber) =>
					Effect.sync(() => {
						button.fiber = fiber
					}),
			}),
		)

	const callback = (event: CompanionFeedbackInfo) =>
		Effect.suspend(() => {
			if (Predicate.isTagged(lifetime.state, 'Closed')) {
				return Effect.succeed(fallback)
			}
			const previous = buttons.get(event.id)
			if (previous && Equal.equals(previous.event.options, event.options)) {
				return Effect.succeed(previous.latest)
			}
			const button: Button<Output> = {
				event,
				chosen: form.read(event.options),
				latest: fallback,
				answered: false,
			}
			buttons.set(event.id, button)
			return start(button).pipe(
				// The new stream starts first, so a subscription they share stays open.
				Effect.andThen(stop(previous?.fiber)),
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
			return stop(button?.fiber)
		})
	// A button whose choice disappears turns off, and continues when it comes back.
	const recheck = (button: Button<Output>) =>
		Effect.suspend(() => {
			const chosen = form.read(button.event.options)
			if (Equal.equals(button.chosen, chosen) || (Result.isFailure(button.chosen) && Result.isFailure(chosen))) {
				return Effect.void
			}
			button.chosen = chosen
			const { fiber } = button
			delete button.fiber
			return Effect.andThen(start(button), stop(fiber))
		}).pipe(Effect.uninterruptible, Effect.annotateLogs({ endpoint }))
	form.onChange(
		Effect.suspend(() =>
			// Without any choices, the whole control is taken away.
			form.isUsable() && !Predicate.isTagged(lifetime.state, 'Closed')
				? Effect.forEach([...buttons.values()], recheck, { discard: true })
				: Effect.void,
		),
	)
	return { callback, unsubscribe }
}
