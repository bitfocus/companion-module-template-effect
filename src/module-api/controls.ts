import type {
	CompanionActionEvent,
	CompanionFeedbackButtonStyleResult,
	CompanionFeedbackInfo,
	JsonObject,
} from '@companion-module/base'
import { Cause, Effect, Exit, Fiber, Predicate, Schema, type Scope, Stream } from 'effect'
import type { ActionContext, ActionDefinition, FeedbackDefinition } from './callbacks.ts'
import type { DomainServices } from './domain.ts'
import { type Form, actionFields, feedbackFields } from './fields.ts'
import { type ButtonHost, follow } from './follow.ts'
import { Json } from './json.ts'
import type { LiveForm } from './live-form.ts'
import { ModuleContext } from './module-context.ts'

type NoFields = Schema.Struct<{}>
const noFields: NoFields = Schema.Struct({})

interface Message {
	readonly message: string
}
// The event is missing when a test calls a control directly.
type Run<Input, Output, Event, E, R> = (input: Input, event?: Omit<Event, 'options'>) => Effect.Effect<Output, E, R>
type Follow<Input, Output, E, R> = (
	input: Input,
	event?: Omit<CompanionFeedbackInfo, 'options'>,
) => Stream.Stream<Output, E, R>

// What a control needs from the domain it is mounted in.
export interface Host extends ButtonHost {
	// Actions can use a session that opens later, through the module they belong to.
	readonly module: ModuleContext['Service']
	// The next action of the same button can use the variables, so they must be up to date by then.
	readonly sendChanges: Effect.Effect<void>
	readonly callbacks: Scope.Scope
}

interface Control<Id extends string> {
	readonly id: Id
}
// Drawn again when its choices change, while its callbacks stay the same.
export interface Installable<Definition> extends Control<string> {
	readonly form: Form
	install(host: Host, form: LiveForm): () => Definition
}
// Options can be left out when the control has none.
type Arguments<Input> = {} extends Input ? [options?: Input] : [options: Input]
type Encoded = Effect.Effect<JsonObject, Schema.SchemaError>

/** An action with the options that a preset runs it with. */
export interface ActionUse<Id extends string = string> {
	readonly kind: 'action'
	readonly control: Control<Id>
	readonly options: Encoded
}
/** A feedback with the options that a preset follows it with. */
export interface FeedbackUse<Id extends string = string> {
	readonly kind: 'feedback'
	readonly control: Control<Id>
	readonly options: Encoded
	readonly style: CompanionFeedbackButtonStyleResult
}

// Methods let a list hold controls with different inputs, while callers still see each one's own.
export interface Action<Id extends string, Input, E = Message, R = DomainServices | ActionContext>
	extends Control<Id>, Installable<ActionDefinition> {
	readonly id: Id
	run(input: Input, event?: Omit<CompanionActionEvent, 'options'>): Effect.Effect<void, E, R>
	/** Chooses the options, for a preset. */
	with(...options: Arguments<Input>): ActionUse<Id>
}
export interface Feedback<Id extends string, Input, E = Message, R = DomainServices>
	extends Control<Id>, Installable<FeedbackDefinition> {
	readonly id: Id
	when(input: Input, event?: Omit<CompanionFeedbackInfo, 'options'>): Stream.Stream<boolean, E, R>
	/** Chooses the options, for a preset. */
	with(...options: Arguments<Input>): FeedbackUse<Id>
}
export interface Value<Id extends string, Input, Result = unknown, E = Message, R = DomainServices>
	extends Control<Id>, Installable<FeedbackDefinition> {
	readonly id: Id
	from(input: Input, event?: Omit<CompanionFeedbackInfo, 'options'>): Stream.Stream<Result, E, R>
}

// What an action does when it is pressed.
function pressed<Input, E extends Message, R>(
	{ module, lifetime, callbacks, sendChanges }: Host,
	form: LiveForm,
	id: string,
	options: Schema.Decoder<Input>,
	run: Run<Input, void, CompanionActionEvent, E, R>,
) {
	const decode = Json.decode(options)
	const stop = (message: string) => Effect.logWarning(message).pipe(Effect.annotateLogs({ endpoint: id }))
	return (event: CompanionActionEvent) =>
		Effect.suspend(() => {
			if (Predicate.isTagged(lifetime.state, 'Closed')) {
				return Effect.void
			}
			const action = Effect.fromResult(form.read(event.options)).pipe(
				Effect.flatMap(decode),
				Effect.flatMap((input) => run(input, event).pipe(Effect.ensuring(sendChanges))),
				Effect.provideService(ModuleContext, module),
				Effect.catch((error) => stop(error.message)),
			)
			// A callback belongs to both the SDK request and the mounted domain.
			return Effect.uninterruptibleMask((restore) =>
				Effect.forkIn(restore(action), callbacks, { startImmediately: true }).pipe(
					Effect.flatMap((fiber) =>
						restore(Fiber.await(fiber)).pipe(
							Effect.onInterrupt(() => Fiber.interrupt(fiber)),
							Effect.flatMap((exit) => {
								const retired =
									Exit.isFailure(exit) &&
									Cause.hasInterruptsOnly(exit.cause) &&
									Predicate.isTagged(callbacks.state, 'Closed')
								return retired
									? stop('The connection or module closed, so this stopped before it finished.')
									: exit
							}),
						),
					),
				),
			)
		})
}

const followed = <Input, Result, Output, E extends Message, R extends DomainServices>(
	host: Host,
	form: LiveForm,
	id: string,
	{
		source,
		...control
	}: Omit<Parameters<typeof follow<Input, Result, Output, E, R>>[3], 'source'> & {
		readonly source: Follow<Input, Result, E, R>
	},
) =>
	follow(host, form, id, {
		...control,
		source: (input, event) => source(input, event).pipe(Stream.provideService(ModuleContext, host.module)),
	})
const perButton = <Input, Output, E, R>(
	source: Stream.Stream<Output, E, R> | Follow<Input, Output, E, R>,
): Follow<Input, Output, E, R> => (Stream.isStream(source) ? () => source : source)

/** Something a button can do. */
export const Action = {
	make: <
		const Id extends string,
		S extends Form = NoFields,
		E extends Message = never,
		R extends DomainServices | ActionContext = never,
	>(
		id: Id,
		control: {
			readonly name: string
			readonly options?: S
			readonly run: Run<S['Type'], void, CompanionActionEvent, E, R>
		},
	): Action<Id, S['Type'], E, R> => {
		const { name, run, options = noFields } = control
		const encode = Json.object(options)
		return {
			id,
			run,
			form: options,
			with: (input = {}) => ({ kind: 'action', control: { id }, options: encode(input) }),
			install: (host, form) => {
				const callback = pressed(host, form, id, options, run)
				return () => ({ name, options: actionFields(options, form.choices), callback })
			},
		}
	},
}

export const Feedback = {
	/**
	 * Changes the look of a button while `when` is true. It is false until the first value arrives.
	 * With options, `when` starts a stream for each button. It stops when the button is removed.
	 */
	make: <
		const Id extends string,
		S extends Form = NoFields,
		E extends Message = never,
		R extends DomainServices = never,
	>(
		id: Id,
		control: {
			readonly name: string
			readonly options?: S
			readonly style: CompanionFeedbackButtonStyleResult
			readonly when: Stream.Stream<boolean, E, R> | Follow<S['Type'], boolean, E, R>
		},
	): Feedback<Id, S['Type'], E, R> => {
		const { name, style, options = noFields } = control
		const when = perButton(control.when)
		const encode = Json.object(options)
		return {
			id,
			when,
			form: options,
			with: (input = {}) => ({ kind: 'feedback', control: { id }, options: encode(input), style }),
			install: (host, form) => {
				const buttons = followed(host, form, id, {
					options,
					source: when,
					fallback: false,
					encode: Effect.succeed,
				})
				return () => ({
					type: 'boolean',
					name,
					options: feedbackFields(options, form.choices),
					defaultStyle: style,
					...buttons,
				})
			},
		}
	},
}

export const Value = {
	/** Gives a button a value to work with. It is null until the first one arrives. */
	make: <
		const Id extends string,
		Result,
		S extends Form = NoFields,
		E extends Message = never,
		R extends DomainServices = never,
	>(
		id: Id,
		control: {
			readonly name: string
			readonly options?: S
			readonly result: Schema.Codec<Result, unknown>
			readonly from: Stream.Stream<Result, E, R> | Follow<S['Type'], Result, E, R>
		},
	): Value<Id, S['Type'], Result, E, R> => {
		const { name, result, options = noFields } = control
		const from = perButton(control.from)
		return {
			id,
			from,
			form: options,
			install: (host, form) => {
				const buttons = followed(host, form, id, {
					options,
					source: from,
					fallback: null,
					encode: Json.encode(result),
				})
				return () => ({ type: 'value', name, options: feedbackFields(options, form.choices), ...buttons })
			},
		}
	},
}

type OneOrMore<T> = T | readonly T[]
interface PresetOptions<A extends string, F extends string> {
	readonly name: string
	readonly text: string
	/** Presets with the same group are listed together, under this name. */
	readonly group?: string
	readonly press?: OneOrMore<ActionUse<A>>
	readonly release?: OneOrMore<ActionUse<A>>
	/** For a rotary encoder. */
	readonly rotateLeft?: OneOrMore<ActionUse<A>>
	readonly rotateRight?: OneOrMore<ActionUse<A>>
	/** Changes the look of the button. When several are true, the last one wins. */
	readonly when?: OneOrMore<FeedbackUse<F>>
}
/** A ready-made button. `A` and `F` are the IDs of the actions and feedbacks it uses. */
export interface Preset<A extends string = string, F extends string = string> extends PresetOptions<A, F> {
	readonly id: string
}
export const Preset = {
	make: <A extends string = never, F extends string = never>(
		id: string,
		options: PresetOptions<A, F>,
	): Preset<A, F> => ({ ...options, id }),
}
