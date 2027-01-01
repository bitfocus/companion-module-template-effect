import type {
	CompanionActionEvent,
	CompanionFeedbackInfo,
	CompanionPresetDefinitions,
	CompanionFeedbackButtonStyleResult,
	JsonObject,
} from '@companion-module/base'
import { Array, Cause, Effect, Exit, Fiber, Option, Predicate, Record, Schema, type Scope, Stream } from 'effect'
import type { ModuleStatus } from './module-status.ts'
import { type Form, actionFields, feedbackFields } from './fields.ts'
import type { ActionContext, ActionDefinition, FeedbackDefinition } from './callbacks.ts'
import {
	CallbackScope,
	DomainRegistry,
	type Definitions,
	type Dynamic,
	type Installed,
	type Reaction,
} from './domain-registry.ts'
import {
	CreatedVariables,
	variables as makeVariables,
	withLabel,
	type VariableSchema,
	type Variables,
} from './domain-variables.ts'
import { type ButtonHost, follow } from './follow.ts'
import { Json } from './json.ts'
import { ModuleApi } from './module-api.ts'
import { ModuleContext } from './module-context.ts'

type NoFields = Schema.Struct<{}>
const noFields: NoFields = Schema.Struct({})
const presetColors = { text: 0xffffff, background: 0x142338 } as const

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
interface Host extends ButtonHost {
	// Actions can use a session that opens later, through the module they belong to.
	readonly module: ModuleContext['Service']
	// The next action of the same button can use the variables, so they must be up to date by then.
	readonly sendChanges: Effect.Effect<void>
	readonly callbacks: Scope.Scope
}

// Methods let a record hold controls with different inputs, while callers still see each one's own.
interface Control<Input> {
	encodeOptions(input: Input): Effect.Effect<JsonObject, Schema.SchemaError>
}
export interface Action<Input, E = Message, R = DomainServices | ActionContext> extends Control<Input> {
	run(input: Input, event?: Omit<CompanionActionEvent, 'options'>): Effect.Effect<void, E, R>
	install(host: Host, id: string): ActionDefinition
}
export interface Feedback<Input, E = Message, R = DomainServices> extends Control<Input> {
	readonly style: CompanionFeedbackButtonStyleResult
	when(input: Input, event?: Omit<CompanionFeedbackInfo, 'options'>): Stream.Stream<boolean, E, R>
	install(host: Host, id: string): FeedbackDefinition
}
export interface Value<Input, Result = unknown, E = Message, R = DomainServices> extends Control<Input> {
	from(input: Input, event?: Omit<CompanionFeedbackInfo, 'options'>): Stream.Stream<Result, E, R>
	install(host: Host, id: string): FeedbackDefinition
}

function callback<Input, Result, Output, Event extends { options: unknown }, E extends Message, R>(
	{ module, lifetime, callbacks }: Host,
	id: string,
	control: {
		readonly options: Schema.Decoder<Input>
		readonly run: Run<Input, Result, Event, E, R>
		readonly fallback: Output
		readonly encode: (result: Result) => Effect.Effect<Output, Schema.SchemaError>
	},
) {
	const decode = Json.decode(control.options)
	const stop = (message: string) =>
		Effect.logWarning(message).pipe(Effect.annotateLogs({ endpoint: id }), Effect.as(control.fallback))
	return (event: Event) =>
		Effect.suspend(() => {
			if (Predicate.isTagged(lifetime.state, 'Closed')) {
				return Effect.succeed(control.fallback)
			}
			const run = decode(event.options).pipe(
				Effect.flatMap((input) => control.run(input, event)),
				Effect.provideService(ModuleContext, module),
				Effect.flatMap(control.encode),
				Effect.catch((error) => stop(error.message)),
			)
			// A callback belongs to both the SDK request and the mounted domain.
			return Effect.uninterruptibleMask((restore) =>
				Effect.forkIn(restore(run), callbacks, { startImmediately: true }).pipe(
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

/** Something a button can do. */
export function action<
	S extends Form = NoFields,
	E extends Message = never,
	R extends DomainServices | ActionContext = never,
>(control: {
	readonly name: string
	readonly options?: S
	readonly run: Run<S['Type'], void, CompanionActionEvent, E, R>
}): Action<S['Type'], E, R> {
	const { name, run, options = noFields } = control
	return {
		run,
		encodeOptions: Json.object(options),
		install: (host, id) => ({
			name,
			options: actionFields(options),
			callback: callback(host, id, {
				options,
				run: (input, event) => run(input, event).pipe(Effect.ensuring(host.sendChanges)),
				fallback: undefined,
				encode: Effect.succeed,
			}),
		}),
	}
}

const followed = <Input, Result, Output, E extends Message, R>(
	host: Host,
	id: string,
	{
		source,
		...control
	}: Omit<Parameters<typeof follow<Input, Result, Output, E, R>>[2], 'source'> & {
		readonly source: Follow<Input, Result, E, R>
	},
) =>
	follow(host, id, {
		...control,
		source: (input, event) => source(input, event).pipe(Stream.provideService(ModuleContext, host.module)),
	})
const perButton = <Input, Output, E, R>(
	source: Stream.Stream<Output, E, R> | Follow<Input, Output, E, R>,
): Follow<Input, Output, E, R> => (Stream.isStream(source) ? () => source : source)

/**
 * Changes the look of a button while `when` is true. It is false until the first value arrives.
 * With options, `when` starts a stream for each button. It stops when the button is removed.
 */
export function feedback<
	S extends Form = NoFields,
	E extends Message = never,
	R extends DomainServices = never,
>(control: {
	readonly name: string
	readonly options?: S
	readonly style: CompanionFeedbackButtonStyleResult
	readonly when: Stream.Stream<boolean, E, R> | Follow<S['Type'], boolean, E, R>
}): Feedback<S['Type'], E, R> {
	const { name, style, options = noFields } = control
	const when = perButton(control.when)
	return {
		style,
		when,
		encodeOptions: Json.object(options),
		install: (host, id) => ({
			type: 'boolean',
			name,
			options: feedbackFields(options),
			defaultStyle: style,
			...followed(host, id, { options, source: when, fallback: false, encode: Effect.succeed }),
		}),
	}
}

/** Gives a button a value to work with. It is null until the first one arrives. */
export function value<
	Result,
	S extends Form = NoFields,
	E extends Message = never,
	R extends DomainServices = never,
>(control: {
	readonly name: string
	readonly options?: S
	readonly result: Schema.Codec<Result, unknown>
	readonly from: Stream.Stream<Result, E, R> | Follow<S['Type'], Result, E, R>
}): Value<S['Type'], Result, E, R> {
	const { name, result, options = noFields } = control
	const from = perButton(control.from)
	return {
		from,
		encodeOptions: Json.object(options),
		install: (host, id) => ({
			type: 'value',
			name,
			options: feedbackFields(options),
			...followed(host, id, { options, source: from, fallback: null, encode: Json.encode(result) }),
		}),
	}
}

type Actions = Record<string, Action<unknown>>
type Feedbacks = Record<string, Feedback<unknown> | Value<unknown>>
// Options can be left out when the control has none.
type Choice<Id, Input> = {} extends Input ? { id: Id; options?: Input } : { id: Id; options: Input }
type Selection<T, Kind> = {
	[K in keyof T & string]: T[K] extends Kind ? (T[K] extends Control<infer Input> ? Choice<K, Input> : never) : never
}[keyof T & string]
type OneOrMore<T> = T | readonly T[]
interface PresetOf<Press, When> {
	readonly name: string
	readonly text: string
	/** Presets with the same group are listed together, under this name. */
	readonly group?: string
	readonly press?: OneOrMore<Press>
	readonly release?: OneOrMore<Press>
	/** For a rotary encoder. */
	readonly rotateLeft?: OneOrMore<Press>
	readonly rotateRight?: OneOrMore<Press>
	/** Changes the look of the button. When several are true, the last one wins. */
	readonly when?: OneOrMore<When>
}
type Preset<A, F> = PresetOf<Selection<A, Action<unknown>>, Selection<F, Feedback<unknown>>>

// The same without the names, for code that handles every domain alike.
interface AnyChoice {
	readonly id: string
	readonly options?: unknown
}
type AnyPreset = PresetOf<AnyChoice, AnyChoice>

// What every mounted domain can use without asking for it.
export type DomainServices = ModuleApi | ModuleStatus | ModuleContext | Scope.Scope

// Any domain, whatever its controls are.
interface DomainLike {
	readonly name: string
	readonly variables: object | undefined
	readonly install: Effect.Effect<Installed, never, ModuleApi | ModuleContext | Scope.Scope>
}
/** What a domain returns. Tests can use it directly, without Companion. */
export interface DomainValue<A, F, V, X = Reaction> extends DomainLike {
	readonly variables: V & (object | undefined)
	readonly actions: A
	readonly feedbacks: F
	readonly reactions: readonly X[]
}
/** A domain, or an Effect that returns one. */
export type Mountable<R> = DomainLike | Effect.Effect<DomainLike | Dynamic<R>, never, DomainServices | R>

interface Built<A, F, V, X, P = Preset<NoInfer<A>, NoInfer<F>>> {
	readonly name: string
	readonly variables?: V
	readonly actions?: A
	readonly feedbacks?: F
	readonly presets?: Record<string, P>
	readonly reactions?: readonly X[]
	readonly definitions?: Definitions
}

/**
 * Describes the controls of one topic. A domain that needs services or state is an Effect that returns this.
 */
export function domain<
	A extends Actions = {},
	F extends Feedbacks = {},
	V extends Variables<VariableSchema> | undefined = undefined,
	X extends Reaction = never,
>(controls: Built<A, F, V, X>): DomainValue<A, F, V, X>
export function domain({
	name,
	variables,
	reactions = [],
	definitions,
	presets = {},
	actions = {},
	feedbacks = {},
}: Built<Actions, Feedbacks, Variables<VariableSchema> | undefined, Reaction, AnyPreset>) {
	const install = Effect.gen(function* () {
		const lifetime = yield* Effect.scope
		const api = yield* ModuleApi
		// A domain without variables still has buttons to check.
		const outbox = variables ?? (yield* makeVariables(noFields))
		const host: Host = {
			module: yield* ModuleContext,
			sendChanges: outbox.flush,
			check: (buttonId) => outbox.check(buttonId),
			lifetime,
			callbacks: Option.getOrElse(yield* CallbackScope, () => lifetime),
		}
		const connect = outbox.connect({
			api,
			// An action can outlive its controls. The rebuilt ones own these variables now.
			isOpen: () => !Predicate.isTagged(lifetime.state, 'Closed'),
		})
		// The buttons were following the controls that these replace.
		const [first, ...rest] = Object.keys(feedbacks)
		const ask = first === undefined ? Effect.void : api.checkFeedbacks(first, ...rest)
		return {
			name,
			definitions,
			// Reactions start in order, so the last ones send all initial values together.
			reactions: [connect, ...reactions, outbox.flush, ask],
			actions: Record.map(actions, (control, id) => control.install(host, id)),
			feedbacks: Record.map(feedbacks, (control, id) => control.install(host, id)),
			variables: Record.map(variables?.schema.fields ?? {}, (field, id) => ({
				name: Schema.resolveAnnotations(field)?.title ?? id,
			})),
			presets: Effect.fn('Domain.presets')(function* (label: string) {
				const definitions: CompanionPresetDefinitions = {}
				const groups: Record<string, string[]> = {}
				const run = (choices: OneOrMore<AnyChoice> = []) =>
					Effect.forEach(Array.ensure(choices), ({ id, options = {} }) =>
						Effect.map(actions[id].encodeOptions(options), (encoded) => ({
							actionId: id,
							options: encoded,
						})),
					)
				for (const [id, { name: title, text, group = name, when = [], ...does }] of Object.entries(presets)) {
					const looks = yield* Effect.forEach(Array.ensure(when), ({ id, options = {} }) => {
						const control = feedbacks[id]
						return 'style' in control
							? Effect.map(control.encodeOptions(options), (encoded) => [
									{ feedbackId: id, options: encoded, style: control.style },
								])
							: Effect.succeed([])
					})
					definitions[id] = {
						type: 'simple',
						name: title,
						style: {
							text: withLabel(text, label),
							size: 'auto',
							color: presetColors.text,
							bgcolor: presetColors.background,
							show_topbar: false,
						},
						steps: [
							{
								down: yield* run(does.press),
								up: yield* run(does.release),
								// Companion treats a button that has these as an encoder.
								...(does.rotateLeft && { rotate_left: yield* run(does.rotateLeft) }),
								...(does.rotateRight && { rotate_right: yield* run(does.rotateRight) }),
							},
						],
						feedbacks: looks.flat(),
					}
					groups[group] = [...(groups[group] ?? []), id]
				}
				return { definitions, groups }
			}, Effect.orDie),
		}
	})
	return { name, reactions, install, actions, feedbacks, variables }
}

// Runs the Effect of a domain, and reports variables that it created without returning them.
const checked = Effect.fn('Domain.build')(function* <T extends DomainLike | Dynamic<unknown>, R>(
	source: Effect.Effect<T, never, R>,
) {
	const created = new Set<object>()
	const entry = yield* source.pipe(Effect.provideService(CreatedVariables, created))
	if ('install' in entry) {
		if (entry.variables) {
			created.delete(entry.variables)
		}
		if (created.size) {
			return yield* Effect.die(
				new Error(
					`Domain "${entry.name}" creates variables but does not return them, so nobody would see them.`,
				),
			)
		}
	}
	return entry
})

type Source<R> = DomainLike | Effect.Effect<DomainLike, never, DomainServices | R>
const install = <R>(source: Source<R>): Effect.Effect<Installed, never, DomainServices | R> =>
	Effect.flatMap(checked(Effect.isEffect(source) ? source : Effect.succeed(source)), (entry) => entry.install)
const isSource = <R>(next: Source<R> | readonly Source<R>[]): next is Source<R> =>
	Effect.isEffect(next) || 'install' in next

const installed = <R>(
	entry: DomainLike | Dynamic<R>,
): Effect.Effect<Installed | Dynamic<R>, never, ModuleApi | ModuleContext | Scope.Scope> =>
	'install' in entry ? entry.install : Effect.succeed(entry)
const mountable = <R>(source: Mountable<R>): Effect.Effect<Installed | Dynamic<R>, never, DomainServices | R> =>
	Effect.isEffect(source) ? Effect.flatMap(checked(source), installed) : source.install

// Inside Effect.all, TypeScript would infer an unused parameter as any and hide missing services.
// NoInfer would prevent that too, but then nothing could provide them.
export type Needs<R> = [R][R extends unknown ? 0 : never]

export const Domain = {
	mount: <R = never>(
		domains: readonly Mountable<R>[],
	): Effect.Effect<void, never, DomainServices | DomainRegistry | Needs<R>> =>
		DomainRegistry.use((registry) => registry.mount(domains.map(mountable))),
	/** Builds domains from the latest snapshot of a stream, such as a discovered list. */
	dynamic: <A, R = never>(
		changes: Stream.Stream<A, never, R>,
		build: (snapshot: A) => Source<R> | readonly Source<R>[] | undefined,
	): Effect.Effect<Dynamic<R>> =>
		Effect.succeed({
			changes: changes.pipe(
				Stream.changes,
				Stream.map((snapshot) =>
					Effect.suspend(() => {
						const next = build(snapshot) ?? []
						return Effect.forEach(isSource(next) ? [next] : next, install)
					}),
				),
			),
		}),
}
