import type {
	CompanionActionEvent,
	CompanionFeedbackInfo,
	CompanionPresetDefinitions,
	CompanionFeedbackButtonStyleResult,
	JsonObject,
} from '@companion-module/base'
import { Cause, Effect, Exit, Fiber, Option, Predicate, Record, Schema, type Scope, type Stream } from 'effect'
import type { ModuleStatus } from './module-status.ts'
import { type Form, actionFields, feedbackFields } from './fields.ts'
import type { ActionContext, ActionDefinition, FeedbackDefinition } from './callbacks.ts'
import {
	CallbackScope,
	DomainRegistry,
	dynamic,
	type Definitions,
	type Dynamic,
	type Installed,
	type Reaction,
} from './domain-registry.ts'
import { ModuleApi } from './module-api.ts'

type NoFields = Schema.Struct<{}>
const noFields: NoFields = Schema.Struct({})

interface Message {
	readonly message: string
}
type Services = Scope.Scope | ModuleApi | ModuleStatus
// The event is missing when a test calls a control directly.
type Run<Input, Output, Event, E, R> = (input: Input, event?: Omit<Event, 'options'>) => Effect.Effect<Output, E, R>

// What a control needs from the domain it is mounted in.
interface Host {
	readonly api: ModuleApi['Service']
	readonly lifetime: Scope.Scope
	readonly callbacks: Scope.Scope
}

// Methods let a record hold controls with different inputs, while callers still see each one's own.
interface Control<Input> {
	encodeOptions(api: ModuleApi['Service'], input: Input): Effect.Effect<JsonObject, Schema.SchemaError>
}
export interface Action<Input, E = Message, R = Services | ActionContext> extends Control<Input> {
	run(input: Input, event?: Omit<CompanionActionEvent, 'options'>): Effect.Effect<void, E, R>
	install(host: Host, id: string): ActionDefinition
}
export interface Feedback<Input, E = Message, R = Services> extends Control<Input> {
	readonly style: CompanionFeedbackButtonStyleResult
	when(input: Input, event?: Omit<CompanionFeedbackInfo, 'options'>): Effect.Effect<boolean, E, R>
	install(host: Host, id: string): FeedbackDefinition
}
export interface Value<Input, Result = unknown, E = Message, R = Services> extends Control<Input> {
	read(input: Input, event?: Omit<CompanionFeedbackInfo, 'options'>): Effect.Effect<Result, E, R>
	install(host: Host, id: string): FeedbackDefinition
}

function callback<Input, Result, Output, Event extends { options: unknown }, E extends Message, R>(
	{ api, lifetime, callbacks }: Host,
	id: string,
	control: {
		readonly options: Schema.Decoder<Input>
		readonly run: Run<Input, Result, Event, E, R>
		readonly fallback: Output
		readonly encode: (result: Result) => Effect.Effect<Output, Schema.SchemaError>
	},
) {
	const decode = api.json.decode(control.options)
	const stop = (message: string) =>
		Effect.logWarning(message).pipe(Effect.annotateLogs({ endpoint: id }), Effect.as(control.fallback))
	return (event: Event) =>
		Effect.suspend(() => {
			if (Predicate.isTagged(lifetime.state, 'Closed')) {
				return Effect.succeed(control.fallback)
			}
			const run = decode(event.options).pipe(
				Effect.flatMap((input) => control.run(input, event)),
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
	R extends Services | ActionContext = never,
>(control: {
	readonly name: string
	readonly options?: S
	readonly run: Run<S['Type'], void, CompanionActionEvent, E, R>
}): Action<S['Type'], E, R> {
	const { name, run, options = noFields } = control
	return {
		run,
		encodeOptions: (api, input) => api.json.object(options)(input),
		install: (host, id) => ({
			name,
			options: actionFields(options),
			callback: callback(host, id, { options, run, fallback: undefined, encode: Effect.succeed }),
		}),
	}
}

/** Changes the look of a button while `when` is true. */
export function feedback<S extends Form = NoFields, E extends Message = never, R extends Services = never>(control: {
	readonly name: string
	readonly options?: S
	readonly style: CompanionFeedbackButtonStyleResult
	readonly when: Run<S['Type'], boolean, CompanionFeedbackInfo, E, R>
}): Feedback<S['Type'], E, R> {
	const { name, style, when, options = noFields } = control
	return {
		style,
		when,
		encodeOptions: (api, input) => api.json.object(options)(input),
		install: (host, id) => ({
			type: 'boolean',
			name,
			options: feedbackFields(options),
			defaultStyle: style,
			callback: callback(host, id, { options, run: when, fallback: false, encode: Effect.succeed }),
		}),
	}
}

/** Gives a button a value to work with. */
export function value<
	Result,
	S extends Form = NoFields,
	E extends Message = never,
	R extends Services = never,
>(control: {
	readonly name: string
	readonly options?: S
	readonly result: Schema.Codec<Result, unknown>
	readonly read: Run<S['Type'], Result, CompanionFeedbackInfo, E, R>
}): Value<S['Type'], Result, E, R> {
	const { name, result, read, options = noFields } = control
	return {
		read,
		encodeOptions: (api, input) => api.json.object(options)(input),
		install: (host, id) => ({
			type: 'value',
			name,
			options: feedbackFields(options),
			callback: callback(host, id, { options, run: read, fallback: null, encode: host.api.json.encode(result) }),
		}),
	}
}

type Send = (values: unknown) => Effect.Effect<void>
export interface Variables<S extends Form> {
	readonly schema: S
	/** The values that were published last. */
	readonly get: Effect.Effect<Option.Option<S['Type']>>
	/** Only the values that changed reach Companion. */
	publish(values: S['Type']): Effect.Effect<void>
	/** Shows the live value in a button text. */
	text(key: keyof S['fields'] & string): string
	connect(api: ModuleApi['Service'], isOpen: () => boolean): Effect.Effect<void>
}

// Finds variables that a domain created but did not return.
const created = new WeakSet<object>()

// Presets are written before the label is known, and it can change later.
const ownLabel = '$(this-connection:'

/** Creates the variables of a domain. They keep their latest values, so they can also hold its state. */
export const variables = <S extends Form>(schema: S): Effect.Effect<Variables<S>> =>
	Effect.sync(() => {
		let latest = Option.none<S['Type']>()
		let send: Send = () => Effect.void
		const result: Variables<S> = {
			schema,
			get: Effect.sync(() => latest),
			publish: (values) =>
				Effect.suspend(() => {
					latest = Option.some(values)
					return send(values)
				}),
			text: (key) => `${ownLabel}${key})`,
			connect: (api, isOpen) => {
				const encode = api.json.object(schema)
				send = (values: S['Type']) =>
					encode(values).pipe(
						Effect.matchEffect({
							onFailure: (error) => Effect.logError(error.message),
							// An action can outlive its controls. The rebuilt ones own these variables now.
							onSuccess: (encoded) => (isOpen() ? api.setVariableValues(encoded) : Effect.void),
						}),
					)
				// Registration comes first, so send what was published before it now.
				return Effect.suspend(() => Option.match(latest, { onNone: () => Effect.void, onSome: send }))
			},
		}
		created.add(result)
		return result
	})

type Actions = Record<string, Action<unknown>>
type Feedbacks = Record<string, Feedback<unknown> | Value<unknown>>
// Options can be left out when the control has none.
type Choice<Id, Input> = {} extends Input ? { id: Id; options?: Input } : { id: Id; options: Input }
type Selection<T, Kind> = {
	[K in keyof T & string]: T[K] extends Kind ? (T[K] extends Control<infer Input> ? Choice<K, Input> : never) : never
}[keyof T & string]
interface Preset<A, F> {
	readonly name: string
	readonly text: string
	readonly press: Selection<A, Action<unknown>>
	readonly when?: Selection<F, Feedback<unknown>>
}

// The same without the names, for code that handles every domain alike.
interface AnyPreset {
	readonly name: string
	readonly text: string
	readonly press: { readonly id: string; readonly options?: unknown }
	readonly when?: { readonly id: string; readonly options?: unknown }
}

interface Mountable {
	readonly install: Effect.Effect<Installed, never, ModuleApi | Scope.Scope>
}
/** What a domain returns. Tests can use it directly, without Companion. */
export interface DomainValue<A, F, V, X = Reaction> extends Mountable {
	readonly name: string
	readonly variables: V
	readonly actions: A
	readonly feedbacks: F
	readonly reactions: readonly X[]
}
type Mounted<R> = Effect.Effect<Mountable | Dynamic<R>, never, Services | R>

const prepare = <R>(domain: Effect.Effect<Mountable, never, R>) => Effect.flatMap(domain, ({ install }) => install)

type Uses = Record<string, Effect.Effect<unknown, never, unknown>>
type Used<U extends Uses> = { readonly [K in keyof U]: Effect.Success<U[K]> }

function resolve<U extends Uses>(uses: U): Effect.Effect<Used<U>, never, Effect.Services<U[keyof U]>>
function resolve(uses: Uses) {
	// oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- The signature above names the services.
	return Effect.all(uses)
}

interface Built<A, F, V, X, P = Preset<NoInfer<A>, NoInfer<F>>> {
	readonly name: string
	readonly variables?: V
	readonly actions?: A
	readonly feedbacks?: F
	readonly presets?: Record<string, P>
	readonly reactions?: readonly X[]
	readonly definitions?: Definitions
}
interface Tools {
	/** Asks Companion to check these feedbacks again. */
	readonly refresh: (...ids: [string, ...string[]]) => Effect.Effect<void>
}

/**
 * A domain is an Effect that returns its controls. The first argument lists the services and state it
 * uses, and the second receives them by name.
 */
function define<
	const U extends Uses,
	A extends Actions = {},
	F extends Feedbacks = {},
	V extends Variables<Form> | undefined = undefined,
	X extends Reaction = never,
>(
	uses: U,
	build: (used: Used<U> & Tools) => Built<A, F, V, X>,
): Effect.Effect<DomainValue<A, F, V, X>, never, Effect.Services<U[keyof U]>>
function define(
	uses: Uses,
	build: (
		used: Record<string, unknown> & Tools,
	) => Built<Actions, Feedbacks, Variables<Form> | undefined, Reaction, AnyPreset>,
) {
	const assemble = (used: Record<string, unknown>) => {
		let connected: ModuleApi['Service'] | undefined
		const domain = build({
			...used,
			refresh: (...ids) => Effect.suspend(() => connected?.checkFeedbacks(...ids) ?? Effect.void),
		})
		const { name, reactions = [], definitions, presets = {}, actions = {}, feedbacks = {} } = domain
		const published = domain.variables

		const forgotten = Object.values(used).some(
			(item) => item !== published && Predicate.isObject(item) && created.has(item),
		)

		const install = Effect.gen(function* () {
			if (forgotten) {
				return yield* Effect.die(
					new Error(`Domain "${name}" creates variables but does not return them, so nobody would see them.`),
				)
			}
			const lifetime = yield* Effect.scope
			const api = yield* ModuleApi
			const host: Host = {
				api,
				lifetime,
				callbacks: Option.getOrElse(yield* CallbackScope, () => lifetime),
			}
			connected = api
			const connect = published?.connect(api, () => !Predicate.isTagged(lifetime.state, 'Closed'))
			return {
				name,
				definitions,
				reactions: connect ? [connect, ...reactions] : reactions,
				actions: Record.map(actions, (control, id) => control.install(host, id)),
				feedbacks: Record.map(feedbacks, (control, id) => control.install(host, id)),
				variables: Record.map(published?.schema.fields ?? {}, (field, id) => ({
					name: Schema.resolveAnnotations(field)?.title ?? id,
				})),
				presets: Effect.fn('Domain.presets')(function* (label: string) {
					const result: CompanionPresetDefinitions = {}
					for (const [id, { name, text, press, when }] of Object.entries(presets)) {
						const options = yield* actions[press.id].encodeOptions(api, press.options ?? {})
						const lit = when && feedbacks[when.id]
						const active = lit &&
							'style' in lit && {
								feedbackId: when.id,
								options: yield* lit.encodeOptions(api, when.options ?? {}),
								style: lit.style,
							}
						result[id] = {
							type: 'simple',
							name,
							style: {
								text: text.replaceAll(ownLabel, `$(${label}:`),
								size: 'auto',
								color: 0xffffff,
								bgcolor: 0x142338,
								show_topbar: false,
							},
							steps: [{ down: [{ actionId: press.id, options }], up: [] }],
							feedbacks: active ? [active] : [],
						}
					}
					return result
				}, Effect.orDie),
			}
		})
		return { name, reactions, install, actions, feedbacks, variables: published }
	}
	// oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- The signature above names the services.
	return resolve(uses).pipe(Effect.map(assemble), Effect.withSpan('Domain.define'))
}

const installed = <R>(
	entry: Mountable | Dynamic<R>,
): Effect.Effect<Installed | Dynamic<R>, never, ModuleApi | Scope.Scope> =>
	'install' in entry ? entry.install : Effect.succeed(entry)

export const Domain = {
	mount: <R = never>(domains: readonly Mounted<R>[]) =>
		DomainRegistry.use((registry) => registry.mount(domains.map(Effect.flatMap(installed)))),
	/** Builds controls from the latest snapshot of a stream, such as a discovered list. */
	dynamic: <A, R = never>(
		changes: Stream.Stream<A, never, R>,
		build: (
			snapshot: A,
		) =>
			| Effect.Effect<Mountable, never, Services | R>
			| readonly Effect.Effect<Mountable, never, Services | R>[]
			| undefined,
	) =>
		dynamic(changes, (snapshot) => {
			const next = build(snapshot)
			return Effect.isEffect(next) ? prepare(next) : next?.map(prepare)
		}),
	define,
}
