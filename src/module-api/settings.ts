import {
	Context,
	Effect,
	Equal,
	Option,
	Predicate,
	Result,
	Schema,
	type Scope,
	Stream,
	Struct,
	SubscriptionRef,
} from 'effect'
import { configFields, describeIssues, type Form } from './fields.ts'
import { Json } from './json.ts'
import { ModuleApi } from './module-api.ts'

type ConfigEffect<S extends Form> = Effect.Effect<S, never, ModuleApi>

const CurrentConfig = Context.Reference<Option.Option<unknown>>('companion/CurrentConfig', {
	defaultValue: () => Option.none(),
})

// Read only the decoded fields needed to generate the next schema.
export const currentConfig = <F extends Schema.Struct.Fields>(fields: F) =>
	Effect.map(CurrentConfig, Option.filter(Schema.is(Schema.Struct(fields))))

export const generateConfig = <S extends Form>(config: ConfigEffect<S>, current: Option.Option<unknown>) =>
	Effect.provideService(config, CurrentConfig, current)

// The message is for the person at the settings form. The details are for the log.
export class InvalidSettings extends Schema.TaggedError<InvalidSettings, { readonly brand: unique symbol }>()(
	'InvalidSettings',
	{ message: Schema.String, details: Schema.String },
) {}

const invalidSettings = (schema: Form) => (error: Schema.SchemaError) => {
	const issues = describeIssues(schema, error)
	const labels = [...new Set(issues.map(({ label }) => label))]
	return new InvalidSettings({
		message: `Check these settings: ${labels.join(', ')}.`,
		details: issues.map(({ label, message }) => `${label}: ${message}`).join('; '),
	})
}

const maxDependencies = 10

type Configure<C> = (config: Option.Option<C>) => Effect.Effect<void>

// A read-only view of the settings, or of the part that one consumer needs.
export interface Selection<A> {
	// Host submissions include invalid settings and explicit retries with the same values.
	readonly onConfigure: (listener: Configure<A>) => Effect.Effect<void, never, Scope.Scope>
	readonly get: Effect.Effect<Option.Option<A>>
	readonly changes: Stream.Stream<A>
}

export interface Settings<C> extends Selection<C> {
	// Its changes skip edits that leave the selected value equal.
	readonly select: <A>(selector: (config: C) => A) => Selection<A>
	readonly update: (change: (current: C) => C) => Effect.Effect<void, Schema.SchemaError>
}

// The key carries the form definition. Each instance provides its own live settings.
export function configValues<S extends Form>(schema: ConfigEffect<S>) {
	return class ConfigValues extends Context.Service<ConfigValues, Settings<S['Type']>>()('companion/ConfigValues') {
		static readonly schema = schema
		/** Reads part of the settings now. Fails while they are invalid. */
		static readonly read = <A>(selector: (config: S['Type']) => A) =>
			this.use((settings) =>
				Effect.flatMap(
					settings.get,
					Option.match({
						onNone: () =>
							new InvalidSettings({
								message: 'Check the settings first.',
								details: 'The settings are not valid.',
							}),
						onSome: (config) => Effect.succeed(selector(config)),
					}),
				),
			)
		/** Follows part of the settings. */
		static readonly select = <A>(selector: (config: S['Type']) => A) =>
			this.use((settings) => Effect.succeed(settings.select(selector)))
	}
}

export type ConfigSource<S extends Form> = ReturnType<typeof configValues<S>>
export type ConfigDependency<S extends Form> = ConfigSource<S>['Identifier']

// Keep the last valid snapshot for schema generation even when a bad edit
// suspends the connection and blocks device writes.
interface Snapshot<C> {
	readonly lastValid: Option.Option<C>
	readonly active: boolean
}

export type SettingsState<C> = SubscriptionRef.SubscriptionRef<Snapshot<C>>
export const makeSettingsState = <C>() => SubscriptionRef.make<Snapshot<C>>({ lastValid: Option.none(), active: false })

const activeConfig = <C>({ lastValid, active }: Snapshot<C>) => (active ? lastValid : Option.none<C>())

// A form opened before discovery can omit stored keys or send an older copy.
function keepStored<C>(schema: Form, previous: Option.Option<C>, input: C): C {
	if (Option.isNone(previous)) {
		return input
	}
	const metadata = Struct.keys(schema.fields).flatMap((key) =>
		Schema.resolveAnnotationsKey(schema.fields[key])?.companionStored && Predicate.hasProperty(previous.value, key)
			? [[key, previous.value[key]] as const]
			: [],
	)
	return metadata.length ? Object.assign({}, input, Object.fromEntries(metadata)) : input
}

// Companion does not echo module-originated saves. Commit both sources of changes
// to the same ref, without invoking the host lifecycle recursively.
export const makeSettings = Effect.fn('Module.settings')(function* <S extends Form>(
	config: ConfigEffect<S>,
	ref: SettingsState<S['Type']>,
) {
	type C = S['Type']
	const api = yield* ModuleApi
	const schemaFor = (current: Option.Option<C>) =>
		generateConfig(config, current).pipe(Effect.provideService(ModuleApi, api))
	// Decode what is usable on its own. Fields that depend on the rest fall back to their defaults.
	const readUsable = Effect.fn('Settings.readUsable')(function* (schema: S, input: unknown) {
		const decode = Json.decode<C>(schema)
		return yield* decode(input, { errors: 'all' }).pipe(
			Effect.catch((error) => {
				const rejected = new Set(describeIssues(schema, error).map(({ id }) => id))
				const entries = Object.entries(Predicate.isObject(input) ? input : {})
				return decode(Object.fromEntries(entries.filter(([key]) => !rejected.has(key))))
			}),
			Effect.option,
		)
	})
	// One field can decide the choices of the next. Repeat until nothing more can be read.
	const readSaved = Effect.fn('Settings.readSaved')(function* (input: unknown) {
		let known = Option.none<C>()
		for (let pass = 0; pass < maxDependencies; pass++) {
			const next = yield* readUsable(yield* schemaFor(known), input)
			if (Equal.equals(next, known)) {
				return known
			}
			known = next
		}
		return known
	})
	const accept = (input: unknown) =>
		SubscriptionRef.modifySomeEffect(
			ref,
			Effect.fn('Settings.accept')(function* (current) {
				const previous = current.lastValid
				// After a restart, the form depends on what was saved. Read that before building it.
				const schema = yield* schemaFor(Option.isSome(previous) ? previous : yield* readSaved(input))
				const result = yield* Json.decode<C>(schema)(input, { errors: 'all' }).pipe(
					Effect.map((decoded) => keepStored(schema, previous, decoded)),
					Effect.mapError(invalidSettings(schema)),
					Effect.result,
				)
				const state = Result.isSuccess(result)
					? { lastValid: Option.some(result.success), active: true }
					: { lastValid: previous, active: false }
				return [result, Equal.equals(current, state) ? Option.none() : Option.some(state)] as const
			}),
		).pipe(Effect.flatMap(Effect.fromResult))
	const update = (change: (current: C) => C) =>
		SubscriptionRef.updateSomeEffect(
			ref,
			Effect.fn('Settings.update')(function* (state) {
				const current = activeConfig(state)
				if (Option.isNone(current)) {
					return Option.none()
				}
				const previous = current.value
				const next = change(previous)
				if (Equal.equals(previous, next)) {
					return Option.none()
				}
				const save = Effect.fn('Settings.save')(function* (schema: S) {
					const changedSecret = configFields(schema).some(
						({ id, type }) =>
							type === 'secret-text' &&
							Predicate.hasProperty(previous, id) &&
							Predicate.hasProperty(next, id) &&
							!Equal.equals(previous[id], next[id]),
					)
					yield* api.saveConfig(schema)(next, changedSecret ? 'all' : 'config')
				})
				// A new list and a choice from it can be saved together. A choice that has just left the list
				// must not block the new list either, so what was valid before the change is accepted too.
				yield* save(yield* schemaFor(Option.some(next))).pipe(
					Effect.catch((error) =>
						schemaFor(current).pipe(
							Effect.flatMap(save),
							Effect.mapError(() => error),
						),
					),
				)
				return Option.some({ lastValid: Option.some(next), active: true })
			}),
		)
	const updates = yield* SubscriptionRef.make(0)
	const listeners = new Set<Configure<C>>()
	const notify = (config: Option.Option<C>) =>
		Effect.forEach(listeners, (listener) => listener(config), { discard: true })
	const current: Selection<C> = {
		onConfigure: (listener) =>
			Effect.acquireRelease(
				Effect.sync(() => listeners.add(listener)),
				() => Effect.sync(() => listeners.delete(listener)),
			).pipe(Effect.asVoid),
		get: SubscriptionRef.get(ref).pipe(Effect.map(activeConfig)),
		changes: SubscriptionRef.changes(ref).pipe(
			Stream.map(activeConfig),
			Stream.filter(Option.isSome),
			Stream.map((some) => some.value),
		),
	}
	const settings: Settings<C> = {
		...current,
		select: (selector) => ({
			onConfigure: (listener) => current.onConfigure((config) => listener(Option.map(config, selector))),
			get: current.get.pipe(Effect.map(Option.map(selector))),
			changes: current.changes.pipe(Stream.map(selector), Stream.changes),
		}),
		update: (change) => update(change).pipe(Effect.andThen(SubscriptionRef.update(updates, (count) => count + 1))),
	}
	const updated = SubscriptionRef.changes(updates).pipe(
		Stream.drop(1),
		Stream.map(() => undefined),
	)
	return { settings, accept, notify, updated }
})
