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
import { configFields, type Form } from './fields.ts'
import { ModuleApi } from './module-api.ts'

export type ConfigEffect<S extends Form> = Effect.Effect<S, never, ModuleApi>

const CurrentConfig = Context.Reference<Option.Option<unknown>>('companion/CurrentConfig', {
	defaultValue: () => Option.none(),
})

// Read only the decoded fields needed to generate the next schema.
export const currentConfig = <F extends Schema.Struct.Fields>(fields: F) =>
	Effect.map(CurrentConfig, Option.filter(Schema.is(Schema.Struct(fields))))

export const generateConfig = <S extends Form>(config: ConfigEffect<S>, current: Option.Option<S['Type']>) =>
	Effect.provideService(config, CurrentConfig, current)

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
	}
}

export type ConfigSource<S extends Form> = ConfigEffect<S> | ReturnType<typeof configValues<S>>
export type ConfigDependency<S extends Form> = ReturnType<typeof configValues<S>>['Identifier']

export const resolveConfig = <S extends Form>(source: ConfigSource<S>) =>
	'schema' in source ? source : configValues(source)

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
	const accept = (input: unknown) =>
		SubscriptionRef.modifySomeEffect(
			ref,
			Effect.fn('Settings.accept')(function* (current) {
				const previous = current.lastValid
				const schema = yield* schemaFor(previous)
				const result = yield* api.json
					.decode<C>(schema)(input)
					.pipe(
						Effect.map((decoded) => keepStored(schema, previous, decoded)),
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
				const schema = yield* schemaFor(current)
				const changedSecret = configFields(schema).some(
					({ id, type }) =>
						type === 'secret-text' &&
						Predicate.hasProperty(previous, id) &&
						Predicate.hasProperty(next, id) &&
						!Equal.equals(previous[id], next[id]),
				)
				yield* api.saveConfig(schema)(next, changedSecret ? 'all' : 'config')
				return Option.some({ lastValid: Option.some(next), active: true })
			}),
		)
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
		update,
	}
	return { settings, accept, notify }
})
