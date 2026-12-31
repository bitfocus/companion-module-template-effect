import type { CompanionVariableValues } from '@companion-module/base'
import { Effect, Equal, Option, PubSub, type Schema, Semaphore, Stream } from 'effect'
import type { ModuleApi } from './module-api.ts'
import { DefaultSend, Send, type SendStrategy } from './send.ts'

// Each field can be encoded by itself, so one change does not cost more in a large domain.
export type VariableSchema = Schema.Codec<unknown, unknown> & {
	readonly fields: Readonly<Record<string, Schema.Codec<unknown, unknown>>>
}

type FeedbackIds = readonly [string, ...string[]]
interface Connection {
	readonly api: ModuleApi['Service']
	readonly isOpen: () => boolean
}

export interface Variables<S extends VariableSchema> {
	readonly schema: S
	/** All values, or none until each of them has been set. Copies them, so prefer `read` in a large domain. */
	readonly get: Effect.Effect<Option.Option<S['Type']>>
	/** One value. */
	read<K extends keyof S['Type'] & string>(key: K): Effect.Effect<Option.Option<S['Type'][K]>>
	/** Sets every value. */
	publish(values: S['Type']): Effect.Effect<void>
	/** Sets some of the values. The function form sees the current ones, and nothing can change in between. */
	update(
		change: Partial<S['Type']> | ((current: Readonly<Partial<S['Type']>>) => Partial<S['Type']>),
	): Effect.Effect<void>
	/** Sends what is still waiting, now. An action does this by itself before it finishes. */
	readonly flush: Effect.Effect<void>
	/** Shows the live value in a button text. */
	text(key: keyof S['fields'] & string): string
	/** Checks feedbacks after the values that are still waiting to be sent. */
	refresh(ids: FeedbackIds): Effect.Effect<void>
	/** Sends values until its fiber is interrupted. */
	connect(connection: Connection): Effect.Effect<void>
}

// Finds variables that a domain created but did not return.
const created = new WeakSet<object>()
export const isVariables = (value: unknown) => typeof value === 'object' && value !== null && created.has(value)

// Presets are written before the label is known, and it can change later.
const ownLabel = '$(this-connection:'
export const withLabel = (text: string, label: string) => text.replaceAll(ownLabel, `$(${label}:`)

/**
 * Creates the variables of a domain. They keep their latest values, so they can also hold its state.
 * Reading always gives the latest value. `send` decides when changes go to Companion.
 */
export const variables = Effect.fn('Domain.variables')(function* <S extends VariableSchema>(
	schema: S,
	options: { readonly send?: SendStrategy<Partial<S['Type']>> } = {},
) {
	type Values = S['Type']
	const strategy = options.send ?? (yield* DefaultSend)
	// The same values twice. The object gives them their types, and the map is fast to compare and send.
	const values: Partial<Values> = {}
	const latest = new Map<string, unknown>()
	const total = Object.keys(schema.fields).length
	const unsent = new Set<string>()
	const stale = new Set<string>()
	// A subscriber that starts late still hears about the last change. Values are never taken from here.
	const changes = yield* PubSub.sliding<Partial<Values>>({ capacity: 64, replay: 1 })
	const sending = yield* Semaphore.make(1)
	let direct = strategy === Send.immediately
	let connection: Connection | undefined
	let encode: ReturnType<typeof makeEncoder> | undefined
	let snapshot: Option.Option<Values> | undefined

	const isComplete = (copy: Partial<Values>): copy is Values => Object.keys(Object(copy)).length === total
	const current = () => {
		if (!snapshot) {
			const copy: Partial<Values> = Object.assign({}, values)
			snapshot = isComplete(copy) ? Option.some(copy) : Option.none()
		}
		return snapshot
	}

	const flush = Effect.gen(function* () {
		if (!connection?.isOpen() || !encode) {
			return
		}
		const changed = [...unsent]
		const ids = [...stale]
		unsent.clear()
		stale.clear()
		if (changed.length) {
			yield* connection.api.setVariableValues(yield* encode(changed, latest))
		}
		const [first, ...rest] = ids
		if (first !== undefined) {
			yield* connection.api.checkFeedbacks(first, ...rest)
		}
	}).pipe(Semaphore.withPermit(sending))

	const apply = (change: Partial<Values>) =>
		Effect.suspend(() => {
			let changed = false
			for (const [key, value] of Object.entries(change)) {
				const isNew = Object.hasOwn(schema.fields, key) && !latest.has(key)
				if (isNew || (latest.has(key) && !Equal.equals(latest.get(key), value))) {
					latest.set(key, value)
					unsent.add(key)
					changed = true
				}
			}
			if (!changed) {
				return Effect.void
			}
			Object.assign(values, change)
			snapshot = undefined
			return direct ? flush : Effect.asVoid(PubSub.publish(changes, change))
		})

	const result: Variables<S> = {
		schema,
		get: Effect.sync(current),
		read: (key) =>
			Effect.sync(() => {
				const value = values[key]
				return value === undefined ? Option.none() : Option.some(value)
			}),
		publish: apply,
		update: (change) => Effect.suspend(() => apply(typeof change === 'function' ? change(values) : change)),
		flush,
		text: (key) => `${ownLabel}${key})`,
		refresh: (ids) =>
			Effect.suspend(() => {
				for (const id of ids) {
					stale.add(id)
				}
				// Without waiting values there is nothing to wait for.
				return direct || !unsent.size ? flush : Effect.void
			}),
		connect: Effect.fn('Variables.connect')(function* (next: Connection) {
			connection = next
			encode = makeEncoder(next.api, schema)
			if (direct) {
				return
			}
			yield* strategy(Stream.fromPubSub(changes)).pipe(
				Stream.runForEach(() => flush),
				Effect.catchDefect((defect) => Effect.logError('The send strategy failed.', defect)),
			)
			yield* Effect.logError('The send strategy ended, so every change is now sent at once.')
			direct = true
			yield* flush
		}),
	}
	created.add(result)
	return result
})

function makeEncoder(api: ModuleApi['Service'], schema: VariableSchema) {
	const encoders = new Map<string, ReturnType<typeof api.json.encode>>()
	const encoderFor = (key: string) => {
		const encode = encoders.get(key) ?? api.json.encode(schema.fields[key])
		encoders.set(key, encode)
		return encode
	}
	return Effect.fn('Variables.encode')(function* (keys: readonly string[], values: ReadonlyMap<string, unknown>) {
		const encoded: CompanionVariableValues = {}
		for (const key of keys) {
			const value = values.get(key)
			// Undefined clears a variable. One value that does not fit must not hold back the others.
			if (value === undefined) {
				encoded[key] = undefined
				continue
			}
			yield* encoderFor(key)(value).pipe(
				Effect.match({
					onFailure: (error) => error.message,
					onSuccess: (json) => {
						encoded[key] = json
					},
				}),
				Effect.flatMap((problem) =>
					problem === undefined ? Effect.void : Effect.logError(`Variable "${key}": ${problem}`),
				),
			)
		}
		return encoded
	})
}
