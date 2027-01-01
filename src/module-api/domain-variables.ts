import type { CompanionVariableValue, CompanionVariableValues } from '@companion-module/base'
import { Context, Effect, Equal, Option, PubSub, type Schema, Semaphore, Stream } from 'effect'
import { Json } from './json.ts'
import { makeListeners } from './live-map.ts'
import type { ModuleApi } from './module-api.ts'
import { DefaultSend, Send, type SendStrategy } from './send.ts'
import { settle } from './settle.ts'

// Each field can be encoded by itself, so one change does not cost more in a large domain.
export type VariableSchema = Schema.Codec<unknown, unknown> & {
	readonly fields: Readonly<Record<string, Schema.Codec<unknown, unknown>>>
}

interface Connection {
	readonly api: ModuleApi['Service']
	readonly isOpen: () => boolean
}

/** One variable with its name in Companion and the value it has now. */
export interface Variable {
	readonly id: string
	readonly name: string
	readonly value: CompanionVariableValue
}

// What a domain needs to send the values of its variables.
export interface Outbox {
	/** Sends what is still waiting, now. An action does this by itself before it finishes. */
	readonly flush: Effect.Effect<void>
	/** Asks Companion to read a button again, after the values that are still waiting. Feedbacks do this themselves. */
	readonly check: (buttonId: string) => Effect.Effect<void>
	/** Sends values until its fiber is interrupted. */
	readonly connect: (connection: Connection) => Effect.Effect<void>
}

export interface Variables<S extends VariableSchema> extends Outbox {
	readonly schema: S
	/** Follows some of the values, starting with the current ones once each has been set. */
	changes<K extends keyof S['Type'] & string>(...keys: readonly [K, ...K[]]): Stream.Stream<Pick<S['Type'], K>>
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
	/** Shows the live value in a button text. */
	text(key: keyof S['fields'] & string): string
}

// Collects the variables that a domain creates, to find those it does not return.
export const CreatedVariables = Context.Reference<Set<object> | undefined>('companion/CreatedVariables', {
	defaultValue: () => undefined,
})

// Presets are written before the label is known, and it can change later.
const ownLabel = '$(this-connection:'
const variableText = (id: string) => `${ownLabel}${id})`
export const withLabel = (text: string, label: string) => text.replaceAll(ownLabel, `$(${label}:`)

type Encode<Value> = (
	keys: readonly string[],
	values: ReadonlyMap<string, Value>,
) => Effect.Effect<CompanionVariableValues>

// Keeps the latest values, and sends the ones that changed when the strategy says so.
const makeOutbox = Effect.fn('Variables.outbox')(function* <Change extends object, Value>(
	strategy: SendStrategy<Change>,
	encode: Encode<Value>,
	// How long the values that belong to a change can take to get here.
	arrival: Effect.Effect<void> = Effect.yieldNow,
) {
	const latest = new Map<string, Value>()
	const unsent = new Set<string>()
	const stale = new Set<string>()
	// A subscriber that starts late still hears about the last change. Values are never taken from here.
	const changes = yield* PubSub.sliding<Change>({ capacity: 64, replay: 1 })
	const sending = yield* Semaphore.make(1)
	let scheduled = false
	let direct = strategy === Send.immediately
	let connection: Connection | undefined

	const flush = Effect.gen(function* () {
		if (!connection?.isOpen()) {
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
			yield* connection.api.checkFeedbacksById(first, ...rest)
		}
	}).pipe(Semaphore.withPermit(sending))

	const outbox: Outbox = {
		flush,
		check: (buttonId) =>
			Effect.suspend(() => {
				stale.add(buttonId)
				// Values that are waiting take it along.
				if (scheduled || (unsent.size && !direct)) {
					return Effect.void
				}
				scheduled = true
				// One change often affects many buttons. Let them all answer, and send them together.
				return arrival.pipe(
					Effect.andThen(
						Effect.suspend(() => {
							scheduled = false
							return flush
						}),
					),
					Effect.uninterruptible,
				)
			}),
		connect: Effect.fn('Variables.connect')(function* (next: Connection) {
			connection = next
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
	return {
		...outbox,
		latest,
		/** Remembers the values, and returns the keys of those that changed. */
		put: (values: Iterable<readonly [string, Value]>) => {
			const changed: string[] = []
			for (const [key, value] of values) {
				if (!latest.has(key) || !Equal.equals(latest.get(key), value)) {
					latest.set(key, value)
					unsent.add(key)
					changed.push(key)
				}
			}
			return changed
		},
		forget: (key: string) => {
			latest.delete(key)
			unsent.delete(key)
		},
		announce: (change: Change) => Effect.suspend(() => (direct ? flush : PubSub.publish(changes, change))),
	}
})

/**
 * Creates the variables of a domain. They keep their latest values, so they can also hold its state.
 * Reading always gives the latest value. `send` decides when changes go to Companion.
 */
const make = Effect.fn('Variables.make')(function* <S extends VariableSchema>(
	schema: S,
	options: { readonly send?: SendStrategy<Partial<S['Type']>> } = {},
) {
	type Values = S['Type']
	const { latest, put, announce, flush, check, connect } = yield* makeOutbox<Partial<Values>, unknown>(
		options.send ?? (yield* DefaultSend),
		makeEncoder(schema),
	)
	// The same values twice. The object gives them their types, and the map is fast to compare and send.
	const values: Partial<Values> = {}
	const total = Object.keys(schema.fields).length
	const listeners = makeListeners<string>()
	let snapshot: Option.Option<Values> | undefined

	const isComplete = (copy: Partial<Values>): copy is Values => Object.keys(Object(copy)).length === total
	const current = () => {
		if (!snapshot) {
			const copy: Partial<Values> = Object.assign({}, values)
			snapshot = isComplete(copy) ? Option.some(copy) : Option.none()
		}
		return snapshot
	}

	const apply = (change: Partial<Values>) =>
		Effect.suspend(() => {
			const changed = put(Object.entries(change).filter(([key]) => Object.hasOwn(schema.fields, key)))
			if (!changed.length) {
				return Effect.void
			}
			Object.assign(values, change)
			snapshot = undefined
			changed.forEach(listeners.notify)
			return Effect.asVoid(announce(change))
		})

	const follow = <K extends keyof Values & string>(...keys: readonly [K, ...K[]]) => {
		type Picked = Pick<Values, K>
		const isSet = (picked: Partial<Picked>): picked is Picked => keys.every((key) => key in picked)
		const pick = () => {
			const picked: Partial<Picked> = {}
			for (const key of keys) {
				if (latest.has(key)) {
					picked[key] = values[key]
				}
			}
			return picked
		}
		return listeners.follow(keys).pipe(Stream.map(pick), Stream.filter(isSet), Stream.changes)
	}

	const result: Variables<S> = {
		schema,
		changes: follow,
		get: Effect.sync(current),
		read: (key) =>
			Effect.sync(() => {
				const value = values[key]
				return value === undefined ? Option.none() : Option.some(value)
			}),
		publish: apply,
		update: (change) => Effect.suspend(() => apply(typeof change === 'function' ? change(values) : change)),
		text: variableText,
		flush,
		check,
		connect,
	}
	;(yield* CreatedVariables)?.add(result)
	return result
})

export const Variables = {
	make,
	/** Shows a variable in a button text, for presets that use one from a stream or from another domain. */
	text: variableText,
}

/** Sends variables that come from a list, which can also be another one each time. */
export const makeListed = Effect.fn('Variables.listed')(function* () {
	const encode: Encode<CompanionVariableValue> = (keys, values) =>
		Effect.succeed(Object.fromEntries(keys.map((key) => [key, values.get(key)])))
	// The list follows the state through a stream of its own, so it arrives a little later.
	const { latest, put, forget, announce, flush, check, connect } = yield* makeOutbox(
		yield* DefaultSend,
		encode,
		settle,
	)
	return {
		flush: Effect.andThen(settle, flush),
		check,
		connect,
		/** Takes the values of variables that Companion knows about. */
		show: (variables: readonly Variable[]) =>
			Effect.suspend(() => {
				const ids = new Set(variables.map(({ id }) => id))
				;[...latest.keys()].filter((id) => !ids.has(id)).forEach(forget)
				const changed = put(variables.map(({ id, value }) => [id, value]))
				return changed.length ? Effect.asVoid(announce(variables)) : Effect.void
			}),
	}
})

function makeEncoder(schema: VariableSchema) {
	const encoders = new Map<string, ReturnType<typeof Json.encode>>()
	const encoderFor = (key: string) => {
		const encode = encoders.get(key) ?? Json.encode(schema.fields[key])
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
