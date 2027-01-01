import { Effect, Result, Schema, Stream } from 'effect'
import type { DomainServices } from './domain.ts'
import { type Choices, type Form, type Lookup, liveChoices, lookup } from './fields.ts'

class Unavailable extends Schema.TaggedError<Unavailable, { readonly brand: unique symbol }>()('Unavailable', {
	field: Schema.String,
}) {
	override get message() {
		return `The selected choice is unavailable: ${this.field}`
	}
}

/** The form of one control, with the choices that its dropdowns have right now. */
export interface LiveForm {
	readonly choices: ReadonlyMap<string, Lookup>
	// A control is left out while there is nothing to choose from.
	readonly isUsable: () => boolean
	// Checks what was chosen against the choices of this moment.
	readonly read: (options: object) => Result.Result<object, Unavailable>
	readonly onChange: (listener: Effect.Effect<void, never, DomainServices>) => void
}

/** Follows the choices of a form for as long as the scope is open. */
export const followForm = Effect.fn('Form.follow')(function* (schema: Form, changed: Effect.Effect<void>) {
	const live = liveChoices(schema)
	const choices = new Map<string, Lookup>(live.map(({ id }) => [id, lookup([])]))
	const listeners = new Set<Effect.Effect<void, never, DomainServices>>()
	const form: LiveForm = {
		choices,
		isUsable: () => live.every(({ id, isRequired }) => !isRequired || choices.get(id)?.list.length),
		read: (options) => {
			const chosen = new Map<string, unknown>(Object.entries(options))
			for (const { id, read, fallback } of live) {
				const known = choices.get(id) ?? lookup([])
				const value = chosen.has(id) ? read(chosen.get(id), known) : fallback(known)
				if (value === undefined) {
					return Result.fail(new Unavailable({ field: id }))
				}
				chosen.set(id, value)
			}
			return Result.succeed(live.length ? Object.fromEntries(chosen) : options)
		},
		onChange: (listener) => {
			listeners.add(listener)
		},
	}
	const update = (id: string, next: Choices) =>
		Effect.suspend(() => {
			choices.set(id, lookup(next))
			return Effect.andThen(
				Effect.forEach(listeners, (listener) => listener, { discard: true }),
				changed,
			)
		})
	for (const { id, changes } of live) {
		yield* changes.pipe(
			Stream.changes,
			Stream.runForEach((next) => update(id, next)),
			Effect.catchDefect((defect) => Effect.logError(`The choices of "${id}" stopped.`, defect)),
			Effect.forkScoped({ startImmediately: true }),
		)
	}
	return form
})
