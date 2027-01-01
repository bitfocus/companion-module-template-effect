import { Effect, Schema, Stream } from 'effect'
import { Field } from '../../../src/module-api/index.ts'
import type { LockChange } from './hub/commands.ts'
import type { Port } from './ports.ts'
import { Problem } from './problem.ts'

export const portChoices = <Id extends number>(ports: readonly Port<Id>[]) =>
	ports.map(({ id, label }) => ({ id, label: `${id}: ${label}` }))
export const portField = <Id extends number>(label: string, ports: Stream.Stream<readonly Port<Id>[]>) =>
	Field.dropdown({ label, choices: Stream.map(ports, portChoices) })
export const labelField = (value: string) =>
	Field.text({ label: 'New label', default: value, useVariables: true, regex: '/^[^\\r\\n]*$/' })
export const ignoreLock = Field.checkbox({ label: 'Ignore Lock' })
export const stepFields = {
	offset: Field.integer({ label: 'Offset (negative steps down)', min: -999, max: 999, default: 1 }),
	wrap: Field.checkbox({ label: 'Wrap around at the ends', default: true }),
}

export const lockFields = {
	lock_state: Field.dropdown({
		label: 'Lock State',
		choices: [
			{ id: 'T', label: 'Toggle' },
			{ id: 'U', label: 'Unlock' },
			{ id: 'O', label: 'Lock' },
		],
		default: 'T',
		allowInvalidValues: true,
		expressionDescription: 'T = Toggle, U = Unlock, O = Lock',
	}),
	ignore_lock: Field.checkbox({ label: 'Force' }),
}
// An expression can return a word, a letter or a number: above 0 locks, below 0 unlocks, and 0 toggles.
export function parseLockState(value: string | number): Effect.Effect<LockChange, Problem> {
	const text = String(value).trim()
	const letter = text.charAt(0).toUpperCase()
	if (letter === 'T' || letter === 'U' || letter === 'O') {
		return Effect.succeed(letter)
	}
	if (letter === 'L') {
		return Effect.succeed('O')
	}
	const number = text === '' ? Number.NaN : Number(text)
	if (Number.isNaN(number)) {
		return Effect.fail(new Problem({ message: `"${text}" is not a lock state. Use T, U or O.` }))
	}
	return Effect.succeed(number > 0 ? 'O' : number < 0 ? 'U' : 'T')
}

/** Moves through the ports that exist. Without a current one, it counts from the first. */
export function step<Id>(
	ports: readonly Port<Id>[],
	current: Id | undefined,
	offset: number,
	wrap: boolean,
): Effect.Effect<Id, Problem> {
	const from = Math.max(
		0,
		ports.findIndex(({ id }) => id === current),
	)
	const last = ports.length - 1
	const to = from + offset
	const index = wrap ? ((to % ports.length) + ports.length) % ports.length : Math.max(0, Math.min(last, to))
	const next = ports.at(index)
	return next ? Effect.succeed(next.id) : Effect.fail(new Problem({ message: 'There are no ports to step through.' }))
}

// Companion shows a question mark for what is not known.
export const Shown = Schema.Union([Schema.String, Schema.Finite])
export const labelOf = <Id>(ports: readonly Port<Id>[], id: Id | undefined) =>
	ports.find((port) => port.id === id)?.label ?? '?'
