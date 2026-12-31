import { isDeepStrictEqual } from 'node:util'
import type { CompanionVariableDefinitions, CompanionVariableValues, InstanceBase } from '@companion-module/base'
import { Effect } from 'effect'

// One cache per instance. Comparing and sending run in the same synchronous
// Effect so concurrent publishers always observe the last successful write.
export function variableCommands(host: InstanceBase) {
	let definitions: CompanionVariableDefinitions | undefined
	const values = new Map<string, CompanionVariableValues[string]>()

	return {
		setVariableDefinitions: (next: CompanionVariableDefinitions) =>
			Effect.sync(() => {
				if (isDeepStrictEqual(definitions, next)) {
					return
				}
				const snapshot = structuredClone(next)
				host.setVariableDefinitions(next)
				for (const id of values.keys()) {
					if (!Object.hasOwn(snapshot, id)) {
						values.delete(id)
					}
				}
				definitions = snapshot
			}),

		setVariableValues: (next: CompanionVariableValues) =>
			Effect.sync(() => {
				const changes = Object.entries(next).filter(
					([id, value]) => !values.has(id) || !isDeepStrictEqual(values.get(id), value),
				)
				if (!changes.length) {
					return
				}
				host.setVariableValues(Object.fromEntries(changes))
				for (const [id, value] of changes) {
					values.set(id, typeof value === 'object' && value !== null ? structuredClone(value) : value)
				}
			}),
	}
}
