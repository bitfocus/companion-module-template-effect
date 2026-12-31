import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect, Schema } from 'effect'
import { ConfigValues } from '../src/config.ts'
import { Device } from '../src/device.ts'
import { counter } from '../src/domains/counter.ts'
import { saveInventory } from '../src/domains/sources.ts'
import { make } from '../src/main.ts'
import {
	Connection,
	Domain,
	Field,
	action,
	feedback,
	value,
	variables,
	type CurrentConnection,
} from '../src/module-api/index.ts'
import type { Runtime } from '../src/module-api/instance.ts'

type Missing<T> = Exclude<Effect.Services<T>, Runtime | (typeof ConfigValues)['Identifier']>
type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false

// `yarn check:types` fails here if a forgotten service or misplaced session work is no longer noticed.
await test('the types name every service a module forgot to provide', () => {
	const incomplete = Effect.all(
		[
			Domain.mount([counter]),
			saveInventory,
			Connection.webSocket({ client: Device, connectTo: ConfigValues.select(({ url }) => url) }),
		],
		{ discard: true },
	)
	const provided = incomplete.pipe(Device.provide)
	const checks: [
		Same<Missing<typeof incomplete>, Device | CurrentConnection>,
		Same<Missing<typeof provided>, CurrentConnection>,
		Same<Missing<typeof make>, never>,
	] = [true, true, true]
	assert.ok(checks.every(Boolean))
})

await test('presets can only use controls and variables that exist, with the options they need', () => {
	const uses = { state: variables(Schema.Struct({ level: Schema.Int })) }
	const controls = {
		actions: {
			dim: action({
				name: 'Dim',
				options: Schema.Struct({ by: Field.integer({ label: 'By', min: 1, max: 9, default: 1 }) }),
				run: ({ by }) => Effect.logDebug(by),
			}),
			off: action({ name: 'Off', run: () => Effect.void }),
		},
		feedbacks: {
			lit: feedback({ name: 'Lit', style: { bgcolor: 1 }, when: () => Effect.succeed(true) }),
			level: value({ name: 'Level', result: Schema.Int, read: () => Effect.succeed(1) }),
		},
	}
	const button = { name: 'Button', text: '' }
	const dim = { id: 'dim', options: { by: 1 } } as const
	const domains = [
		Domain.define(uses, ({ state }) => ({
			name: 'Lamp',
			variables: state,
			...controls,
			presets: {
				dim: { name: 'Dim', text: state.text('level'), press: dim, when: { id: 'lit' } },
				off: { ...button, press: { id: 'off' } },
			},
		})),
		Domain.define(uses, ({ state }) => ({
			name: 'Lamp',
			variables: state,
			...controls,
			// @ts-expect-error -- The variable does not exist.
			presets: { a: { ...button, text: state.text('x'), press: dim } },
		})),
		Domain.define(uses, ({ state }) => ({
			name: 'Lamp',
			variables: state,
			...controls,
			// @ts-expect-error -- The action does not exist.
			presets: { a: { ...button, press: { id: 'dimm' } } },
		})),
		Domain.define(uses, ({ state }) => ({
			name: 'Lamp',
			variables: state,
			...controls,
			// @ts-expect-error -- The action needs options.
			presets: { a: { ...button, press: { id: 'dim' } } },
		})),
		Domain.define(uses, ({ state }) => ({
			name: 'Lamp',
			variables: state,
			...controls,
			// @ts-expect-error -- A value cannot change the look of a button.
			presets: { a: { ...button, press: dim, when: { id: 'level' } } },
		})),
	]
	assert.equal(domains.length, 5)
	// @ts-expect-error -- The value does not match its schema.
	assert.ok(value({ name: 'Level', result: Schema.Int, read: () => Effect.succeed('high') }))
})
