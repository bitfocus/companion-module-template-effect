import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect, Schema, Stream } from 'effect'
import { ConfigValues } from '../src/config.ts'
import { RemoteSession } from '../src/remote-session.ts'
import { counter } from '../src/domains/counter.ts'
import { discovery, saveInventory } from '../src/domains/sources.ts'
import { make } from '../src/main.ts'
import {
	Domain,
	Field,
	Rpc,
	Session,
	Transport,
	action,
	domain,
	feedback,
	value,
	variables,
} from '../src/module-api/index.ts'
import type { Runtime } from '../src/module-api/instance.ts'

type Missing<T> = Exclude<Effect.Services<T>, Runtime | (typeof ConfigValues)['Identifier']>
type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false

// `yarn check:types` fails here if misplaced session work is no longer noticed.
await test('a domain that needs a session only fits under the supervisor of that session', () => {
	const session = { rpc: RemoteSession, domains: [saveInventory] }
	const misplaced = Effect.all([Domain.mount([counter, saveInventory]), Session.supervise(session)], {
		discard: true,
	})
	class Twin extends Rpc.Session<Twin>()('test/Twin', {
		connect: Effect.succeed(Transport.webSocket('ws://twin')),
		incoming: Schema.String,
		outgoing: Schema.String,
	}) {}
	const wrongRemote = Session.supervise({ rpc: Twin, domains: [saveInventory] })
	// A domain without needs must not hide the needs of the module around it.
	const plain = Effect.all([Domain.mount([discovery]), RemoteSession], { discard: true })
	const checks: [
		Same<Missing<typeof plain>, RemoteSession>,
		Same<Missing<typeof misplaced>, RemoteSession>,
		Same<Missing<typeof wrongRemote>, RemoteSession>,
		Same<Missing<typeof make>, never>,
	] = [true, true, true, true]
	assert.ok(checks.every(Boolean))
})

await test('presets can only use controls and variables that exist, with the options they need', () => {
	const level = variables(Schema.Struct({ level: Schema.Int }))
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
			lit: feedback({ name: 'Lit', style: { bgcolor: 1 }, when: Stream.make(true) }),
			level: value({ name: 'Level', result: Schema.Int, from: Stream.make(1) }),
		},
	}
	const button = { name: 'Button', text: '' }
	const dim = { id: 'dim', options: { by: 1 } } as const
	const domains = [
		Effect.map(level, (state) =>
			domain({
				name: 'Lamp',
				variables: state,
				...controls,
				presets: {
					dim: { name: 'Dim', text: state.text('level'), press: dim, when: { id: 'lit' } },
					off: { ...button, press: { id: 'off' } },
				},
			}),
		),
		Effect.map(level, (state) =>
			domain({
				name: 'Lamp',
				variables: state,
				...controls,
				// @ts-expect-error -- The variable does not exist.
				presets: { a: { ...button, text: state.text('x'), press: dim } },
			}),
		),
		Effect.map(level, (state) =>
			domain({
				name: 'Lamp',
				variables: state,
				...controls,
				// @ts-expect-error -- The action does not exist.
				presets: { a: { ...button, press: { id: 'dimm' } } },
			}),
		),
		Effect.map(level, (state) =>
			domain({
				name: 'Lamp',
				variables: state,
				...controls,
				// @ts-expect-error -- The action needs options.
				presets: { a: { ...button, press: { id: 'dim' } } },
			}),
		),
		Effect.map(level, (state) =>
			domain({
				name: 'Lamp',
				variables: state,
				...controls,
				presets: {
					a: {
						...button,
						press: [dim, { id: 'off' }],
						release: { id: 'off' },
						// @ts-expect-error -- The action needs options when an encoder runs it too.
						rotateLeft: { id: 'dim' },
						when: [{ id: 'lit' }],
					},
				},
			}),
		),
		Effect.map(level, (state) =>
			domain({
				name: 'Lamp',
				variables: state,
				...controls,
				// @ts-expect-error -- A value cannot change the look of a button.
				presets: { a: { ...button, press: dim, when: { id: 'level' } } },
			}),
		),
	]
	assert.equal(domains.length, 6)
	// @ts-expect-error -- The value does not match its schema.
	assert.ok(value({ name: 'Level', result: Schema.Int, from: Stream.make('high') }))
})
