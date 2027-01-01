import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Context, Effect, Layer, Option, Schema, Stream } from 'effect'
import { ConfigValues } from '../src/config.ts'
import { RemoteSession } from '../src/remote-session.ts'
import { counter } from '../src/domains/counter.ts'
import { discovery, saveInventory } from '../src/domains/sources.ts'
import {
	Action,
	Domain,
	Feedback,
	Field,
	Preset,
	Session,
	Transport,
	Value,
	Variable,
	Variables,
	Module,
} from '../src/module-api/index.ts'
import type { Mountable } from '../src/module-api/domain.ts'
import type { Runtime } from '../src/module-api/instance.ts'

// What `Module.make` accepts as its domains.
type Fits<Domains, Services = never> = [Domains] extends [
	readonly Mountable<Runtime | (typeof ConfigValues)['Identifier'] | Services>[],
]
	? true
	: false

// `yarn check:types` fails here if misplaced session work is no longer noticed.
await test('a domain that needs a session only fits where that session is connected', () => {
	class Counts extends Context.Service<Counts, { readonly total: number }>()('test/Counts') {
		static readonly layer = Layer.succeed(this, { total: 1 })
	}
	class Twin extends Session.Service<Twin>()('test/Twin', {
		connect: Effect.succeed(Transport.webSocket('ws://twin')),
		incoming: Schema.String,
		outgoing: Schema.String,
	}) {}
	const counting = Effect.map(Counts, () => Domain.make('Counting', {}))
	const during = RemoteSession.whileConnected([saveInventory])
	const duringBoth = RemoteSession.whileConnected([saveInventory, counting])
	const wrongRemote = Twin.whileConnected([saveInventory])
	// A domain without needs must not hide the needs of the others.
	const mixed = [discovery, counter, saveInventory]
	const needsCounts = [counter, counting]

	const fits: [
		Fits<[typeof counter, typeof during]>,
		Fits<typeof mixed>,
		Fits<[typeof wrongRemote]>,
		// Nothing provides the service, and then something does.
		Fits<typeof needsCounts>,
		Fits<typeof needsCounts, Counts>,
		Fits<[typeof duringBoth]>,
		Fits<[typeof duringBoth], Counts>,
	] = [true, false, false, false, true, false, true]
	assert.equal(fits.length, 7)

	const config = ConfigValues
	const definitions = [
		Module.make({ config, domains: [counter, during] }),
		Module.make({ config, layer: Counts.layer, domains: [counting, duringBoth] }),
	]
	assert.equal(definitions.length, 2)
})

await test('presets can only use controls and variables that exist, with the options they need', () => {
	const Dim = Action.make('dim', {
		name: 'Dim',
		options: Schema.Struct({ by: Field.integer({ label: 'By', min: 1, max: 9, default: 1 }) }),
		run: ({ by }) => Effect.logDebug(by),
	})
	const Off = Action.make('off', { name: 'Off', run: () => Effect.void })
	const Elsewhere = Action.make('elsewhere', { name: 'Elsewhere', run: () => Effect.void })
	const Lit = Feedback.make('lit', { name: 'Lit', style: { bgcolor: 1 }, when: Stream.make(true) })
	const Level = Value.make('level', { name: 'Level', result: Schema.Int, from: Stream.make(1) })
	const button = { name: 'Button', text: '' }

	const lamp = Domain.make('Lamp', {
		actions: [Dim, Off],
		feedbacks: [Lit, Level],
		presets: [
			Preset.make('dim', { ...button, press: Dim.with({ by: 1 }), when: Lit.with() }),
			Preset.make('both', { ...button, press: [Dim.with({ by: 1 }), Off.with()], release: Off.with() }),
			...[1, 2, 3].map((by) => Preset.make(`dim_${by}`, { ...button, rotateLeft: Dim.with({ by }) })),
		],
	})
	// The controls keep their own types, for tests.
	const run: Effect.Effect<void> = lamp.actions.dim.run({ by: 1 })
	assert.ok(run)
	assert.deepEqual(Object.keys(lamp.feedbacks), ['lit', 'level'])

	const mistakes = [
		// @ts-expect-error -- The action needs options.
		() => Dim.with(),
		// @ts-expect-error -- The option does not exist.
		() => Dim.with({ by: 1, to: 2 }),
		// @ts-expect-error -- A feedback cannot be pressed.
		() => Preset.make('a', { ...button, press: Lit.with() }),
		// @ts-expect-error -- A value cannot change the look of a button.
		() => Preset.make('a', { ...button, when: Level.with() }),
		() =>
			Domain.make('Lamp', {
				actions: [Dim],
				// @ts-expect-error -- The action belongs to another domain.
				presets: [Preset.make('a', { ...button, press: Elsewhere.with() })],
			}),
		() =>
			// @ts-expect-error -- The value does not match its schema.
			Value.make('level', { name: 'Level', result: Schema.Int, from: Stream.make('high') }),
		() =>
			Effect.map(Variables.make(Schema.Struct({ level: Schema.Int })), (state) =>
				// @ts-expect-error -- The variable does not exist.
				state.text('x'),
			),
		// @ts-expect-error -- Companion cannot show an Option.
		() => Variable.make('level', { name: 'Level', value: Stream.make(Option.some(1)) }),
	]
	assert.equal(mistakes.length, 8)
})
