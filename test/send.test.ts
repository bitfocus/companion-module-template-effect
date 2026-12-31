import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Duration, Effect, Layer, Option, Schema, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import {
	Domain,
	ModuleApi,
	Send,
	action,
	feedback,
	variables,
	type SendStrategy,
	type Variables,
	domain,
} from '../src/module-api/index.ts'
import { DefaultSend } from '../src/module-api/send.ts'
import { testApi, withDomains } from './api.ts'

const State = Schema.Struct({ level: Schema.Int, muted: Schema.Boolean })
type State = typeof State.Type
type Change = Partial<State>
const pass = (milliseconds: number) =>
	TestClock.adjust(Duration.millis(1)).pipe(Effect.repeat({ times: milliseconds - 1 }), Effect.asVoid)

interface Mounted {
	readonly state: Variables<typeof State>
	readonly refresh: (...ids: [string, ...string[]]) => Effect.Effect<void>
	readonly sent: unknown[]
	readonly press: Effect.Effect<unknown>
}

// Mounts a lamp and records everything that reaches Companion, in order.
function run(use: (lamp: Mounted) => Effect.Effect<void>, send?: SendStrategy<Change>, fallback?: SendStrategy) {
	const sent: unknown[] = []
	let press: Effect.Effect<unknown> = Effect.void
	const api = testApi({
		setActionDefinitions: ({ dim }) =>
			Effect.sync(() => {
				if (dim) {
					const event = { id: 'a', controlId: 'b', actionId: 'dim', surfaceId: undefined, options: {} }
					press = dim.callback(event).pipe(Effect.scoped, Effect.provide(testApi()))
				}
			}),
		setFeedbackDefinitions: () => Effect.void,
		setPresetDefinitions: () => Effect.void,
		setVariableDefinitions: () => Effect.void,
		setVariableValues: (values) => Effect.sync(() => sent.push(values)),
		checkFeedbacks: (...ids) => Effect.sync(() => sent.push(ids)),
	})
	const program = Effect.gen(function* () {
		let mounted: Omit<Mounted, 'sent' | 'press'> | undefined
		yield* Domain.mount([
			Effect.map(variables(State, { send }), (state) => {
				mounted = { state, refresh: (...ids) => state.refresh(...ids) }
				return domain({
					name: 'Lamp',
					variables: state,
					actions: {
						dim: action({
							name: 'Dim',
							run: () => state.update(({ level = 0 }) => ({ level: level - 1 })),
						}),
					},
					feedbacks: { lit: feedback({ name: 'Lit', style: {}, when: () => Effect.succeed(true) }) },
					reactions: [state.publish({ level: 0, muted: false })],
				})
			}),
		])
		yield* pass(200)
		assert.deepEqual(sent, [{ level: 0, muted: false }])
		sent.length = 0
		assert.ok(mounted)
		yield* use({ ...mounted, sent, press: Effect.suspend(() => press) })
	})
	return Effect.runPromise(
		program.pipe(
			withDomains,
			Effect.scoped,
			fallback ? Effect.provideService(DefaultSend, fallback) : (effect) => effect,
			Effect.provide(Layer.merge(api, TestClock.layer())),
		),
	)
}

// One change every 10 ms, from 1 to `count`.
const ramp = (state: Mounted['state'], count: number) =>
	Effect.forEach(
		Array.from({ length: count }, (_, index) => index + 1),
		(level) => Effect.andThen(state.update({ level }), pass(10)),
		{ discard: true },
	)

await test('by default the first change goes out at once, and later ones at most every 50 ms', () =>
	run(({ state, sent }) =>
		Effect.gen(function* () {
			yield* state.update({ level: 1 })
			yield* pass(2)
			assert.deepEqual(sent, [{ level: 1 }])
			yield* ramp(state, 30)
			assert.deepEqual(yield* state.read('level'), Option.some(30))
			yield* pass(60)
			assert.ok(sent.length >= 6 && sent.length <= 8, `${sent.length} sends`)
			assert.deepEqual(sent.at(-1), { level: 30 })
		}),
	))

await test('a batch holds only the values that changed, and feedbacks follow their variables', () =>
	run(({ state, refresh, sent }) =>
		Effect.gen(function* () {
			yield* state.update({ level: 1 })
			yield* pass(5)
			sent.length = 0
			yield* state.update({ level: 2 })
			yield* refresh('lit')
			yield* state.update({ muted: true })
			yield* refresh('lit')
			yield* state.update({ level: 3 })
			assert.deepEqual(sent, [])
			yield* pass(60)
			assert.deepEqual(sent, [{ level: 3, muted: true }, ['lit']])
			yield* state.update({ level: 3 })
			yield* refresh('lit')
			assert.deepEqual(sent.slice(2), [['lit']])
		}),
	))

await test('an action sends its changes before it finishes, whatever the strategy', () =>
	run(
		({ press, sent }) =>
			Effect.gen(function* () {
				yield* press
				yield* press
				assert.deepEqual(sent, [{ level: -1 }, { level: -2 }])
			}),
		Send.whenQuiet(Duration.seconds(5), { atMost: Duration.minutes(1) }),
	))

await test('whenQuiet waits for a pause, but not forever', () =>
	run(
		({ state, sent }) =>
			Effect.gen(function* () {
				yield* ramp(state, 5)
				assert.deepEqual(sent, [])
				yield* pass(100)
				assert.deepEqual(sent, [{ level: 5 }])
				yield* ramp(state, 60)
				assert.equal(sent.length, 3)
				yield* pass(100)
				assert.deepEqual(sent.at(-1), { level: 60 })
			}),
		Send.whenQuiet(Duration.millis(80), { atMost: Duration.millis(300) }),
	))

await test('immediately sends every change', () =>
	run(
		({ state, sent }) =>
			Effect.gen(function* () {
				for (const level of [1, 2, 3]) {
					yield* state.update({ level })
				}
				assert.deepEqual(sent, [{ level: 1 }, { level: 2 }, { level: 3 }])
			}),
		undefined,
		Send.immediately,
	))

await test('a strategy can be any function on streams, and never loses a value', () => {
	const urgentMute = (changes: Stream.Stream<Change>) =>
		Stream.merge(
			changes.pipe(Stream.filter((change) => 'muted' in change)),
			changes.pipe(Send.every(Duration.millis(100))),
		)
	return run(
		({ state, sent }) =>
			Effect.gen(function* () {
				yield* state.update({ level: 1 })
				yield* pass(5)
				yield* state.update({ level: 2 })
				yield* pass(5)
				assert.deepEqual(sent, [{ level: 1 }])
				yield* state.update({ muted: true })
				yield* pass(3)
				assert.deepEqual(sent, [{ level: 1 }, { level: 2, muted: true }])
				yield* state.update({ level: 3 })
				yield* pass(200)
				assert.deepEqual(sent.at(-1), { level: 3 })
			}),
		urgentMute,
	)
})

await test('a strategy that ends or fails falls back to sending at once', async () => {
	for (const broken of [
		(changes: Stream.Stream<Change>) => changes.pipe(Stream.take(1)),
		(changes: Stream.Stream<Change>) => changes.pipe(Stream.map(() => assert.fail('Broken'))),
	]) {
		await run(
			({ state, sent }) =>
				Effect.gen(function* () {
					for (const level of [1, 2, 3]) {
						yield* state.update({ level })
						yield* pass(5)
					}
					assert.deepEqual(sent.at(-1), { level: 3 })
				}),
			broken,
		)
	}
})

await test('updates that depend on the current value do not overwrite each other', () =>
	run(({ state }) =>
		Effect.gen(function* () {
			const increment = state.update(({ level = 0 }) => ({ level: level + 1 }))
			yield* Effect.all(
				Array.from({ length: 100 }, () => increment),
				{ concurrency: 'unbounded' },
			)
			assert.deepEqual(yield* state.get, Option.some({ level: 100, muted: false }))
		}),
	))

await test('one change stays cheap with 30,000 variables', async () => {
	const total = 30_000
	const id = (index: number) => 'level_' + index
	const Levels = Schema.Struct(
		Object.fromEntries(Array.from({ length: total }, (_, index) => [id(index), Schema.Int])),
	)
	const program = Effect.gen(function* () {
		const levels = yield* variables(Levels, { send: Send.immediately })
		const api = yield* ModuleApi
		let largest = 0
		yield* levels.connect({
			isOpen: () => true,
			api: {
				...api,
				setVariableValues: (values) =>
					Effect.sync(() => {
						largest = Math.max(largest, Object.keys(values).length)
					}),
			},
		})
		yield* levels.publish(Object.fromEntries(Array.from({ length: total }, (_, index) => [id(index), 0])))
		assert.equal(largest, total)
		largest = 0
		const started = performance.now()
		for (let index = 0; index < 1000; index++) {
			yield* levels.update({ [id(index)]: 1 })
		}
		const elapsed = performance.now() - started
		assert.equal(largest, 1)
		// Comparing all values each time took about 32 seconds for this.
		assert.ok(elapsed < 1000, `${Math.round(elapsed)} ms`)
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(testApi())))
})
