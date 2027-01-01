import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { Duration, Effect, Layer, Option, Schema, Stream, SubscriptionRef } from 'effect'
import { TestClock } from 'effect/testing'
import {
	Domain,
	Field,
	Module,
	Rpc,
	Session,
	Transport,
	domain,
	feedback,
	variables,
	type FeedbackDefinitions,
} from '../src/module-api/index.ts'
import type { Mountable } from '../src/module-api/domain.ts'
import ModuleInstance from '../src/entrypoint.ts'
import { toCompanion } from '../src/module-api/instance.ts'
import { startModule, until, webSocketServer } from './harness.ts'
import { testApi, withDomains } from './api.ts'

const Options = Schema.Struct({ input: Field.integer({ label: 'Input', min: 1, max: 9, default: 1 }) })
const tick = TestClock.adjust(Duration.millis(1)).pipe(Effect.repeat({ times: 4 }), Effect.asVoid)
const info = { feedbackId: 'selected', controlId: 'page', type: 'boolean', previousOptions: null } as const

interface Panel {
	readonly checks: string[][]
	// What Companion does to read a button, and when somebody removes it.
	readonly read: (id: string, input: number) => Effect.Effect<unknown>
	readonly remove: (id: string) => Effect.Effect<unknown>
}

// Runs one domain, and plays the part of Companion for its feedback named `selected`.
function run(source: Mountable<never>, use: (panel: Panel) => Effect.Effect<void>, onClosed: () => void = () => {}) {
	let feedbacks: FeedbackDefinitions = {}
	const checks: string[][] = []
	const nothing = () => Effect.void
	const api = testApi({
		setActionDefinitions: nothing,
		setVariableDefinitions: nothing,
		setVariableValues: nothing,
		setPresetDefinitions: nothing,
		setFeedbackDefinitions: (next) =>
			Effect.sync(() => {
				feedbacks = next
			}),
		checkFeedbacksById: (...ids) => Effect.sync(() => checks.push(ids.toSorted())),
	})
	const selected = () => {
		const definition = feedbacks.selected
		assert.ok(definition && definition.type === 'boolean' && definition.unsubscribe)
		return { callback: definition.callback, unsubscribe: definition.unsubscribe }
	}
	const host = Effect.provide(testApi())
	const program = Effect.gen(function* () {
		yield* Domain.mount([source])
		yield* tick
		yield* use({
			checks,
			read: (id, input) =>
				Effect.suspend(() => selected().callback({ ...info, id, options: { input } })).pipe(
					Effect.scoped,
					host,
				),
			remove: (id) =>
				Effect.suspend(() => selected().unsubscribe({ ...info, id, options: {} })).pipe(Effect.scoped, host),
		})
	})
	return Effect.runPromise(
		program.pipe(
			withDomains,
			Effect.scoped,
			Effect.ensuring(Effect.sync(onClosed)),
			Effect.provide(Layer.merge(api, TestClock.layer())),
		),
	)
}

await test('each button follows its own stream, and only those that change are checked', async () => {
	const selected = await Effect.runPromise(SubscriptionRef.make(1))
	const running = new Map<number, number>()
	const count = (input: number, by: number) => Effect.sync(() => running.set(input, (running.get(input) ?? 0) + by))
	const panel = domain({
		name: 'Panel',
		feedbacks: {
			selected: feedback({
				name: 'Selected',
				options: Options,
				style: {},
				when: ({ input }) =>
					Stream.unwrap(
						Effect.acquireRelease(count(input, 1), () => count(input, -1)).pipe(
							Effect.as(
								SubscriptionRef.changes(selected).pipe(Stream.map((current) => current === input)),
							),
						),
					),
			}),
		},
	})
	await run(
		panel,
		({ checks, read, remove }) =>
			Effect.gen(function* () {
				assert.equal(yield* read('a', 1), true)
				assert.equal(yield* read('b', 2), false)
				assert.equal(yield* read('c', 3), false)
				assert.equal(yield* read('a', 1), true)
				assert.deepEqual(
					[...running],
					[
						[1, 1],
						[2, 1],
						[3, 1],
					],
				)
				// One change is one message to Companion, without the button that stays the same.
				yield* SubscriptionRef.set(selected, 2)
				yield* tick
				assert.deepEqual(checks, [['a', 'b']])
				assert.equal(yield* read('a', 1), false)
				assert.equal(yield* read('b', 2), true)
				// Somebody edits the button, and removes another.
				assert.equal(yield* read('a', 2), true)
				yield* remove('c')
				yield* tick
				assert.deepEqual(
					[...running],
					[
						[1, 0],
						[2, 2],
						[3, 0],
					],
				)
				yield* SubscriptionRef.set(selected, 3)
				yield* tick
				assert.deepEqual(checks.slice(1), [['a', 'b']])
			}),
		() => assert.ok([...running.values()].every((total) => total === 0)),
	)
})

await test('a feedback that follows variables goes out after them, and waits until they are set', async () => {
	const State = Schema.Struct({ level: Schema.Int, limit: Schema.Int })
	let update: (change: Partial<typeof State.Type>) => Effect.Effect<void> = () => Effect.void
	const lamp = Effect.map(variables(State), (state) => {
		update = (change) => state.update(change)
		return domain({
			name: 'Lamp',
			variables: state,
			feedbacks: {
				selected: feedback({
					name: 'Too loud',
					options: Options,
					style: {},
					when: state.changes('level', 'limit').pipe(Stream.map(({ level, limit }) => level > limit)),
				}),
			},
		})
	})
	await run(lamp, ({ checks, read }) =>
		Effect.gen(function* () {
			yield* update({ level: 5 })
			yield* tick
			assert.equal(yield* read('a', 1), false)
			yield* update({ limit: 3 })
			yield* TestClock.adjust(Duration.millis(60))
			assert.deepEqual(checks, [['a']])
			assert.equal(yield* read('a', 1), true)
			yield* update({ level: 6 })
			yield* TestClock.adjust(Duration.millis(60))
			assert.equal(checks.length, 1)
		}),
	)
})

await test('a stream that fails turns the button off, and starts again', async () => {
	let attempts = 0
	const broken = domain({
		name: 'Broken',
		feedbacks: {
			selected: feedback({
				name: 'Selected',
				options: Options,
				style: {},
				when: () =>
					Stream.suspend(() =>
						attempts++ === 0
							? Stream.concat(Stream.make(true), Stream.fail({ message: 'No answer' }))
							: Stream.concat(Stream.make(true), Stream.never),
					),
			}),
		},
	})
	await run(broken, ({ checks, read }) =>
		Effect.gen(function* () {
			assert.equal(yield* read('a', 1), false)
			assert.equal(yield* read('b', 99), false)
			yield* TestClock.adjust(Duration.seconds(1))
			yield* tick
			assert.deepEqual(checks, [['a']])
			assert.equal(yield* read('a', 1), true)
			assert.equal(attempts, 2)
		}),
	)
})

// What a remote with subscriptions does in practice.
const Report = Schema.Struct({ input: Schema.Int, on: Schema.Boolean })
const Answer = Schema.Struct({ answer: Schema.Int, on: Schema.Boolean })
const Command = Schema.Struct({ op: Schema.Literals(['watch', 'get', 'unwatch']), input: Schema.Int })
const readTally = Schema.decodeUnknownSync(
	Schema.fromJsonString(Schema.Struct({ command: Schema.String, source: Schema.Int })),
)
const readCommand = Schema.decodeUnknownSync(Schema.fromJsonString(Command))

await test('buttons share a subscription, which starts again after a reconnect and ends with the last one', async (t) => {
	const received: string[] = []
	let live = false
	let drop = () => {}
	let report = () => {}
	const { port } = await webSocketServer(t, (socket) => {
		drop = () => socket.terminate()
		report = () => socket.send(JSON.stringify({ source: 7, live }))
		socket.on('message', (data) => {
			assert.ok(Buffer.isBuffer(data))
			const { command, source } = readTally(data.toString())
			received.push(`${command} ${source}`)
			if (command === 'getTally') {
				report()
			}
		})
	})
	const { instance, checks, button } = startModule(t, { Instance: ModuleInstance })
	const first = button('sourceLive', 'first', { source: 7 })
	const second = button('sourceLive', 'second', { source: 7 })
	live = true
	await instance.init({ url: `ws://127.0.0.1:${port}`, target: 3 }, true)
	assert.equal(await first.read(), false)
	assert.equal(await second.read(), false)
	await until(() => checks.length === 2)
	assert.deepEqual(checks.splice(0).toSorted(), ['first', 'second'])
	assert.equal(await first.read(), true)
	assert.equal(await second.read(), true)
	assert.deepEqual(received.splice(0), ['watchTally 7', 'getTally 7'])
	live = false
	report()
	await until(() => checks.length === 2)
	assert.equal(await second.read(), false)
	live = true
	report()
	await until(() => checks.length === 4)
	checks.length = 0
	// Nobody knows what happens on the remote while it is gone.
	drop()
	await until(() => checks.length === 2)
	assert.equal(await first.read(), false)
	await until(() => checks.length === 4, 500)
	assert.equal(await first.read(), true)
	assert.deepEqual(received.splice(0), ['watchTally 7', 'getTally 7'])
	await first.remove()
	await second.remove()
	// Coming back right away keeps the subscription.
	assert.equal(await first.read(), true)
	await wait(50)
	assert.deepEqual(received, [])
	await first.remove()
	await until(() => received.length > 0)
	assert.deepEqual(received, ['unwatchTally 7'])
})

await test('an update from before the reply cannot replace the newer value, and a failed fetch still follows', async (t) => {
	const ConfigValues = Module.configValues(
		Effect.succeed(Schema.Struct({ port: Field.integer({ label: 'Port', min: 1, max: 65535, default: 1 }) })),
	)
	class Remote extends Rpc.Session<Remote>()('test/Remote', {
		connect: ConfigValues.read(({ port }) => Transport.webSocket(`ws://127.0.0.1:${port}`)),
		incoming: Schema.Union([Report, Answer]),
		outgoing: Command,
	}) {}
	const seen: Record<number, unknown[]> = { 1: [], 2: [] }
	const watcher = Effect.gen(function* () {
		const watch = yield* Remote.subscription((session, input: number) => ({
			subscribe: session.send({ op: 'watch', input }),
			initial: session
				.request(
					{ op: 'get', input },
					{ reply: Answer, matching: ({ answer }) => answer === input, timeout: Duration.millis(200) },
				)
				.pipe(Effect.map(({ on }) => ({ input, on }))),
			updates: Report,
			matching: (report: typeof Report.Type) => report.input === input,
		}))
		const note = (input: number) =>
			watch(input).pipe(
				Stream.runForEach((value) => Effect.sync(() => seen[input].push(Option.getOrNull(value)?.on))),
			)
		return domain({ name: 'Watcher', reactions: [note(1), note(2)] })
	})
	// Messages wait until this has started, but a reply does not.
	const slow = Effect.as(Effect.sleep(Duration.millis(150)), domain({ name: 'Slow' }))
	const { port } = await webSocketServer(t, (socket) =>
		socket.on('message', (data) => {
			const { op, input } = readCommand(Buffer.isBuffer(data) ? data.toString() : '')
			if (op === 'get' && input === 1) {
				// Sent in this order, and they arrive together.
				socket.send('{"input":1,"on":false}')
				socket.send('{"answer":1,"on":true}')
			}
			if (op === 'get' && input === 2) {
				void wait(400).then(() => socket.send('{"input":2,"on":true}'))
			}
		}),
	)
	const make = Effect.all([Domain.mount([watcher]), Session.supervise({ rpc: Remote, domains: [slow] })], {
		discard: true,
	})
	const { instance, logs } = startModule(t, toCompanion({ config: ConfigValues, make }))
	await instance.init({ port }, true)
	await until(() => seen[2].at(-1) === true)
	assert.deepEqual(seen[1], [undefined, true])
	assert.equal(logs.filter((line) => line.includes('Could not fetch a value')).length, 1)
})
