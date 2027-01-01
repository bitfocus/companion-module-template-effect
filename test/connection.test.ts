import type { ActionDefinitions, FeedbackDefinitions, PresetDefinitions } from '../src/module-api/index.ts'
import { mount } from '../src/module-api/domain.ts'
import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Deferred, Duration, Effect, Fiber, Layer, Option, Schema, Stream, SubscriptionRef } from 'effect'
import { TestClock } from 'effect/testing'
import { Socket } from 'effect/socket'
import { BaseConfig, ConfigValues, Discovery } from '../src/config.ts'
import { RemoteSession } from '../src/remote-session.ts'
import { saveInventory } from '../src/domains/sources.ts'
import { makeSettings, makeSettingsState } from '../src/module-api/settings.ts'
import definition from '../src/main.ts'
import { ModuleBase } from '../src/module-api/module-base.ts'
import { Domain, ConnectionError, ModuleStatus, Session, Status, Transport, Action } from '../src/module-api/index.ts'
import { ModuleContext } from '../src/module-api/module-context.ts'
import { makeSupervisor, whileConnected, superviseAttempt, type Attempt } from '../src/module-api/session.ts'
import { mounted, testApi, testModule, testSession, withDomains } from './api.ts'

// Messages cross a few fibers on their way to a domain.
// Variables are sent at most every 50 ms.
const settle = TestClock.adjust(Duration.millis(1)).pipe(
	Effect.repeat({ times: 5 }),
	Effect.andThen(TestClock.adjust(Duration.millis(60))),
	Effect.repeat({ times: 1 }),
	Effect.asVoid,
)

function runtime(statuses: Status[]) {
	return Layer.mergeAll(
		TestClock.layer(),
		Socket.layerWebSocketConstructorGlobal,
		testApi({}, { updateStatus: (status) => statuses.push(status) }),
	)
}

await test('a transient close releases resources before backing off, then a permanent error ends retries', async () => {
	const statuses: Status[] = []
	const events: string[] = []
	const session: Attempt<undefined> = {
		identity: 'test',
		open: Effect.gen(function* () {
			events.push('open')
			yield* Effect.addFinalizer(() =>
				Effect.sync(() => {
					events.push('close')
				}),
			)
			if (events.length === 3) {
				return yield* new ConnectionError({ kind: 'authentication', message: 'Access denied' })
			}
			return { session: undefined, listen: Effect.void }
		}),
	}
	const program = Effect.gen(function* () {
		const fiber = yield* Effect.forkChild(superviseAttempt(session, yield* ModuleStatus.track), {
			startImmediately: true,
		})
		yield* TestClock.adjust(Duration.millis(380))
		assert.deepEqual(events, ['open', 'close'])
		yield* TestClock.adjust(Duration.seconds(1))
		yield* Fiber.join(fiber)
		yield* TestClock.adjust(Duration.minutes(2))
		assert.deepEqual(events, ['open', 'close', 'open', 'close'])
		assert.deepEqual(statuses, [
			Status.Connecting,
			Status.Ok,
			Status.ConnectionFailure,
			Status.Connecting,
			Status.AuthenticationFailure,
		])
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(runtime(statuses))))
})

await test('a stalled open times out, switching cancels retry, and scope closure interrupts listening', async () => {
	const statuses: Status[] = []
	const events: string[] = []
	const stalled: Attempt<undefined> = {
		identity: 'one',
		open: Effect.never.pipe(
			Effect.onInterrupt(() =>
				Effect.sync(() => {
					events.push('aborted')
				}),
			),
		),
	}
	const healthy: Attempt<undefined> = {
		identity: 'two',
		open: Effect.acquireRelease(
			Effect.sync(() => {
				events.push('connected')
				return { session: undefined, listen: Effect.never }
			}),
			() =>
				Effect.sync(() => {
					events.push('closed')
				}),
		),
	}
	const program = Effect.gen(function* () {
		const connection = yield* makeSupervisor()
		yield* connection.replace(Option.some(stalled))
		yield* TestClock.adjust(Duration.seconds(10))
		assert.deepEqual(events, ['aborted'])
		assert.equal(statuses.at(-1), Status.ConnectionFailure)
		yield* connection.replace(Option.some(healthy))
		yield* TestClock.adjust(Duration.minutes(1))
		yield* connection.replace(Option.some(healthy))
		assert.deepEqual(events, ['aborted', 'connected'])
		assert.equal(statuses.at(-1), Status.Ok)
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(runtime(statuses))))
	assert.deepEqual(events, ['aborted', 'connected', 'closed'])
})

// Opens at once and never says anything.
const silentTransport = (key: string) => ({
	key,
	open: Effect.succeed({ listen: () => Effect.never, write: () => Effect.void }),
})

class FakeSocket extends EventTarget {
	readyState = 0
	closed = false
	close() {
		this.closed = true
	}
	readonly sent: string[] = []
	send(data: string) {
		this.sent.push(data)
	}
	receive(data: string) {
		this.dispatchEvent(Object.assign(new Event('message'), { data }))
	}
}

await test('commands use the current session of their own client and are never replayed', async () => {
	const sockets: FakeSocket[] = []
	const socket = Layer.succeed(Socket.WebSocketConstructor, () => {
		const client = new FakeSocket()
		sockets.push(client)
		return client
	})
	const tick = TestClock.adjust(Duration.millis(1))
	let url = 'ws://one'
	class Numbers extends Session.Service<Numbers>()('test/Numbers', {
		connect: Effect.sync(() => Transport.webSocket(url)),
		incoming: Schema.String,
		outgoing: Schema.Struct({ value: Schema.Int }),
	}) {}
	// The same class in two modules, which must not notice each other.
	const inModule = () => {
		const module = testModule()
		return {
			send: (value: number) => Numbers.send({ value }).pipe(Effect.provideService(ModuleContext, module)),
			attempt: Numbers.attempt.pipe(Effect.provideService(ModuleContext, module)),
		}
	}
	const program = Effect.gen(function* () {
		const one = inModule()
		const two = inModule()
		const first = yield* makeSupervisor()
		const second = yield* makeSupervisor()
		const send = one.send(1)
		assert.ok(Schema.is(ConnectionError)(yield* Effect.flip(send)))
		yield* first.replace(yield* one.attempt)
		url = 'ws://two'
		yield* second.replace(yield* two.attempt)
		yield* tick
		assert.ok(Schema.is(ConnectionError)(yield* Effect.flip(send)))
		for (const client of sockets) {
			client.dispatchEvent(new Event('open'))
		}
		yield* tick
		assert.ok(Schema.isSchemaError(yield* Effect.flip(one.send(1.5))))
		yield* send
		yield* second.stop
		assert.ok(Schema.is(ConnectionError)(yield* Effect.flip(two.send(2))))
		yield* one.send(3)
		assert.deepEqual(sockets[0].sent, ['{"value":1}', '{"value":3}'])
		assert.deepEqual(sockets[1].sent, [])
		url = 'ws://replacement'
		yield* first.replace(yield* one.attempt)
		yield* tick
		sockets[2].dispatchEvent(new Event('open'))
		yield* tick
		assert.equal(sockets[2].sent.length, 0)
		yield* send
		assert.deepEqual(sockets[2].sent, ['{"value":1}'])
	})
	await Effect.runPromise(
		program.pipe(Effect.scoped, Effect.provide(Layer.mergeAll(testApi(), TestClock.layer(), socket))),
	)
})

await test('closing a session fails blocked and queued writes without sending the next command', async () => {
	class BlockedSocket extends FakeSocket {
		readonly bufferedAmount = 1024 * 1024
		pause() {}
		resume() {}
	}
	const socket = new BlockedSocket()
	const transport = Layer.succeed(Socket.WebSocketConstructor, () => socket)
	const tick = TestClock.adjust(Duration.millis(1))
	const program = Effect.gen(function* () {
		class Texts extends Session.Service<Texts>()('test/Texts', {
			connect: Effect.succeed(Transport.webSocket('ws://one')),
			incoming: Schema.String,
			outgoing: Schema.String,
		}) {}
		const supervisor = yield* makeSupervisor()
		yield* supervisor.replace(yield* Texts.attempt)
		yield* tick
		socket.readyState = 1
		socket.dispatchEvent(new Event('open'))
		yield* tick
		const first = yield* Effect.forkChild(Effect.flip(Texts.send('first')))
		yield* tick
		const queued = yield* Effect.forkChild(Effect.flip(Texts.send('next')))
		yield* tick
		assert.deepEqual(socket.sent, ['"first"'])
		yield* supervisor.stop
		assert.ok(Schema.is(ConnectionError)(yield* Fiber.join(first)))
		assert.ok(Schema.is(ConnectionError)(yield* Fiber.join(queued)))
		assert.deepEqual(socket.sent, ['"first"'])
	})
	await Effect.runPromise(
		program.pipe(
			Effect.scoped,
			Effect.provideService(ModuleContext, testModule()),
			Effect.provide(Layer.mergeAll(testApi(), TestClock.layer(), transport)),
		),
	)
})

await test('an inventory is saved only for the connection that sent it', async () => {
	const saves: unknown[] = []
	const save = Effect.fn('Test.save')(function* (from: string) {
		const { settings, accept } = yield* makeSettings(BaseConfig, yield* makeSettingsState<BaseConfig>())
		yield* accept({ url: 'ws://new' })
		const inventory = yield* Schema.decodeEffect(Discovery)({ sources: [{ id: 1, label: 'Camera' }] })
		const { reactions } = yield* saveInventory.pipe(
			Effect.provideService(RemoteSession, testSession([inventory], { address: from })),
			Effect.provideService(ConfigValues, settings),
		)
		yield* Effect.all(reactions)
	})
	const api = testApi(
		{
			setActionDefinitions: () => Effect.void,
			setVariableDefinitions: () => Effect.void,
			setFeedbackDefinitions: () => Effect.void,
			setPresetDefinitions: () => Effect.void,
		},
		{ saveConfig: (config) => saves.push(config) },
	)
	const program = Effect.gen(function* () {
		yield* save('ws://old')
		assert.deepEqual(saves, [])
		yield* save('ws://new')
		assert.equal(saves.length, 1)
		assert.partialDeepStrictEqual(saves[0], { detected: { url: 'ws://new' } })
	})
	await Effect.runPromise(program.pipe(Effect.provide(Layer.mergeAll(runtime([]), api))))
})

await test('WebSocket waits for open, validates packets, reconnects and stops on invalid config or shutdown', async () => {
	const sockets: FakeSocket[] = []
	const statuses: Status[] = []
	const values: Record<string, unknown> = {}
	let actions: ActionDefinitions = {}
	const activity = () => actions.clearActivity
	const request = () => actions.requestSources
	const event = { actionId: 'requestSources', options: {}, id: 'request', controlId: 'button', surfaceId: undefined }
	let publications = 0
	const api = testApi(
		{
			setVariableValues: (next) =>
				Effect.sync(() => {
					Object.assign(values, next)
					publications++
				}),
			setActionDefinitions: (next) =>
				Effect.sync(() => {
					actions = next
				}),
			setFeedbackDefinitions: () => Effect.void,
			setVariableDefinitions: () => Effect.void,
			setPresetDefinitions: () => Effect.void,
		},
		{ updateStatus: (status) => statuses.push(status) },
	)
	const socket = Layer.succeed(Socket.WebSocketConstructor, () => {
		const client = new FakeSocket()
		sockets.push(client)
		return client
	})
	const live = ModuleBase.layer(definition.config, definition.main).pipe(Layer.provideMerge(Layer.merge(api, socket)))
	const config = { url: 'ws://localhost:8080' }
	const program = Effect.gen(function* () {
		const { configure } = yield* ModuleBase
		yield* configure(config)
		yield* settle
		assert.equal(statuses.at(-1), Status.Connecting)
		assert.equal(activity(), undefined)
		assert.ok(request())
		sockets[0].dispatchEvent(new Event('open'))
		yield* settle
		assert.equal(statuses.at(-1), Status.Ok)
		const oldRequest = request()
		assert.ok(oldRequest)
		assert.equal(sockets[0].sent.length, 0)
		yield* oldRequest.callback(event)
		assert.deepEqual(sockets[0].sent, ['{"command":"requestSources"}'])
		for (const message of ['{', '{}', '{"amount":0}', '{"amount":4}']) {
			sockets[0].receive(message)
		}
		yield* settle
		assert.equal(publications, 4)
		assert.deepEqual(values, { count: 4, target: 10, updates: 1, lastAmount: 4 })
		yield* configure({ ...config, target: 6 })
		assert.equal(sockets.length, 1)
		const old = activity()
		assert.ok(old)
		assert.equal(values.updates, 1)
		sockets[0].dispatchEvent(Object.assign(new Event('close'), { code: 1006 }))
		yield* TestClock.adjust(Duration.seconds(1))
		assert.equal(sockets.length, 2)
		assert.ok(sockets[0].closed)
		assert.equal(activity(), undefined)
		yield* oldRequest.callback(event)
		assert.ok(actions.add)
		assert.equal(values.updates, undefined)
		assert.equal(values.lastAmount, undefined)
		sockets[1].dispatchEvent(new Event('open'))
		yield* settle
		assert.ok(activity())
		assert.equal(sockets[1].sent.length, 0)
		yield* oldRequest.callback(event)
		assert.equal(sockets[0].sent.length, 1)
		assert.deepEqual(sockets[1].sent, ['{"command":"requestSources"}'])
		assert.equal(values.updates, 0)
		assert.equal(values.lastAmount, 0)
		sockets[0].receive('{"amount":10}')
		sockets[1].receive('{"amount":3}')
		yield* settle
		yield* old.callback({
			actionId: 'clearActivity',
			options: {},
			id: 'old',
			controlId: 'button',
			surfaceId: undefined,
		})
		assert.deepEqual(values, { count: 7, target: 6, updates: 1, lastAmount: 3 })
		yield* configure({ url: 'https://invalid' })
		assert.ok(sockets[1].closed)
		assert.equal(activity(), undefined)
		yield* oldRequest.callback(event)
		assert.equal(values.updates, undefined)
		yield* TestClock.adjust(Duration.minutes(1))
		assert.equal(sockets.length, 2)
		assert.equal(statuses.at(-1), Status.BadConfig)
		yield* configure(config)
		yield* settle
		assert.equal(sockets.length, 3)
		assert.equal(statuses.at(-1), Status.Connecting)
	})
	await Effect.runPromise(
		program.pipe(Effect.scoped, Effect.provide(live.pipe(Layer.provideMerge(TestClock.layer())))),
	)
	assert.ok(sockets[2].closed)
})

await test('mounted connections reuse live sessions and retry terminal failures on an identical save', async () => {
	const attempts: string[] = []
	const closed: string[] = []
	const live = ModuleBase.layer(
		ConfigValues,
		mounted(
			whileConnected({
				tag: RemoteSession.tag,
				attempt: ConfigValues.read(({ url }) =>
					Option.map(url, (address) => ({
						identity: address,
						open: Effect.gen(function* () {
							attempts.push(address)
							if (attempts.length === 1) {
								return yield* new ConnectionError({ kind: 'authentication', message: 'Denied' })
							}
							yield* Effect.addFinalizer(() => Effect.sync(() => closed.push(address)))
							return { session: testSession(), listen: Effect.never }
						}),
					})),
				),
			}),
		),
	).pipe(Layer.provideMerge(runtime([])))
	const program = Effect.gen(function* () {
		const { configure } = yield* ModuleBase
		const config = { url: 'ws://one' }
		const tick = TestClock.adjust(Duration.millis(1))
		yield* configure(config)
		yield* TestClock.adjust(Duration.minutes(1))
		assert.deepEqual(attempts, [config.url])
		yield* configure(config)
		yield* tick
		yield* configure({ ...config, target: 5 })
		yield* tick
		assert.deepEqual(attempts, [config.url, config.url])
		assert.deepEqual(closed, [])
		yield* configure({ url: 'ws://two' })
		assert.deepEqual(closed, [config.url])
		yield* tick
		yield* configure({ url: '' })
		assert.deepEqual(closed, [config.url, 'ws://two'])
		yield* configure(config)
		yield* tick
	})
	await Effect.runPromise(program.pipe(Effect.provide(live)))
	assert.deepEqual(closed, ['ws://one', 'ws://two', 'ws://one'])
})

await test('a session restarts when something it depends on changes, even at the same address', async () => {
	const passwords: number[] = []
	class Guarded extends Session.Service<Guarded>()('test/Guarded', {
		connect: ConfigValues.read(({ url }) => Option.map(url, silentTransport)),
		// The target stands in for a password.
		login: () =>
			ConfigValues.read(({ target }) => {
				passwords.push(target)
			}),
		dependsOn: ConfigValues.read(({ target }) => target),
		incoming: Schema.String,
		outgoing: Schema.String,
	}) {}
	const live = ModuleBase.layer(ConfigValues, mounted(Guarded.whileConnected())).pipe(Layer.provideMerge(runtime([])))
	const program = Effect.gen(function* () {
		const { configure } = yield* ModuleBase
		const url = 'ws://one'
		for (const config of [
			{ url, target: 1 },
			{ url, target: 1 },
			{ url, target: 1, sourceCount: 3 },
			{ url, target: 2 },
		]) {
			yield* configure(config)
			yield* TestClock.adjust(Duration.millis(1))
		}
		assert.deepEqual(passwords, [1, 2])
	})
	await Effect.runPromise(program.pipe(Effect.provide(live)))
})

await test('discovery updates only the affected definitions and keeps source IDs, state and subscribers', async () => {
	const sockets: FakeSocket[] = []
	const transport = Layer.succeed(Socket.WebSocketConstructor, () => {
		const socket = new FakeSocket()
		sockets.push(socket)
		return socket
	})
	let actions: ActionDefinitions = {}
	let feedbacks: FeedbackDefinitions = {}
	let variables: string[] = []
	let presets: PresetDefinitions = {}
	let rebuilds = 0
	let shapes = 0
	const patches: unknown[] = []
	const values: Record<string, unknown> = {}
	const saves: unknown[] = []
	const api = testApi(
		{
			setActionDefinitions: (next) =>
				Effect.sync(() => {
					actions = next
					rebuilds++
				}),
			setFeedbackDefinitions: (next) =>
				Effect.sync(() => {
					feedbacks = next
				}),
			setPresetDefinitions: (_, next) =>
				Effect.sync(() => {
					presets = next
				}),
		},
		{
			setVariableDefinitions(next) {
				variables = Object.keys(next)
				shapes++
			},
			setVariableValues(next) {
				patches.push(next)
				Object.assign(values, next)
			},
			saveConfig(config, secrets?: unknown) {
				assert.equal(secrets, undefined)
				saves.push(config)
			},
		},
	)
	const live = ModuleBase.layer(definition.config, definition.main).pipe(
		Layer.provideMerge(Layer.merge(api, transport)),
	)
	const tick = settle
	const program = Effect.gen(function* () {
		const { configure } = yield* ModuleBase
		yield* configure({ url: 'ws://one' })
		yield* tick
		const socket = sockets[0]
		socket.dispatchEvent(new Event('open'))
		yield* tick
		const action = () => actions.selectSource
		const choices = () => {
			const select = action()
			assert.ok(select && select.options[0].type === 'dropdown')
			return select.options[0].choices
		}
		assert.ok(actions.add)
		assert.equal(action(), undefined)
		assert.partialDeepStrictEqual(presets.requestSources, {
			steps: [{ down: [{ actionId: 'requestSources', options: {} }] }],
		})
		const snapshot = '{"model":"Switcher","sources":[{"id":2,"label":"Camera"},{"id":7,"label":"Replay"}]}'
		socket.receive(snapshot)
		yield* tick
		assert.deepEqual(choices(), [
			{ id: 2, label: 'Camera' },
			{ id: 7, label: 'Replay' },
		])
		assert.ok(feedbacks.sourceSelected)
		assert.ok(variables.includes('source_7'))
		const button = presets.select_7
		assert.ok(button && button.type === 'simple')
		assert.equal(button.name, 'Replay')
		assert.equal(button.style.text, '$(demo:source_7)')
		assert.deepEqual(button.steps[0].down, [{ actionId: 'selectSource', options: { source: 7 } }])
		assert.partialDeepStrictEqual(button.feedbacks, [{ feedbackId: 'sourceSelected', options: { source: 7 } }])
		assert.equal(values.source_7, 'Replay')
		const select = action()
		assert.ok(select)
		const press = (source: number) => ({
			id: 'action',
			controlId: 'button',
			actionId: 'selectSource',
			surfaceId: undefined,
			options: { source },
		})
		yield* select.callback(press(7))
		assert.equal(values.selectedSource, 'Replay')
		assert.equal(shapes, 3)
		assert.equal(rebuilds, 3)
		socket.receive(snapshot)
		socket.receive('{"sources":[{"id":7,"label":"A"},{"id":7,"label":"B"}]}')
		socket.receive('{"amount":3}')
		yield* tick
		assert.equal(values.count, 3)
		assert.equal(values.updates, 1)
		assert.deepEqual(saves, [
			{
				target: 10,
				url: 'ws://one',
				sourceCount: 0,
				detected: { url: 'ws://one', device: { model: 'Switcher', sources: choices() } },
			},
		])
		assert.equal(rebuilds, 3)
		socket.receive(snapshot.replace('Replay', 'Graphics'))
		yield* tick
		assert.equal(choices()[1].label, 'Graphics')
		assert.equal(values.selectedSource, 'Graphics')
		assert.equal(values.source_7, 'Graphics')
		assert.partialDeepStrictEqual(presets.select_7, { name: 'Graphics', style: { text: button.style.text } })
		assert.deepEqual(patches.at(-1), { source_7: 'Graphics', selectedSource: 'Graphics' })
		assert.equal(shapes, 3)
		assert.equal(rebuilds, 4)
		assert.equal(sockets.length, 1)
		assert.equal(saves.length, 2)
		// An editor opened before discovery has no stored data.
		yield* configure({ url: 'ws://one', sourceCount: 2, target: 8 })
		yield* tick
		assert.deepEqual(choices(), [
			{ id: 1, label: 'Source 1' },
			{ id: 2, label: 'Camera' },
		])
		socket.receive(snapshot)
		yield* tick
		assert.equal(saves.length, 3)
		assert.partialDeepStrictEqual(saves[2], { sourceCount: 2, target: 8 })
		assert.equal(choices()[0].id, 1)
		yield* configure({ url: 'ws://one', target: 8, detected: { url: 'ws://one', device: { sources: [] } } })
		yield* tick
		assert.equal(choices()[1].label, 'Replay')
		assert.equal(sockets.length, 1)
		socket.receive('{"sources":[{"id":2,"label":"Camera"}]}')
		yield* tick
		assert.equal(variables.includes('source_7'), false)
		assert.equal(values.selectedSource, '')
		assert.equal(presets.select_7, undefined)
		const updated = action()
		assert.ok(updated)
		yield* updated.callback(press(7))
		yield* select.callback(press(7))
		assert.equal(values.selectedSource, '')
		yield* configure({ url: 'ws://two' })
		yield* tick
		assert.equal(sockets.length, 2)
		socket.receive(snapshot)
		yield* tick
		assert.equal(saves.length, 4)
		assert.equal(action(), undefined)
		assert.equal(feedbacks.sourceSelected, undefined)
		assert.equal(presets.select_2, undefined)
		assert.ok(presets.requestSources)
		assert.ok(actions.add)
		assert.equal(actions.clearActivity, undefined)
		assert.equal(values.count, 3)
	})
	await Effect.runPromise(
		program.pipe(Effect.scoped, Effect.provide(live.pipe(Layer.provideMerge(TestClock.layer())))),
	)
})

await test('a discovery-only module can wait for its first inventory and retire all its controls', async () => {
	const inventory = await Effect.runPromise(SubscriptionRef.make<readonly string[]>([]))
	const levels = await Effect.runPromise(SubscriptionRef.make(7))
	const closed: string[] = []
	const applied: string[] = []
	const published: string[][] = []
	const device = Domain.dynamic(SubscriptionRef.changes(inventory), (names) =>
		names.map((name) =>
			Domain.make(name, {
				actions: [Action.make(name, { name, run: () => Effect.void })],
				reactions: [
					SubscriptionRef.changes(levels).pipe(
						Stream.runForEach((level) =>
							Effect.sync(() => {
								applied.push(`${name}=${level}`)
							}),
						),
						Effect.ensuring(
							Effect.sync(() => {
								closed.push(name)
							}),
						),
					),
				],
			}),
		),
	)
	const api = testApi({
		setActionDefinitions: (actions) =>
			Effect.sync(() => {
				published.push(Object.keys(actions))
			}),
		setVariableDefinitions: () => Effect.void,
		setFeedbackDefinitions: () => Effect.void,
		setPresetDefinitions: () => Effect.void,
	})
	const program = Effect.gen(function* () {
		yield* mount([device])
		yield* TestClock.adjust(Duration.millis(1))
		assert.deepEqual(published, [])
		yield* SubscriptionRef.set(inventory, ['one', 'two'])
		yield* TestClock.adjust(Duration.millis(1))
		assert.deepEqual(applied, ['one=7', 'two=7'])
		yield* SubscriptionRef.set(inventory, ['three'])
		yield* TestClock.adjust(Duration.millis(1))
		assert.deepEqual(closed.toSorted(), ['one', 'two'])
		yield* SubscriptionRef.set(levels, 8)
		yield* TestClock.adjust(Duration.millis(1))
		yield* SubscriptionRef.set(inventory, [])
		yield* TestClock.adjust(Duration.millis(1))
		yield* SubscriptionRef.set(levels, 9)
		yield* TestClock.adjust(Duration.millis(1))
		assert.deepEqual(applied, ['one=7', 'two=7', 'three=7', 'three=8'])
		yield* SubscriptionRef.set(inventory, ['four'])
		yield* TestClock.adjust(Duration.millis(1))
	})
	await Effect.runPromise(
		program.pipe(withDomains, Effect.scoped, Effect.provide(Layer.merge(api, TestClock.layer()))),
	)
	await Effect.runPromise(SubscriptionRef.set(inventory, ['afterShutdown']))
	assert.deepEqual(closed.toSorted(), ['four', 'one', 'three', 'two'])
	assert.deepEqual(published, [['one', 'two'], ['three'], [], ['four']])
})

await test('cached controls are ready before the socket opens and discovery can retire them', async () => {
	const socket = new FakeSocket()
	const transport = Layer.succeed(Socket.WebSocketConstructor, () => socket)
	let actions: ActionDefinitions = {}
	const saves: unknown[] = []
	const api = testApi(
		{
			setActionDefinitions: (next) =>
				Effect.sync(() => {
					actions = next
				}),
			setVariableDefinitions: () => Effect.void,
			setVariableValues: () => Effect.void,
			setFeedbackDefinitions: () => Effect.void,
			setPresetDefinitions: () => Effect.void,
		},
		{ saveConfig: (config) => saves.push(config) },
	)
	const url = 'ws://router'
	const device = { model: 'Mini', sources: [{ id: 9, label: 'Preview' }] }
	// A few steps, because a new session first lets every stream start listening.
	const tick = TestClock.adjust(Duration.millis(1)).pipe(Effect.repeat({ times: 5 }))
	const program = Effect.gen(function* () {
		const { configure } = yield* ModuleBase
		yield* configure({ url, detected: { url, device } })
		yield* tick
		const option = actions.selectSource && actions.selectSource.options[0]
		assert.ok(option && option.type === 'dropdown')
		assert.deepEqual(option.choices, device.sources)
		socket.dispatchEvent(new Event('open'))
		yield* tick
		socket.receive('{"model":"Mini","sources":[{"id":9,"label":"Preview"}]}')
		yield* tick
		assert.deepEqual(saves, [])
		socket.receive('{"model":"Mini","sources":[]}')
		yield* tick
		assert.equal(actions.selectSource, undefined)
		assert.equal(saves.length, 1)
		yield* configure({ sourceCount: 2 })
		yield* tick
		assert.ok(socket.closed)
		assert.ok(actions.selectSource)
	})
	const live = ModuleBase.layer(definition.config, definition.main).pipe(
		Layer.provideMerge(Layer.merge(api, transport)),
	)
	await Effect.runPromise(program.pipe(Effect.provide(live.pipe(Layer.provideMerge(TestClock.layer())))))
})

await test(
	'a burst larger than the device event buffer reaches both domains in a few batches',
	{ timeout: Duration.toMillis(Duration.seconds(5)) },
	async () => {
		const drained = await Effect.runPromise(Deferred.make<void>())
		const socket = new FakeSocket()
		const transport = Layer.succeed(Socket.WebSocketConstructor, () => socket)
		const values: Record<string, unknown> = {}
		let definitions = 0
		let saves = 0
		let publications = 0
		const register = () =>
			Effect.sync(() => {
				definitions++
			})
		const api = testApi(
			{
				setActionDefinitions: register,
				setFeedbackDefinitions: register,
				setVariableDefinitions: register,
				setPresetDefinitions: register,
				setVariableValues: Effect.fn('Test.setVariableValues')(function* (next) {
					publications++
					Object.assign(values, next)
					if (values.count === 1026 && values.updates === 1025) {
						yield* Deferred.succeed(drained, undefined)
					}
				}),
			},
			{
				saveConfig() {
					saves++
				},
			},
		)
		const live = ModuleBase.layer(definition.config, definition.main).pipe(
			Layer.provideMerge(Layer.merge(api, transport)),
		)
		const tick = TestClock.adjust(Duration.millis(1))
		const program = Effect.gen(function* () {
			const { configure } = yield* ModuleBase
			yield* configure({ url: 'ws://device' })
			yield* tick
			socket.dispatchEvent(new Event('open'))
			yield* tick
			const before = publications
			const registered = definitions
			for (let i = 0; i < 1024; i++) {
				socket.receive('{"amount":1}')
			}
			socket.receive('{"amount":2}')
			while (!(yield* Deferred.isDone(drained))) {
				yield* settle
			}
			assert.deepEqual(values, { count: 1026, updates: 1025, lastAmount: 2, target: 10 })
			assert.equal(definitions, registered)
			assert.ok(publications - before < 100, `${publications - before} sends`)
			assert.equal(saves, 0)
		})
		await Effect.runPromise(program.pipe(Effect.provide(live.pipe(Layer.provideMerge(TestClock.layer())))))
	},
)

await test('supervisors report independently and recover to the outstanding discovery warning', async () => {
	const statuses: Status[] = []
	const program = Effect.gen(function* () {
		const inventory = yield* ModuleStatus.create(Status.UnknownWarning)
		const primary = yield* makeSupervisor()
		const backup = yield* makeSupervisor()
		const healthy = Option.some({
			identity: 'live',
			open: Effect.succeed({ session: undefined, listen: Effect.never }),
		})
		const failed = Option.some({
			identity: 'denied',
			open: Effect.fail(new ConnectionError({ kind: 'authentication', message: 'Denied' })),
		})
		yield* inventory.set('Waiting for inventory')
		yield* primary.replace(failed)
		yield* TestClock.adjust(Duration.millis(1))
		assert.equal(statuses.at(-1), Status.AuthenticationFailure)
		yield* backup.replace(healthy)
		yield* TestClock.adjust(Duration.millis(1))
		assert.equal(statuses.at(-1), Status.AuthenticationFailure)
		yield* primary.replace(healthy)
		yield* TestClock.adjust(Duration.millis(1))
		assert.equal(statuses.at(-1), Status.UnknownWarning)
		yield* inventory.clear
		assert.equal(statuses.at(-1), Status.Ok)
		yield* backup.stop
		assert.deepEqual(statuses, [
			Status.UnknownWarning,
			Status.Connecting,
			Status.AuthenticationFailure,
			Status.Connecting,
			Status.UnknownWarning,
			Status.Ok,
		])
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(runtime(statuses))))
})

await test('session setup runs before listening and releases resources before each retry', async () => {
	const statuses: Status[] = []
	const events: string[] = []
	const program = Effect.gen(function* () {
		const session = Option.some({
			identity: 'test',
			open: Effect.acquireRelease(
				Effect.sync(() => {
					events.push('open')
					return {
						session: undefined,
						listen: Effect.sync(() => {
							events.push('listen')
						}).pipe(Effect.andThen(Effect.never)),
					}
				}),
				() =>
					Effect.sync(() => {
						events.push('close')
					}),
			),
		})
		const connection = yield* makeSupervisor(() =>
			Effect.gen(function* () {
				events.push('mount')
				yield* Effect.addFinalizer(() =>
					Effect.sync(() => {
						events.push('release')
					}),
				)
				if (events.length === 2) {
					return yield* new ConnectionError({ kind: 'transient', message: 'Not ready' })
				}
			}),
		)
		yield* connection.replace(session)
		yield* TestClock.adjust(Duration.millis(1))
		assert.deepEqual(events, ['open', 'mount', 'release', 'close'])
		assert.deepEqual(statuses, [Status.Connecting, Status.ConnectionFailure])
		yield* TestClock.adjust(Duration.seconds(1))
		yield* connection.replace(session)
		assert.deepEqual(events, ['open', 'mount', 'release', 'close', 'open', 'mount', 'listen'])
		assert.equal(statuses.at(-1), Status.Ok)
		yield* connection.stop
		assert.deepEqual(events.slice(-2), ['release', 'close'])
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(runtime(statuses))))
})

await test('a session can mount only dynamic controls and disconnect cancels actions and discovery', async () => {
	let actions: ActionDefinitions = {}
	const published: string[][] = []
	const api = testApi({
		setActionDefinitions: (next) =>
			Effect.sync(() => {
				actions = next
				published.push(Object.keys(next))
			}),
		setFeedbackDefinitions: () => Effect.void,
		setVariableDefinitions: () => Effect.void,
		setPresetDefinitions: () => Effect.void,
	})
	const program = Effect.gen(function* () {
		const started = yield* Deferred.make<void>()
		const inventory = yield* SubscriptionRef.make('input')
		let cancelled = 0
		const device = Domain.dynamic(SubscriptionRef.changes(inventory), (name) =>
			Domain.make(name, {
				actions: [
					Action.make(name, {
						name,
						run: () =>
							Deferred.succeed(started, undefined).pipe(
								Effect.andThen(Effect.never),
								Effect.onInterrupt(() =>
									Effect.sync(() => {
										cancelled++
									}),
								),
							),
					}),
				],
			}),
		)
		const connection = yield* makeSupervisor(() => mount([device]))
		const session = Option.some({
			identity: 'device',
			open: Effect.succeed({ session: undefined, listen: Effect.never }),
		})
		const tick = TestClock.adjust(Duration.millis(1))
		yield* connection.replace(session)
		yield* tick
		const input = actions.input
		assert.ok(input)
		const event = { actionId: 'input', options: {}, id: 'a', controlId: 'b', surfaceId: undefined }
		const pending = yield* Effect.forkChild(input.callback(event))
		yield* Deferred.await(started)
		yield* connection.stop
		yield* Fiber.await(pending)
		assert.equal(cancelled, 1)
		yield* input.callback(event)
		yield* SubscriptionRef.set(inventory, 'output')
		yield* tick
		assert.deepEqual(published, [['input'], []])
		yield* connection.replace(session)
		yield* tick
		yield* SubscriptionRef.set(inventory, 'next')
		yield* tick
		assert.deepEqual(published, [['input'], [], ['output'], ['next']])
	})
	await Effect.runPromise(
		program.pipe(
			withDomains,
			Effect.scoped,
			Effect.provide(Layer.mergeAll(api, TestClock.layer(), Socket.layerWebSocketConstructorGlobal)),
		),
	)
})

await test('slow discovery leaves other domains free to publish and merges with their latest snapshot', async () => {
	const published: string[][] = []
	const api = testApi({
		setActionDefinitions: (actions) =>
			Effect.sync(() => {
				published.push(Object.keys(actions).toSorted())
			}),
		setFeedbackDefinitions: () => Effect.void,
		setPresetDefinitions: () => Effect.void,
		setVariableDefinitions: () => Effect.void,
	})
	const control = (name: string) =>
		Domain.make(name, { actions: [Action.make(name, { name, run: () => Effect.void })] })
	const program = Effect.gen(function* () {
		const ready = yield* Deferred.make<void>()
		const inventory = yield* SubscriptionRef.make('a')
		const slow = Domain.dynamic(Stream.make('slow'), (name) => Deferred.await(ready).pipe(Effect.as(control(name))))
		const fast = Domain.dynamic(SubscriptionRef.changes(inventory), control)
		yield* mount([slow, fast])
		const tick = TestClock.adjust(Duration.millis(1))
		yield* tick
		yield* SubscriptionRef.set(inventory, 'b')
		yield* tick
		assert.deepEqual(published, [['a'], ['b']])
		yield* Deferred.succeed(ready, undefined)
		yield* tick
		assert.deepEqual(published.at(-1), ['b', 'slow'])
	})
	await Effect.runPromise(
		program.pipe(withDomains, Effect.scoped, Effect.provide(Layer.merge(api, TestClock.layer()))),
	)
})

await test('a stable session reconnects immediately and resets the retry delay', async () => {
	const statuses: Status[] = []
	let opens = 0
	const session: Attempt<undefined> = {
		identity: 'stable',
		open: Effect.sync(() => {
			opens++
			if (opens === 2) {
				return { session: undefined, listen: Effect.sleep(Duration.seconds(30)) }
			}
			return { session: undefined, listen: opens < 4 ? Effect.void : Effect.never }
		}),
	}
	const program = Effect.gen(function* () {
		const connection = yield* makeSupervisor()
		yield* connection.replace(Option.some(session))
		yield* TestClock.adjust(Duration.seconds(30))
		assert.equal(opens, 2)
		yield* TestClock.adjust(Duration.millis(650))
		assert.equal(opens, 3)
		assert.deepEqual(statuses.slice(-4), [
			Status.Disconnected,
			Status.Connecting,
			Status.Ok,
			Status.ConnectionFailure,
		])
		yield* TestClock.adjust(Duration.millis(600))
		assert.equal(opens, 4)
		assert.equal(statuses.at(-1), Status.Ok)
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(runtime(statuses))))
})
