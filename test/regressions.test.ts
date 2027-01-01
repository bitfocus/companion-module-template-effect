import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { Duration, Effect, Layer, Option, Schema, SchemaTransformation, Stream, SubscriptionRef } from 'effect'
import type { WebSocket } from 'ws'
import {
	ConnectionError,
	Domain,
	Field,
	Module,
	Session,
	Status,
	Transport,
	Action,
	Variables,
} from '../src/module-api/index.ts'
import { mount } from '../src/module-api/domain.ts'
import { ModuleContext } from '../src/module-api/module-context.ts'
import { makeSupervisor } from '../src/module-api/session.ts'
import { toCompanion, type Runtime } from '../src/module-api/instance.ts'
import { mounted } from './api.ts'
import { startModule, tcpServer, until, webSocketServer } from './harness.ts'

const Port = Module.configValues(
	Effect.succeed(
		Schema.Struct({
			port: Field.integer({ label: 'Port', min: 1, max: 65535, default: 1 }),
			host: Field.text({ label: 'Host', default: '127.0.0.1' }),
		}),
	),
)
const Hello = Schema.Struct({ hello: Schema.String })
const Level = Schema.Struct({ level: Schema.Int })
const protocol = {
	connect: Port.read(({ host, port }) => Transport.webSocket(`ws://${host}:${port}`)),
	incoming: Schema.Union([Hello, Level]),
	outgoing: Schema.String,
}
class Remote extends Session.Service<Remote>()('test/Remote', protocol) {}

type Live = Layer.Layer<never, never, Runtime | (typeof Port)['Identifier']>
const run = (t: TestContext, layer: Live) => startModule(t, toCompanion({ config: Port, main: layer }))
const collect = <A, R>(stream: Stream.Stream<A, never, R>, into: A[]) =>
	stream.pipe(Stream.runForEach((item) => Effect.sync(() => into.push(item))))
await test('a saved choice from a discovered list survives a restart, and both can be saved together', async (t) => {
	const inputs = Field.stored(Schema.Array(Schema.String))
	const Settings = Module.configValues(
		Effect.gen(function* () {
			const current = yield* Module.currentConfig({ inputs })
			const found = Option.isSome(current) ? (current.value.inputs ?? []) : []
			return Schema.Struct({
				inputs,
				input: Field.dropdown({
					label: 'Input',
					choices: ['none', ...found].map((id) => ({ id, label: id })),
					default: 'none',
				}),
			})
		}),
	)
	let update: Effect.Effect<void, Schema.SchemaError> = Effect.void
	const { instance, statuses, saved } = startModule(
		t,
		toCompanion({
			config: Settings,
			main: Layer.effectDiscard(
				Effect.gen(function* () {
					const settings = yield* Settings
					update = settings.update((current) => ({ ...current, inputs: ['cam2'], input: 'cam2' }))
				}),
			),
		}),
	)
	await instance.init({ inputs: ['cam1'], input: 'cam1' }, false)
	assert.deepEqual(statuses, [[Status.Ok, null]])
	const field = instance.getConfigFields()[0]
	assert.ok(field.type === 'dropdown')
	assert.deepEqual(
		field.choices.map(({ id }) => id),
		['none', 'cam1'],
	)
	await Effect.runPromise(update)
	assert.deepEqual(saved, [{ inputs: ['cam2'], input: 'cam2' }])
})

await test('a domain that never finishes starting is called out, and does not hide a lost connection', async (t) => {
	const { port, connections } = await webSocketServer(t, (socket) => {
		void wait(1000).then(() => socket.close())
	})
	class Fixed extends Session.Service<Fixed>()('test/Fixed', {
		...protocol,
		connect: Effect.succeed(Transport.webSocket(`ws://127.0.0.1:${port}`)),
	}) {}
	const { instance, statuses, logs } = run(
		t,
		Layer.effectDiscard(
			Effect.gen(function* () {
				const supervisor = yield* makeSupervisor(() => Effect.never, Duration.millis(50))
				yield* supervisor.replace(yield* Fixed.attempt.pipe(Effect.orDie))
			}),
		),
	)
	await instance.init({}, true)
	await until(() => connections() > 1)
	assert.ok(logs.some((line) => line.startsWith('warn') && line.includes('still starting')))
	assert.equal(statuses[1][0], Status.ConnectionFailure)
})

await test('a request made while mounting survives a large state dump', async (t) => {
	const { port } = await webSocketServer(t, (socket) =>
		socket.on('message', () => {
			for (let level = 0; level < 6000; level++) {
				socket.send(JSON.stringify({ level }))
			}
			socket.send('{"hello":"done"}')
		}),
	)
	const events: string[] = []
	const dump = Effect.gen(function* () {
		const remote = yield* Remote
		const { hello } = yield* remote.request('dump', { reply: Hello }).pipe(Effect.orDie)
		events.push(hello)
		return Domain.make('Dump', {})
	})
	const { instance } = run(t, mounted(Remote.whileConnected([dump])))
	await instance.init({ port }, true)
	await until(() => events.length === 1)
})

await test('a login refused with a close code fails at once with the reason', async (t) => {
	const { port, connections } = await webSocketServer(t, (socket) => {
		socket.on('message', () => socket.close(4401, 'bad password'))
	})
	class Login extends Session.Service<Login>()('test/Login', {
		...protocol,
		login: (session) => session.request('login', { reply: Hello }),
	}) {}
	const { instance, statuses } = run(t, mounted(Login.whileConnected()))
	await instance.init({ port }, true)
	await until(() => statuses.length === 2, 100)
	await wait(700)
	assert.equal(statuses[1][0], Status.AuthenticationFailure)
	assert.match(String(statuses[1][1]), /bad password/)
	assert.equal(connections(), 1)
})

await test('an unusable address is a configuration error that stays out of the log', async (t) => {
	class Unusable extends Session.Service<Unusable>()('test/Unusable', {
		...protocol,
		connect: Effect.succeed(Transport.webSocket('ws://my device/?token=hunter2')),
	}) {}
	const { instance, statuses, logs } = run(t, mounted(Unusable.whileConnected()))
	await instance.init({}, true)
	await until(() => statuses.length === 2)
	assert.equal(statuses[1][0], Status.BadConfig)
	assert.doesNotMatch(logs.join() + String(statuses[1][1]), /hunter2|bug in the module/)
})

await test('a refused WebSocket connection says why', async (t) => {
	const { instance, statuses } = run(t, mounted(Remote.whileConnected()))
	await instance.init({ port: 9, host: 'localhost' }, true)
	await until(() => statuses.length >= 2)
	assert.match(String(statuses[1][1]), /ECONNREFUSED/)
})

await test('a late reply is not mistaken for the next one', async (t) => {
	const { port } = await webSocketServer(t, (socket) =>
		socket.on('message', (data) => {
			assert.ok(Buffer.isBuffer(data))
			const text = JSON.stringify({ hello: 'to ' + data.toString().replaceAll('"', '') })
			void wait(text.includes('slow') ? 600 : 5).then(() => socket.send(text))
		}),
	)
	const results: string[] = []
	const ask = (command: string) =>
		Remote.request(command, { reply: Hello, timeout: Duration.millis(400) }).pipe(
			Effect.match({ onFailure: () => 'failed', onSuccess: ({ hello }) => hello }),
			Effect.map((result) => {
				results.push(result)
			}),
		)
	const asking = Domain.make('Asking', {
		reactions: [Effect.andThen(ask('slow'), Effect.andThen(ask('b'), ask('c')))],
	})
	const { instance } = run(t, mounted(Remote.whileConnected([asking])))
	await instance.init({ port }, true)
	await until(() => results.length === 3)
	assert.deepEqual(results, ['failed', 'to b', 'to c'])
})

await test('settings saved by the module itself also move the connection', async (t) => {
	const first = await webSocketServer(t, () => {})
	const second = await webSocketServer(t, () => {})
	let move: Effect.Effect<void, Schema.SchemaError> = Effect.void
	const { instance, statuses } = run(
		t,
		Layer.effectDiscard(
			Effect.gen(function* () {
				const settings = yield* Port
				move = settings.update((current) => ({ ...current, port: second.port }))
				yield* mount([Remote.whileConnected()])
			}),
		),
	)
	await instance.init({ port: first.port }, true)
	await until(() => statuses.length === 2)
	await Effect.runPromise(move)
	await until(() => second.connections() === 1)
	await wait(50)
	assert.equal(first.connections(), 1)
	assert.equal(second.connections(), 1)
})

const Word = Schema.String.pipe(
	Schema.decodeTo(
		Schema.Struct({ word: Schema.String }),
		SchemaTransformation.transform({
			decode: (line) => ({ word: line.split(' ')[1].trim() }),
			encode: ({ word }) => 'WORD ' + word,
		}),
	),
)
class Speaker extends Session.Service<Speaker>()('test/Speaker', {
	connect: Port.read(({ host, port }) => Transport.tcp({ host, port: host === 'bad' ? 70000 : port })),
	format: 'text',
	incoming: Word,
	outgoing: Schema.String,
	heartbeat: { every: Duration.millis(100), command: 'PING' },
}) {}
const listening = (words: { word: string }[]) =>
	mounted(
		Domain.make('Words', { reactions: [collect(Speaker.receive(Schema.toType(Word)), words)] }),
		Speaker.whileConnected(),
	)

await test('a decoder that throws skips its message and keeps the connection', async (t) => {
	const { port, sockets } = await tcpServer(t, (socket) => {
		socket.write('BANNER\nWORD one\n')
		socket.on('data', () => socket.write('WORD pong\n'))
	})
	const words: { word: string }[] = []
	const { instance, logs } = run(t, listening(words))
	await instance.init({ port }, true)
	await until(() => words.length > 0)
	assert.deepEqual(words[0], { word: 'one' })
	assert.equal(sockets.length, 1)
	assert.equal(logs.filter((line) => line.startsWith('error') && line.includes('decoder')).length, 1)
})

await test('a heartbeat notices a device that stopped reading while a large write is blocked', async (t) => {
	const { port, sockets } = await tcpServer(t, (socket) => socket.pause())
	const shouting = Domain.make('Shouting', {
		reactions: [Speaker.send('x'.repeat(20_000_000)).pipe(Effect.ignore)],
	})
	const { instance, statuses } = run(t, mounted(Speaker.whileConnected([shouting])))
	await instance.init({ port }, true)
	await until(() => sockets.length > 1)
	assert.ok(statuses.some(([, message]) => message === 'The device stopped responding.'))
})

await test('an invalid TCP port waits for new settings', async (t) => {
	const { instance, statuses } = run(t, mounted(Speaker.whileConnected()))
	await instance.init({ host: 'bad' }, true)
	await until(() => statuses.length === 2)
	await wait(700)
	assert.deepEqual(statuses.slice(1), [[Status.BadConfig, 'Port must be between 1 and 65535']])
})

await test('an action keeps running when its controls are rebuilt', async (t) => {
	const names = await Effect.runPromise(SubscriptionRef.make('first'))
	const finished: string[] = []
	const { instance, logs, press } = startModule(
		t,
		toCompanion(
			Module.make({
				config: Port,
				domains: [
					Domain.dynamic(SubscriptionRef.changes(names), (name) =>
						Domain.make('Route', {
							actions: [
								Action.make('route', {
									name,
									run: () =>
										Effect.sleep(Duration.millis(80)).pipe(
											Effect.map(() => {
												finished.push(name)
											}),
										),
								}),
							],
						}),
					),
				],
			}),
		),
	)
	await instance.init({}, true)
	await wait(20)
	const running = press('route')
	await Effect.runPromise(SubscriptionRef.set(names, 'second'))
	await running
	assert.deepEqual(finished, ['first'])
	assert.deepEqual(
		logs.filter((line) => line.startsWith('warn')),
		[],
	)
})

await test('a login can wait for messages in any order, for longer than connecting may take', async (t) => {
	const { port } = await webSocketServer(t, (socket) => {
		socket.send('{"level":1}')
		socket.send('{"hello":"greeting"}')
		socket.on('message', () => {
			socket.send('{"hello":"reply"}')
			void wait(150).then(() => socket.send('{"hello":"pushed"}'))
		})
	})
	const seen: unknown[] = []
	class Pairing extends Session.Service<Pairing>()('test/Pairing', {
		...protocol,
		loginTimeout: Duration.seconds(30),
		login: Effect.fn('Test.login')(function* (session) {
			seen.push((yield* session.next(Hello)).hello)
			seen.push((yield* session.next(Level)).level)
			seen.push((yield* session.request('login', { reply: Hello })).hello)
			seen.push((yield* session.next(Hello)).hello)
		}),
	}) {}
	const { instance, statuses } = run(t, mounted(Pairing.whileConnected()))
	await instance.init({ port }, true)
	await until(() => statuses.length === 2)
	assert.deepEqual(seen, ['greeting', 1, 'reply', 'pushed'])
	assert.equal(statuses[1][0], Status.Ok)
})

await test('a login that never finishes says so', async (t) => {
	const { port } = await webSocketServer(t, () => {})
	class Stuck extends Session.Service<Stuck>()('test/Stuck', {
		...protocol,
		loginTimeout: Duration.millis(50),
		login: () => Effect.never,
	}) {}
	const { instance, statuses } = run(t, mounted(Stuck.whileConnected()))
	await instance.init({ port }, true)
	await until(() => statuses.length >= 2)
	assert.deepEqual(statuses[1], [Status.ConnectionFailure, 'The login did not finish within 50ms.'])
})

await test('messages a module does not know are warned about once', async (t) => {
	const { port } = await webSocketServer(t, (socket) => {
		for (let meter = 0; meter < 200; meter++) {
			socket.send(JSON.stringify({ meter }))
		}
		socket.send('{"level":1}')
	})
	const levels: { level: number }[] = []
	const { instance, logs } = run(
		t,
		mounted(
			Domain.make('Levels', { reactions: [collect(Remote.receive(Level), levels)] }),
			Remote.whileConnected(),
		),
	)
	await instance.init({ port }, true)
	await until(() => levels.length === 1)
	assert.equal(logs.filter((line) => line.startsWith('warn')).length, 1)
})

await test('a crash in the recording hook is logged', async (t) => {
	const { instance, logs } = startModule(
		t,
		toCompanion(
			Module.make({
				config: Port,
				layer: Module.recording(() => Effect.die(new Error('Recorder broke'))),
			}),
		),
	)
	await instance.init({}, true)
	instance.handleStartStopRecordActions?.(true)
	await until(() => logs.some((line) => line.startsWith('error') && line.includes('Recorder broke')))
})

await test('discovery can drop the selected item, and settings that build on each other survive a restart', async (t) => {
	const inputs = Field.stored(Schema.Array(Schema.String))
	const input = Field.text({ label: 'Input', default: 'none' })
	const pick = (label: string, ids: readonly string[]) =>
		Field.dropdown({ label, choices: ['none', ...ids].map((id) => ({ id, label: id })), default: 'none' })
	const Settings = Module.configValues(
		Effect.gen(function* () {
			const found = yield* Module.currentConfig({ inputs })
			const chosen = yield* Module.currentConfig({ input })
			const current = Option.isSome(chosen) ? chosen.value.input : 'none'
			return Schema.Struct({
				inputs,
				input: pick('Input', Option.isSome(found) ? (found.value.inputs ?? []) : []),
				channel: pick('Channel', current === 'none' ? [] : [current + '-1', current + '-2']),
			})
		}),
	)
	let discover: Effect.Effect<void, Schema.SchemaError> = Effect.void
	const { instance, statuses, saved } = startModule(
		t,
		toCompanion({
			config: Settings,
			main: Layer.effectDiscard(
				Effect.gen(function* () {
					const settings = yield* Settings
					discover = settings.update((current) => ({ ...current, inputs: ['cam2'] }))
				}),
			),
		}),
	)
	const config = { inputs: ['cam1'], input: 'cam1', channel: 'cam1-2' }
	await instance.init(config, false)
	assert.deepEqual(statuses, [[Status.Ok, null]])
	await Effect.runPromise(discover)
	assert.deepEqual(saved, [{ ...config, inputs: ['cam2'] }])
})

await test('timed-out requests leave nothing behind, and pending ones end with their session', async (t) => {
	const { port } = await webSocketServer(t, (socket) =>
		socket.on('message', (data) => {
			assert.ok(Buffer.isBuffer(data))
			if (!data.toString().includes('silent')) {
				socket.send('{"hello":"x"}')
			}
		}),
	)
	const results: string[] = []
	let ask: (command: string, timeout: Duration.Duration) => Effect.Effect<string> = () => Effect.succeed('')
	const { instance, statuses, logs } = run(
		t,
		Layer.effectDiscard(
			Effect.gen(function* () {
				const module = yield* ModuleContext
				ask = (command, timeout) =>
					Remote.request(command, { reply: Hello, timeout }).pipe(
						Effect.match({ onFailure: ({ message }) => message, onSuccess: ({ hello }) => hello }),
						Effect.provideService(ModuleContext, module),
					)
				yield* mount([Remote.whileConnected()])
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => statuses.length === 2)
	for (let attempt = 0; attempt < 3; attempt++) {
		await Effect.runPromise(ask('silent', Duration.millis(20)))
	}
	const before = performance.now()
	for (let attempt = 0; attempt < 300; attempt++) {
		results.push(await Effect.runPromise(ask('fast', Duration.seconds(5))))
	}
	// Each request left behind would hold all messages back for a second.
	assert.ok(performance.now() - before < 2800, 'Requests stalled')
	assert.ok(results.every((result) => result === 'x'))
	assert.equal(logs.filter((line) => line.startsWith('warn')).length, 0)
	const pending = Effect.runPromise(ask('silent', Duration.seconds(5)))
	await wait(30)
	const replaced = performance.now()
	await instance.configUpdated({ port, host: 'localhost' })
	assert.equal(await pending, 'The device is disconnected.')
	assert.ok(performance.now() - replaced < 1000)
})

await test('messages stay in order when they keep arriving while setup ends', async (t) => {
	const total = 20_000
	const { port } = await webSocketServer(t, (socket) => {
		for (let level = 0; level < total; level++) {
			socket.send(JSON.stringify({ level }))
		}
	})
	const levels: { level: number }[] = []
	class Fifth extends Session.Service<Fifth>()('test/Fifth', {
		...protocol,
		login: (session) => session.next(Schema.Struct({ level: Schema.Literal(5) })),
	}) {}
	const slowStart = Effect.sleep(Duration.millis(5)).pipe(Effect.as(Domain.make('Slow start', {})))
	const { instance } = run(
		t,
		mounted(
			Domain.make('Levels', { reactions: [collect(Fifth.receive(Level), levels)] }),
			Fifth.whileConnected([slowStart]),
		),
	)
	await instance.init({ port }, true)
	await until(() => levels.length === total - 1)
	assert.ok(levels.every(({ level }, index) => level === (index < 5 ? index : index + 1)))
})

await test('reactions of a session run exactly as long as the connection', async (t) => {
	const peers: WebSocket[] = []
	const { port } = await webSocketServer(t, (socket) => peers.push(socket))
	let ticks = 0
	let running = 0
	const ticking = Domain.make('Ticking', {
		reactions: [
			Effect.sync(() => {
				running++
			}).pipe(
				Effect.andThen(
					Effect.sync(() => ticks++).pipe(Effect.andThen(Effect.sleep(Duration.millis(5))), Effect.forever),
				),
				Effect.ensuring(
					Effect.sync(() => {
						running--
					}),
				),
			),
		],
	})
	const { instance } = run(t, mounted(Remote.whileConnected([ticking])))
	await instance.init({ port }, true)
	await until(() => ticks > 5)
	peers[0].terminate()
	await until(() => peers.length === 2)
	await wait(50)
	assert.equal(running, 1)
	await instance.destroy()
	assert.equal(running, 0)
})

await test('an action from rebuilt controls cannot publish over the new ones', async (t) => {
	const names = await Effect.runPromise(SubscriptionRef.make('old'))
	const { instance, press, values } = startModule(
		t,
		toCompanion(
			Module.make({
				config: Port,
				domains: [
					Domain.dynamic(SubscriptionRef.changes(names), (name) =>
						Effect.map(Variables.make(Schema.Struct({ label: Schema.String })), (state) =>
							Domain.make('Route', {
								variables: state,
								actions: [
									Action.make('route', {
										name,
										run: () =>
											Effect.andThen(
												Effect.sleep(Duration.millis(60)),
												state.publish({ label: name }),
											),
									}),
								],
								reactions: [state.publish({ label: name })],
							}),
						),
					),
				],
			}),
		),
	)
	await instance.init({}, true)
	await wait(20)
	const running = press('route')
	await Effect.runPromise(SubscriptionRef.set(names, 'new'))
	await running
	assert.equal(values.label, 'new')
})

await test('a form save that finishes late does not undo a newer save by the module', async (t) => {
	const a = await webSocketServer(t, () => {})
	const b = await webSocketServer(t, () => {})
	const c = await webSocketServer(t, () => {})
	let save: Effect.Effect<void, Schema.SchemaError> = Effect.void
	const { instance, statuses } = run(
		t,
		Layer.effectDiscard(
			Effect.gen(function* () {
				const settings = yield* Port
				save = settings.update((current) => ({ ...current, port: c.port }))
				// Listeners run in order, so this one delays the connection behind it.
				yield* settings.onConfigure(() => Effect.sleep(Duration.millis(80)))
				yield* mount([Remote.whileConnected()])
			}),
		),
	)
	await instance.init({ port: a.port }, true)
	await until(() => statuses.length === 2)
	const form = instance.configUpdated({ port: b.port })
	await wait(20)
	await Effect.runPromise(save)
	await form
	await wait(150)
	assert.deepEqual([a.connections(), b.connections(), c.connections()], [1, 0, 1])
})

await test('a connection lost during a login is noticed while the login waits for something else', async (t) => {
	const { port } = await webSocketServer(t, (socket) => socket.close(4401, 'No access'))
	class Waiting extends Session.Service<Waiting>()('test/Waiting', {
		...protocol,
		login: () => Effect.sleep(Duration.seconds(5)),
	}) {}
	const { instance, statuses } = run(t, mounted(Waiting.whileConnected()))
	await instance.init({ port }, true)
	await until(() => statuses.length === 2, 100)
	assert.equal(statuses[1][0], Status.AuthenticationFailure)
})

await test('a refusal that arrives just before the connection closes still counts', async (t) => {
	const { port } = await webSocketServer(t, (socket) => {
		socket.send('{"hello":"denied"}')
		socket.close(1000)
	})
	class Refused extends Session.Service<Refused>()('test/Refused', {
		...protocol,
		login: Effect.fn('Test.login')(function* (session) {
			const { hello } = yield* session.next(Hello)
			yield* Effect.sleep(Duration.millis(10))
			return yield* new ConnectionError({ kind: 'authentication', message: hello })
		}),
	}) {}
	const { instance, statuses } = run(t, mounted(Refused.whileConnected()))
	await instance.init({ port }, true)
	await until(() => statuses.length === 2)
	assert.deepEqual(statuses[1], [Status.AuthenticationFailure, 'denied'])
})

await test('a decoder that keeps throwing is reported once', async (t) => {
	const { port } = await tcpServer(t, (socket) => {
		socket.write('BANNER\n'.repeat(50) + 'WORD one\n')
		socket.on('data', () => socket.write('WORD pong\n'))
	})
	const words: { word: string }[] = []
	const { instance, logs } = run(t, listening(words))
	await instance.init({ port }, true)
	await until(() => words.length > 0)
	assert.equal(logs.filter((line) => line.startsWith('error')).length, 1)
})
