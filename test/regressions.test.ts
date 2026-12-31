import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createServer, type Socket } from 'node:net'
import { test, type TestContext } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { Duration, Effect, Option, Schema, SchemaTransformation, Stream, SubscriptionRef } from 'effect'
import { WebSocketServer, type WebSocket } from 'ws'
import type ModuleInstance from '../src/entrypoint.ts'
import { Connection, ConnectionError, Domain, Field, Module, Rpc, Status } from '../src/module-api/index.ts'
import { toCompanion, type Runtime } from '../src/module-api/instance.ts'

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
class Device extends Rpc.Service<Device>()('test/Device', {
	incoming: Schema.Union([Hello, Level]),
	outgoing: Schema.String,
}) {}

async function until(check: () => boolean, attempts = 300) {
	for (let attempt = 0; attempt < attempts && !check(); attempt++) {
		await wait(10)
	}
	assert.ok(check(), 'Timed out')
}

type Host = InstanceType<typeof ModuleInstance>
type App = {
	Instance: new (
		internal: unknown,
	) => Pick<Host, 'init' | 'configUpdated' | 'destroy' | 'getConfigFields' | 'handleStartStopRecordActions' | 'log'>
}
function start(t: TestContext, { Instance }: App, values: Record<string, unknown> = {}) {
	const statuses: unknown[][] = []
	const logs: string[] = []
	const saved: unknown[] = []
	const actions: Record<string, { callback: (event: object, context: object) => Promise<unknown> }> = {}
	const instance = new Instance({
		_isInstanceContext: true,
		id: 'one',
		label: 'demo',
		saveConfig: (config: unknown) => saved.push(config),
		setActionDefinitions: (next: typeof actions) => Object.assign(actions, next),
		setFeedbackDefinitions() {},
		setVariableDefinitions() {},
		setVariableValues: (next: object) => Object.assign(values, next),
		setPresetDefinitions() {},
		updateStatus: (...report: unknown[]) => statuses.push(report),
	})
	t.after(() => instance.destroy())
	t.mock.method(instance, 'log', (level: string, message: string) => logs.push(level + ' ' + message))
	const press = (id: string) => actions[id].callback({ actionId: id, options: {}, id: 'a', controlId: 'b' }, {})
	return { instance, statuses, logs, saved, press }
}

type Use = Effect.Effect<void, never, Runtime | Device | (typeof Port)['Identifier']>
const withDevice = (use: Use) => toCompanion({ config: Port, make: use.pipe(Device.provide) })
const address = Effect.map(Port, (settings) => settings.select(({ host, port }) => Option.some(`ws://${host}:${port}`)))
const collect = <A>(stream: Stream.Stream<A>, into: A[]) =>
	stream.pipe(
		Stream.runForEach((item) => Effect.sync(() => into.push(item))),
		Effect.forkScoped({ startImmediately: true }),
	)

async function serve(t: TestContext, onConnection: (socket: WebSocket) => void) {
	const server = new WebSocketServer({ port: 0, host: '127.0.0.1' })
	let connections = 0
	server.on('connection', (socket) => {
		connections++
		onConnection(socket)
	})
	await once(server, 'listening')
	t.after(() => {
		for (const client of server.clients) {
			client.terminate()
		}
		server.close()
	})
	const bound = server.address()
	assert.ok(bound && typeof bound === 'object')
	return { port: bound.port, connections: () => connections }
}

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
	const { instance, statuses, saved } = start(
		t,
		toCompanion({
			config: Settings,
			make: Effect.gen(function* () {
				const settings = yield* Settings
				update = settings.update((current) => ({ ...current, inputs: ['cam2'], input: 'cam2' }))
			}),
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

await test('long-running work in whileConnected is called out, and does not hide a lost connection', async (t) => {
	const { port, connections } = await serve(t, (socket) => {
		void wait(300).then(() => socket.close())
	})
	const { instance, statuses, logs } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const device = yield* Device
				yield* Connection.webSocket({
					client: Device,
					connectTo: address,
					setupWarning: Duration.millis(100),
					whileConnected: device.receive(Level).pipe(Stream.runDrain),
				})
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => connections() > 1)
	assert.ok(logs.some((line) => line.startsWith('warn') && line.includes('whileConnected')))
	assert.equal(statuses[1][0], Status.ConnectionFailure)
})

await test('a request made while mounting survives a large state dump', async (t) => {
	const { port } = await serve(t, (socket) =>
		socket.on('message', () => {
			for (let level = 0; level < 6000; level++) {
				socket.send(JSON.stringify({ level }))
			}
			socket.send('{"hello":"done"}')
		}),
	)
	const events: string[] = []
	const { instance } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const device = yield* Device
				yield* Connection.webSocket({
					client: Device,
					connectTo: address,
					whileConnected: device.request('dump', { reply: Hello }).pipe(
						Effect.map(({ hello }) => {
							events.push(hello)
						}),
						Effect.catchTag('SchemaError', Effect.die),
					),
				})
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => events.length === 1)
})

await test('a login refused with a close code fails at once with the reason', async (t) => {
	const { port, connections } = await serve(t, (socket) => {
		socket.on('message', () => socket.close(4401, 'bad password'))
	})
	const { instance, statuses } = start(
		t,
		withDevice(
			Connection.webSocket({
				client: Device,
				connectTo: address,
				handshake: (session) => Effect.asVoid(session.request('login', { reply: Hello })),
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => statuses.length === 2, 100)
	await wait(700)
	assert.equal(statuses[1][0], Status.AuthenticationFailure)
	assert.match(String(statuses[1][1]), /bad password/)
	assert.equal(connections(), 1)
})

await test('an unusable address is a configuration error that stays out of the log', async (t) => {
	const { instance, statuses, logs } = start(
		t,
		withDevice(
			Connection.webSocket({
				client: Device,
				connectTo: Port.select(() => Option.some('ws://my device/?token=hunter2')),
			}),
		),
	)
	await instance.init({}, true)
	await until(() => statuses.length === 2)
	assert.equal(statuses[1][0], Status.BadConfig)
	assert.doesNotMatch(logs.join() + String(statuses[1][1]), /hunter2|bug in the module/)
})

await test('a refused WebSocket connection says why', async (t) => {
	const { instance, statuses } = start(t, withDevice(Connection.webSocket({ client: Device, connectTo: address })))
	await instance.init({ port: 9, host: 'localhost' }, true)
	await until(() => statuses.length >= 2)
	assert.match(String(statuses[1][1]), /ECONNREFUSED/)
})

await test('a late reply is not mistaken for the next one', async (t) => {
	const { port } = await serve(t, (socket) =>
		socket.on('message', (data) => {
			assert.ok(Buffer.isBuffer(data))
			const text = JSON.stringify({ hello: 'to ' + data.toString().replaceAll('"', '') })
			void wait(text.includes('slow') ? 120 : 5).then(() => socket.send(text))
		}),
	)
	const results: string[] = []
	const { instance } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const device = yield* Device
				const ask = (command: string) =>
					device.request(command, { reply: Hello, timeout: Duration.millis(80) }).pipe(
						Effect.match({
							onFailure: () => 'failed',
							onSuccess: ({ hello }) => hello,
						}),
						Effect.map((result) => {
							results.push(result)
						}),
					)
				yield* Connection.webSocket({
					client: Device,
					connectTo: address,
					whileConnected: Effect.andThen(ask('slow'), Effect.andThen(ask('b'), ask('c'))),
				})
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => results.length === 3)
	assert.deepEqual(results, ['failed', 'to b', 'to c'])
})

await test('settings saved by the module itself also move the connection', async (t) => {
	const first = await serve(t, () => {})
	const second = await serve(t, () => {})
	let move: Effect.Effect<void, Schema.SchemaError> = Effect.void
	const { instance, statuses } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const settings = yield* Port
				move = settings.update((current) => ({ ...current, port: second.port }))
				yield* Connection.webSocket({ client: Device, connectTo: address })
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
class Speaker extends Rpc.Service<Speaker>()('test/Speaker', {
	format: 'text',
	incoming: Word,
	outgoing: Schema.String,
	heartbeat: { every: Duration.millis(100), command: 'PING' },
}) {}

async function serveTcp(t: TestContext, onConnection: (socket: Socket) => void) {
	const sockets: Socket[] = []
	const server = createServer((socket) => {
		sockets.push(socket)
		socket.on('error', () => {})
		onConnection(socket)
	})
	server.listen(0, '127.0.0.1')
	await once(server, 'listening')
	t.after(() => {
		for (const socket of sockets) {
			socket.destroy()
		}
		server.close()
	})
	const bound = server.address()
	assert.ok(bound && typeof bound === 'object')
	return { port: bound.port, sockets }
}

const speaker = (
	use: (client: (typeof Speaker)['Service']) => Use,
	whileConnected: Effect.Effect<void> = Effect.void,
) =>
	toCompanion({
		config: Port,
		make: Effect.gen(function* () {
			const client = yield* Speaker
			yield* use(client).pipe(Device.provide)
			yield* Connection.tcp({
				client: Speaker,
				connectTo: Port.select(({ host, port }) => Option.some({ host, port: host === 'bad' ? 70000 : port })),
				whileConnected,
			})
		}).pipe(Speaker.provide),
	})

await test('a decoder that throws skips its message and keeps the connection', async (t) => {
	const { port, sockets } = await serveTcp(t, (socket) => {
		socket.write('BANNER\nWORD one\n')
		socket.on('data', () => socket.write('WORD pong\n'))
	})
	const words: { word: string }[] = []
	const { instance, logs } = start(
		t,
		speaker((client) => Effect.asVoid(collect(client.receive(Schema.toType(Word)), words))),
	)
	await instance.init({ port }, true)
	await until(() => words.length > 0)
	assert.deepEqual(words[0], { word: 'one' })
	assert.equal(sockets.length, 1)
	assert.equal(logs.filter((line) => line.startsWith('error') && line.includes('decoder')).length, 1)
})

await test('a heartbeat notices a device that stopped reading while a large write is blocked', async (t) => {
	const { port, sockets } = await serveTcp(t, (socket) => socket.pause())
	const { instance, statuses } = start(
		t,
		speaker((client) =>
			client
				.send('x'.repeat(20_000_000))
				.pipe(Effect.ignore, Effect.delay(Duration.millis(60)), Effect.forkScoped, Effect.asVoid),
		),
	)
	await instance.init({ port }, true)
	await until(() => sockets.length > 1)
	assert.ok(statuses.some(([, message]) => message === 'The device stopped responding.'))
})

await test('an invalid TCP port waits for new settings', async (t) => {
	const { instance, statuses } = start(
		t,
		speaker(() => Effect.void),
	)
	await instance.init({ host: 'bad' }, true)
	await until(() => statuses.length === 2)
	await wait(700)
	assert.deepEqual(statuses.slice(1), [[Status.BadConfig, 'Port must be between 1 and 65535']])
})

await test('an action keeps running when its controls are rebuilt', async (t) => {
	const names = await Effect.runPromise(SubscriptionRef.make('first'))
	const finished: string[] = []
	const { instance, logs, press } = start(
		t,
		toCompanion({
			config: Port,
			make: Domain.mount([
				Domain.dynamic(SubscriptionRef.changes(names), (name) =>
					Domain.define({
						name: 'Route',
						variables: Schema.Struct({}),
						actions: { route: { name, options: Schema.Struct({}) } },
						feedbacks: {},
						handlers: () =>
							Effect.succeed({
								actions: {
									route: () =>
										Effect.sleep(Duration.millis(80)).pipe(
											Effect.map(() => {
												finished.push(name)
											}),
										),
								},
								feedbacks: {},
							}),
					}),
				),
			]),
		}),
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
	const { port } = await serve(t, (socket) => {
		socket.send('{"level":1}')
		socket.send('{"hello":"greeting"}')
		socket.on('message', () => {
			socket.send('{"hello":"reply"}')
			void wait(150).then(() => socket.send('{"hello":"pushed"}'))
		})
	})
	const seen: unknown[] = []
	const { instance, statuses } = start(
		t,
		withDevice(
			Connection.webSocket({
				client: Device,
				connectTo: address,
				handshakeTimeout: Duration.seconds(30),
				handshake: Effect.fn('Test.login')(function* (session) {
					seen.push((yield* session.next(Hello)).hello)
					seen.push((yield* session.next(Level)).level)
					seen.push((yield* session.request('login', { reply: Hello })).hello)
					seen.push((yield* session.next(Hello)).hello)
				}),
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => statuses.length === 2)
	assert.deepEqual(seen, ['greeting', 1, 'reply', 'pushed'])
	assert.equal(statuses[1][0], Status.Ok)
})

await test('a login that never finishes says so', async (t) => {
	const { port } = await serve(t, () => {})
	const { instance, statuses } = start(
		t,
		withDevice(
			Connection.webSocket({
				client: Device,
				connectTo: address,
				handshakeTimeout: Duration.millis(50),
				handshake: () => Effect.never,
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => statuses.length >= 2)
	assert.deepEqual(statuses[1], [Status.ConnectionFailure, 'The login did not finish within 50ms.'])
})

await test('messages a module does not know are warned about once', async (t) => {
	const { port } = await serve(t, (socket) => {
		for (let meter = 0; meter < 200; meter++) {
			socket.send(JSON.stringify({ meter }))
		}
		socket.send('{"level":1}')
	})
	const levels: { level: number }[] = []
	const { instance, logs } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const device = yield* Device
				yield* collect(device.receive(Level), levels)
				yield* Connection.webSocket({ client: Device, connectTo: address })
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => levels.length === 1)
	assert.equal(logs.filter((line) => line.startsWith('warn')).length, 1)
})

await test('when one of two connections closes, commands go to the other', async (t) => {
	const received: string[] = []
	const peers: WebSocket[] = []
	const serveNamed = (name: string) =>
		serve(t, (socket) => {
			peers.push(socket)
			socket.on('message', () => received.push(name))
		})
	const main = await serveNamed('main')
	const backup = await serveNamed('backup')
	let send: Effect.Effect<void, ConnectionError | Schema.SchemaError> = Effect.void
	const { instance } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const device = yield* Device
				send = device.send('x')
				yield* Connection.webSocket({
					client: Device,
					connectTo: Port.select(() => Option.some(`ws://127.0.0.1:${main.port}`)),
				})
				yield* Effect.sleep(Duration.millis(100))
				yield* Connection.webSocket({
					client: Device,
					connectTo: Port.select(({ port }) =>
						port === 1 ? Option.some(`ws://127.0.0.1:${backup.port}`) : Option.none(),
					),
				})
			}),
		),
	)
	await instance.init({}, true)
	await until(() => peers.length === 2)
	await wait(50)
	await instance.configUpdated({ port: 2 })
	await Effect.runPromise(send)
	await until(() => received.length === 1)
	assert.deepEqual(received, ['main'])
})

await test('a crash in the recording hook is logged', async (t) => {
	const { instance, logs } = start(
		t,
		toCompanion({
			config: Port,
			make: Effect.succeed({ recording: () => Effect.die(new Error('Recorder broke')) }),
		}),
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
	const { instance, statuses, saved } = start(
		t,
		toCompanion({
			config: Settings,
			make: Effect.gen(function* () {
				const settings = yield* Settings
				discover = settings.update((current) => ({ ...current, inputs: ['cam2'] }))
			}),
		}),
	)
	const config = { inputs: ['cam1'], input: 'cam1', channel: 'cam1-2' }
	await instance.init(config, false)
	assert.deepEqual(statuses, [[Status.Ok, null]])
	await Effect.runPromise(discover)
	assert.deepEqual(saved, [{ ...config, inputs: ['cam2'] }])
})

await test('timed-out requests leave nothing behind, and pending ones end with their session', async (t) => {
	const { port } = await serve(t, (socket) =>
		socket.on('message', (data) => {
			assert.ok(Buffer.isBuffer(data))
			if (!data.toString().includes('silent')) {
				socket.send('{"hello":"x"}')
			}
		}),
	)
	const results: string[] = []
	let ask: (command: string, timeout: Duration.Duration) => Effect.Effect<string> = () => Effect.succeed('')
	const { instance, statuses, logs } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const device = yield* Device
				ask = (command, timeout) =>
					device
						.request(command, { reply: Hello, timeout })
						.pipe(Effect.match({ onFailure: ({ message }) => message, onSuccess: ({ hello }) => hello }))
				yield* Connection.webSocket({ client: Device, connectTo: address })
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => statuses.length === 2)
	for (let attempt = 0; attempt < 3; attempt++) {
		await Effect.runPromise(ask('silent', Duration.millis(20)))
	}
	const before = performance.now()
	for (let attempt = 0; attempt < 400; attempt++) {
		results.push(await Effect.runPromise(ask('fast', Duration.seconds(5))))
	}
	assert.ok(performance.now() - before < 900, 'Requests stalled')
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
	const { port } = await serve(t, (socket) => {
		for (let level = 0; level < total; level++) {
			socket.send(JSON.stringify({ level }))
		}
	})
	const levels: { level: number }[] = []
	const { instance } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const device = yield* Device
				yield* collect(device.receive(Level), levels)
				yield* Connection.webSocket({
					client: Device,
					connectTo: address,
					handshake: (session) => Effect.asVoid(session.next(Schema.Struct({ level: Schema.Literal(5) }))),
					whileConnected: Effect.sleep(Duration.millis(5)),
				})
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => levels.length === total - 1)
	assert.ok(levels.every(({ level }, index) => level === (index < 5 ? index : index + 1)))
})

await test('child fibers started in whileConnected live exactly as long as the connection', async (t) => {
	const peers: WebSocket[] = []
	const { port } = await serve(t, (socket) => peers.push(socket))
	let ticks = 0
	let running = 0
	const { instance } = start(
		t,
		withDevice(
			Connection.webSocket({
				client: Device,
				connectTo: address,
				whileConnected: Effect.sync(() => {
					running++
				}).pipe(
					Effect.andThen(
						Effect.sync(() => ticks++).pipe(
							Effect.andThen(Effect.sleep(Duration.millis(5))),
							Effect.forever,
						),
					),
					Effect.ensuring(
						Effect.sync(() => {
							running--
						}),
					),
					Effect.forkChild,
					Effect.asVoid,
				),
			}),
		),
	)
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
	const values: Record<string, unknown> = {}
	const { instance, press } = start(
		t,
		toCompanion({
			config: Port,
			make: Domain.mount([
				Domain.dynamic(SubscriptionRef.changes(names), (name) =>
					Domain.define({
						name: 'Route',
						variables: Schema.Struct({ label: Schema.String }),
						actions: { route: { name, options: Schema.Struct({}) } },
						feedbacks: {},
						handlers: ({ publish }) =>
							Effect.succeed({
								reactions: [publish({ label: name })],
								actions: {
									route: () =>
										Effect.andThen(Effect.sleep(Duration.millis(60)), publish({ label: name })),
								},
								feedbacks: {},
							}),
					}),
				),
			]),
		}),
		values,
	)
	await instance.init({}, true)
	await wait(20)
	const running = press('route')
	await Effect.runPromise(SubscriptionRef.set(names, 'new'))
	await running
	assert.equal(values.label, 'new')
})

await test('a form save that finishes late does not undo a newer save by the module', async (t) => {
	const a = await serve(t, () => {})
	const b = await serve(t, () => {})
	const c = await serve(t, () => {})
	let save: Effect.Effect<void, Schema.SchemaError> = Effect.void
	const { instance, statuses } = start(
		t,
		withDevice(
			Effect.gen(function* () {
				const settings = yield* Port
				save = settings.update((current) => ({ ...current, port: c.port }))
				// Listeners run in order, so this one delays the connection behind it.
				yield* settings.onConfigure(() => Effect.sleep(Duration.millis(80)))
				yield* Connection.webSocket({ client: Device, connectTo: address })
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
	const { port } = await serve(t, (socket) => socket.close(4401, 'No access'))
	const { instance, statuses } = start(
		t,
		withDevice(
			Connection.webSocket({
				client: Device,
				connectTo: address,
				handshake: () => Effect.sleep(Duration.seconds(5)),
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => statuses.length === 2, 100)
	assert.equal(statuses[1][0], Status.AuthenticationFailure)
})

await test('a refusal that arrives just before the connection closes still counts', async (t) => {
	const { port } = await serve(t, (socket) => {
		socket.send('{"hello":"denied"}')
		socket.close(1000)
	})
	const { instance, statuses } = start(
		t,
		withDevice(
			Connection.webSocket({
				client: Device,
				connectTo: address,
				handshake: Effect.fn('Test.login')(function* (session) {
					const { hello } = yield* session.next(Hello)
					yield* Effect.sleep(Duration.millis(10))
					return yield* new ConnectionError({ kind: 'authentication', message: hello })
				}),
			}),
		),
	)
	await instance.init({ port }, true)
	await until(() => statuses.length === 2)
	assert.deepEqual(statuses[1], [Status.AuthenticationFailure, 'denied'])
})

await test('a decoder that keeps throwing is reported once', async (t) => {
	const { port } = await serveTcp(t, (socket) => {
		socket.write('BANNER\n'.repeat(50) + 'WORD one\n')
		socket.on('data', () => socket.write('WORD pong\n'))
	})
	const words: { word: string }[] = []
	const { instance, logs } = start(
		t,
		speaker((client) => Effect.asVoid(collect(client.receive(Schema.toType(Word)), words))),
	)
	await instance.init({ port }, true)
	await until(() => words.length > 0)
	assert.equal(logs.filter((line) => line.startsWith('error')).length, 1)
})
