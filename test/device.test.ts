import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createServer, type Socket } from 'node:net'
import { test, type TestContext } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { Deferred, Duration, Effect, Option, Redacted, Schema, SchemaTransformation, Stream } from 'effect'
import { WebSocketServer, type WebSocket } from 'ws'
import { Connection, ConnectionError, Field, Module, Rpc, Status, webSocketTransport } from '../src/module-api/index.ts'
import { messageSplitter } from '../src/module-api/tcp.ts'
import { toCompanion, type Runtime } from '../src/module-api/instance.ts'

const LoginResult = Schema.Struct({ login: Schema.Boolean })
const Reply = Schema.Struct({ seq: Schema.Int, value: Schema.String })
const Level = Schema.Struct({ level: Schema.Int })
const Command = Schema.Struct({
	op: Schema.String,
	seq: Schema.optionalKey(Schema.Int),
	password: Schema.optionalKey(Schema.String),
})
class Mixer extends Rpc.Service<Mixer>()('test/Mixer', {
	incoming: Schema.Union([LoginResult, Reply, Level]),
	outgoing: Command,
}) {}

const ConfigValues = Module.configValues(
	Effect.succeed(
		Schema.Struct({
			port: Field.integer({ label: 'Port', min: 1, max: 65535, default: 1 }),
			password: Field.secret({ label: 'Password' }),
		}),
	),
)

async function until(check: () => boolean) {
	for (let attempt = 0; attempt < 300 && !check(); attempt++) {
		await wait(10)
	}
	assert.ok(check(), 'Timed out')
}

type Make = Effect.Effect<void, never, Runtime | (typeof ConfigValues)['Identifier']>
function start(t: TestContext, make: Make) {
	const { Instance } = toCompanion({ config: ConfigValues, make })
	const statuses: unknown[][] = []
	const logs: string[] = []
	const instance = new Instance({
		_isInstanceContext: true,
		id: 'one',
		label: 'demo',
		setActionDefinitions() {},
		setFeedbackDefinitions() {},
		setVariableDefinitions() {},
		setVariableValues() {},
		setPresetDefinitions() {},
		updateStatus: (...report: unknown[]) => statuses.push(report),
	})
	t.after(() => instance.destroy())
	t.mock.method(instance, 'log', (level: string, message: string) => logs.push(level + ' ' + message))
	return { instance, statuses, logs }
}

async function webSocketServer(t: TestContext, onConnection: (socket: WebSocket, headers: object) => void) {
	const server = new WebSocketServer({ port: 0, host: '127.0.0.1' })
	server.on('connection', (socket, request) => onConnection(socket, request.headers))
	await once(server, 'listening')
	t.after(() => {
		for (const client of server.clients) {
			client.terminate()
		}
		server.close()
	})
	const address = server.address()
	assert.ok(address && typeof address === 'object')
	return address.port
}

async function tcpServer(t: TestContext, onConnection: (socket: Socket) => void) {
	const sockets = new Set<Socket>()
	const server = createServer((socket) => {
		sockets.add(socket)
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
	const address = server.address()
	assert.ok(address && typeof address === 'object')
	return { port: address.port, sockets }
}

const listenTo = (socket: WebSocket, handle: (command: typeof Command.Type) => void) =>
	socket.on('message', (data) =>
		handle(Schema.decodeSync(Schema.fromJsonString(Command))(Buffer.isBuffer(data) ? data.toString() : '')),
	)

await test('a login runs before the session, and messages that arrive with the reply are not lost', async (t) => {
	const levels: string[] = []
	const passwords: unknown[] = []
	const port = await webSocketServer(t, (socket) =>
		listenTo(socket, ({ op, password }) => {
			passwords.push([op, password])
			socket.send('{"level":1}')
			socket.send('{"login":true}')
			socket.send('{"level":2}')
		}),
	)
	const offline: string[] = []
	const make = Effect.gen(function* () {
		const mixer = yield* Mixer
		const follow = (name: string) =>
			mixer.receive(Level).pipe(
				Stream.runForEach(({ level }) => Effect.sync(() => levels.push(name + level))),
				Effect.forkScoped({ startImmediately: true }),
			)
		yield* follow('always ')
		yield* Connection.webSocket({
			client: Mixer,
			connectTo: ConfigValues.select(({ port, password }) =>
				Option.some({ url: `ws://127.0.0.1:${port}`, password }),
			),
			handshake: Effect.fn('Test.login')(function* (session, { password }) {
				offline.push((yield* Effect.flip(mixer.send({ op: 'early' })).pipe(Effect.orDie)).message)
				const { login } = yield* session.request(
					{ op: 'login', password: Redacted.value(password) },
					{ reply: LoginResult },
				)
				if (!login) {
					return yield* new ConnectionError({ kind: 'authentication', message: 'Wrong password' })
				}
			}),
			whileConnected: follow('session '),
		})
	}).pipe(Mixer.provide)
	const { instance, statuses } = start(t, make)
	await instance.init({ port }, true, { password: 'secret' })
	await until(() => levels.length === 4)
	assert.deepEqual(levels.toSorted(), ['always 1', 'always 2', 'session 1', 'session 2'])
	assert.deepEqual(passwords, [['login', 'secret']])
	assert.deepEqual(offline, ['The device is disconnected.'])
	assert.deepEqual(
		statuses.map(([status]) => status),
		[Status.Connecting, Status.Ok],
	)
	await instance.configUpdated({ port }, { password: 'changed' })
	await until(() => passwords.length === 2)
	assert.deepEqual(passwords[1], ['login', 'changed'])
})

await test('a rejected login stops retrying and reports an authentication failure', async (t) => {
	let connections = 0
	const port = await webSocketServer(t, (socket) => {
		connections++
		listenTo(socket, () => socket.send('{"login":false}'))
	})
	const make = Connection.webSocket({
		client: Mixer,
		connectTo: ConfigValues.select((config) => Option.some(`ws://127.0.0.1:${config.port}`)),
		handshake: Effect.fn('Test.login')(function* (session) {
			yield* session.send({ op: 'login' })
			if (!(yield* session.next(LoginResult)).login) {
				return yield* new ConnectionError({ kind: 'authentication', message: 'Wrong password' })
			}
		}),
		whileConnected: Effect.sync(() => assert.fail('Mounted without a login')),
	}).pipe(Mixer.provide)
	const { instance, statuses } = start(t, make)
	await instance.init({ port }, true)
	await until(() => statuses.length === 2)
	await wait(800)
	assert.deepEqual(statuses.at(-1), [Status.AuthenticationFailure, 'Wrong password'])
	assert.equal(connections, 1)
})

await test('requests match replies by ID, keep their order without one, and fail when the connection drops', async (t) => {
	const waiting: number[] = []
	const port = await webSocketServer(t, (socket) =>
		listenTo(socket, ({ op, seq }) => {
			if (op === 'drop') {
				socket.terminate()
			} else if (op === 'swap') {
				waiting.push(seq ?? 0)
				if (waiting.length === 2) {
					for (const next of waiting.toReversed()) {
						socket.send(JSON.stringify({ seq: next, value: 'reply ' + next }))
					}
				}
			} else if (op !== 'silent') {
				void wait(op === 'slow' ? 30 : 0).then(() => socket.send(JSON.stringify({ seq: 0, value: op })))
			}
		}),
	)
	const results: unknown[] = []
	const done = await Effect.runPromise(Deferred.make<void>())
	const make = Effect.gen(function* () {
		const mixer = yield* Mixer
		const swap = (seq: number) =>
			mixer.request({ op: 'swap', seq }, { reply: Reply, matching: (reply) => reply.seq === seq })
		const ask = (op: string) => mixer.request({ op }, { reply: Reply })
		const exercise = Effect.gen(function* () {
			const swapped = yield* Effect.all([swap(1), swap(2)], { concurrency: 'unbounded' })
			const ordered = yield* Effect.all([ask('slow'), ask('fast')], { concurrency: 'unbounded' })
			results.push(...[...swapped, ...ordered].map(({ value }) => value))
			const silent = mixer.request({ op: 'silent' }, { reply: Reply, timeout: Duration.millis(40) })
			results.push((yield* Effect.flip(silent)).message)
			results.push((yield* Effect.flip(ask('drop'))).message)
			yield* Deferred.succeed(done, undefined)
		}).pipe(Effect.catchCause((cause) => Effect.logError('Failed', cause)))
		const scope = yield* Effect.scope
		let started = false
		yield* Connection.webSocket({
			client: Mixer,
			connectTo: ConfigValues.select((config) => Option.some(`ws://127.0.0.1:${config.port}`)),
			whileConnected: Effect.suspend(() => {
				if (started) {
					return Effect.void
				}
				started = true
				return Effect.asVoid(Effect.forkIn(exercise, scope))
			}),
		})
	}).pipe(Mixer.provide)
	const { instance } = start(t, make)
	await instance.init({ port }, true)
	await Effect.runPromise(Deferred.await(done).pipe(Effect.timeout(Duration.seconds(3))))
	assert.deepEqual(results, [
		'reply 1',
		'reply 2',
		'slow',
		'fast',
		'The device did not reply within 40ms.',
		'The connection closed (code 1006).',
	])
})

await test('a session can ask for its state while it is being mounted', async (t) => {
	const port = await webSocketServer(t, (socket) =>
		listenTo(socket, () => {
			socket.send('{"level":5}')
			socket.send('{"seq":1,"value":"ready"}')
		}),
	)
	const events: unknown[] = []
	const make = Effect.gen(function* () {
		const mixer = yield* Mixer
		yield* Connection.webSocket({
			client: Mixer,
			connectTo: ConfigValues.select((config) => Option.some(`ws://127.0.0.1:${config.port}`)),
			whileConnected: Effect.gen(function* () {
				const { value } = yield* mixer
					.request({ op: 'state' }, { reply: Reply })
					.pipe(Effect.catchTag('SchemaError', Effect.die))
				events.push(value)
				yield* mixer.receive(Level).pipe(
					Stream.runForEach(({ level }) => Effect.sync(() => events.push(level))),
					Effect.forkScoped({ startImmediately: true }),
				)
			}),
		})
	}).pipe(Mixer.provide)
	const { instance } = start(t, make)
	await instance.init({ port }, true)
	await until(() => events.length === 2)
	assert.deepEqual(events, ['ready', 5])
})

await test('a stuck subscriber loses its oldest messages without stopping the others', async (t) => {
	const total = 2000
	const port = await webSocketServer(t, (socket) => {
		for (let level = 1; level <= total; level++) {
			socket.send(JSON.stringify({ level }))
		}
	})
	const seen: number[] = []
	const make = Effect.gen(function* () {
		const mixer = yield* Mixer
		yield* mixer.receive(Level).pipe(
			Stream.runForEach(() => Effect.never),
			Effect.forkScoped({ startImmediately: true }),
		)
		yield* mixer.receive(Level).pipe(
			Stream.runForEach(({ level }) => Effect.sync(() => seen.push(level))),
			Effect.forkScoped({ startImmediately: true }),
		)
		yield* Connection.webSocket({
			client: Mixer,
			connectTo: ConfigValues.select((config) => Option.some(`ws://127.0.0.1:${config.port}`)),
		})
	}).pipe(Mixer.provide)
	const { instance, logs } = start(t, make)
	await instance.init({ port }, true)
	await until(() => seen.length === total)
	assert.deepEqual(
		seen,
		Array.from({ length: total }, (_, index) => index + 1),
	)
	assert.equal(logs.filter((line) => line.includes('stuck or too slow')).length, 1)
})

await test('a refused WebSocket login is an authentication failure, and headers reach the server', async (t) => {
	const headers: unknown[] = []
	const server = new WebSocketServer({
		port: 0,
		host: '127.0.0.1',
		verifyClient: ({ req }, answer) => {
			headers.push(req.headers.authorization)
			answer(req.headers.authorization === 'Bearer right', 401)
		},
	})
	await once(server, 'listening')
	t.after(() => {
		for (const client of server.clients) {
			client.terminate()
		}
		server.close()
	})
	const address = server.address()
	assert.ok(address && typeof address === 'object')
	const make = Connection.webSocket({
		client: Mixer,
		connectTo: ConfigValues.select(({ port, password }) =>
			Option.some({
				url: `ws://127.0.0.1:${port}`,
				headers: { authorization: 'Bearer ' + Redacted.value(password) },
			}),
		),
	}).pipe(Mixer.provide)
	const { instance, statuses } = start(t, make)
	await instance.init({ port: address.port }, true, { password: 'wrong' })
	await until(() => statuses.length === 2)
	await wait(800)
	assert.equal(statuses.at(-1)?.[0], Status.AuthenticationFailure)
	assert.deepEqual(headers, ['Bearer wrong'])
	await instance.configUpdated({ port: address.port }, { password: 'right' })
	await until(() => statuses.at(-1)?.[0] === Status.Ok)
	assert.deepEqual(headers, ['Bearer wrong', 'Bearer right'])
})

await test('a WebSocket that stops answering pings is reported as lost', async (t) => {
	const peers: WebSocket[] = []
	const port = await webSocketServer(t, (socket) => peers.push(socket))
	const make = Effect.gen(function* () {
		const settings = yield* ConfigValues
		const mixer = yield* Mixer
		yield* Connection.mount(
			settings.select((config) => `ws://127.0.0.1:${config.port}`),
			{ session: (url) => Option.some(mixer.session(webSocketTransport(url, Duration.millis(300)))) },
		)
	}).pipe(Mixer.provide)
	const { instance, statuses } = start(t, make)
	await instance.init({ port }, true)
	await until(() => statuses.at(-1)?.[0] === Status.Ok)
	await wait(1000)
	assert.equal(statuses.length, 2)
	peers[0].pause()
	await until(() => statuses.length > 2)
	assert.deepEqual(statuses[2], [Status.ConnectionFailure, 'The device stopped responding.'])
})

await test('messages are split across TCP chunks, including characters and delimiters', () => {
	const split = messageSplitter('\r\n\r\n')
	const bytes = new TextEncoder().encode('Kjøkken\r\n\r\nto\r\nlinjer\r\n\r\nrest')
	const messages = Array.from(bytes, (byte) => split(new Uint8Array([byte])).messages).flat()
	assert.deepEqual(messages, ['Kjøkken', 'to\r\nlinjer'])
	assert.deepEqual(messageSplitter('\n')(new TextEncoder().encode('a\r\n\nb\n')).messages, ['a', 'b'])
})

const Volume = Schema.String.check(Schema.isPattern(/^VOL \d+$/)).pipe(
	Schema.decodeTo(
		Schema.Struct({ volume: Schema.Int }),
		SchemaTransformation.transform({
			decode: (line) => ({ volume: Number(line.slice(4)) }),
			encode: ({ volume }) => 'VOL ' + volume,
		}),
	),
)
const Pong = Schema.Literal('PONG')
class Amplifier extends Rpc.Service<Amplifier>()('test/Amplifier', {
	format: 'text',
	incoming: Schema.Union([Volume, Pong]),
	outgoing: Schema.String,
	heartbeat: { every: Duration.millis(300), command: 'PING' },
}) {}

await test('a line-based TCP device works, and a missing heartbeat reconnects', async (t) => {
	const commands: string[] = []
	let answering = true
	const { port, sockets } = await tcpServer(t, (socket) => {
		socket.write('VOL 1\r\nnonsense\r\nVO')
		socket.write('L 2\r\n')
		socket.on('data', (data) => {
			for (const line of String(data).split('\n').filter(Boolean)) {
				if (line !== 'PING') {
					commands.push(line)
					socket.write(line.replace('SET', 'VOL') + '\n')
				} else if (answering) {
					socket.write('PONG\n')
				}
			}
		})
	})
	const volumes: number[] = []
	const make = Effect.gen(function* () {
		const amplifier = yield* Amplifier
		yield* amplifier.receive(Schema.toType(Volume)).pipe(
			Stream.runForEach(({ volume }) => Effect.sync(() => volumes.push(volume))),
			Effect.forkScoped({ startImmediately: true }),
		)
		yield* Connection.tcp({
			client: Amplifier,
			connectTo: ConfigValues.select((config) => Option.some({ host: '127.0.0.1', port: config.port })),
			whileConnected: amplifier.send('SET 7').pipe(Effect.catch((error) => Effect.logError(error.message))),
		})
	}).pipe(Amplifier.provide)
	const { instance, statuses, logs } = start(t, make)
	await instance.init({ port }, true)
	await until(() => volumes.length === 3)
	assert.deepEqual(volumes, [1, 2, 7])
	assert.deepEqual(commands, ['SET 7'])
	assert.equal(logs.filter((line) => line.includes('invalid device message')).length, 1)
	await wait(1000)
	assert.equal(sockets.size, 1)
	answering = false
	await until(() => sockets.size === 2)
	assert.ok(statuses.some(([, message]) => message === 'The device stopped responding.'))
})

await test('a refused TCP connection says why and keeps retrying', async (t) => {
	const { port } = await tcpServer(t, () => {})
	const make = Connection.tcp({
		client: Amplifier,
		connectTo: ConfigValues.select(() => Option.some({ host: '127.0.0.1', port: port === 9 ? 10 : 9 })),
	}).pipe(Amplifier.provide)
	const { instance, statuses } = start(t, make)
	await instance.init({}, true)
	await until(() => statuses.length >= 4)
	assert.match(String(statuses[1][1]), /ECONNREFUSED/)
	assert.equal(statuses[2][0], Status.Connecting)
})
