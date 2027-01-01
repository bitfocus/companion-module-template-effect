import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test, type TestContext } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { Deferred, Duration, Effect, Redacted, Schema, SchemaTransformation, Stream } from 'effect'
import { WebSocketServer, type WebSocket } from 'ws'
import {
	ConnectionError,
	Domain,
	Field,
	Module,
	Rpc,
	Session,
	Status,
	Transport,
	domain,
} from '../src/module-api/index.ts'
import { webSocketTransport } from '../src/module-api/connection.ts'
import type { ModuleContext } from '../src/module-api/module-context.ts'
import { messageSplitter } from '../src/module-api/tcp.ts'
import { toCompanion, type Runtime } from '../src/module-api/instance.ts'
import { startModule, tcpServer, until, webSocketServer } from './harness.ts'

const LoginResult = Schema.Struct({ login: Schema.Boolean })
const Reply = Schema.Struct({ seq: Schema.Int, value: Schema.String })
const Level = Schema.Struct({ level: Schema.Int })
const Command = Schema.Struct({
	op: Schema.String,
	seq: Schema.optionalKey(Schema.Int),
	password: Schema.optionalKey(Schema.String),
})
const ConfigValues = Module.configValues(
	Effect.succeed(
		Schema.Struct({
			port: Field.integer({ label: 'Port', min: 1, max: 65535, default: 1 }),
			password: Field.secret({ label: 'Password' }),
		}),
	),
)

const protocol = {
	connect: ConfigValues.read(({ port }) => Transport.webSocket(`ws://127.0.0.1:${port}`)),
	incoming: Schema.Union([LoginResult, Reply, Level]),
	outgoing: Command,
}
class Mixer extends Rpc.Session<Mixer>()('test/Mixer', protocol) {}

type Make = Effect.Effect<void, never, Runtime | (typeof ConfigValues)['Identifier']>
const start = (t: TestContext, make: Make) => startModule(t, toCompanion({ config: ConfigValues, make }))

const listenTo = (socket: WebSocket, handle: (command: typeof Command.Type) => void) =>
	socket.on('message', (data) =>
		handle(Schema.decodeSync(Schema.fromJsonString(Command))(Buffer.isBuffer(data) ? data.toString() : '')),
	)

await test('a login runs before the session, and messages that arrive with the reply are not lost', async (t) => {
	const levels: string[] = []
	const passwords: unknown[] = []
	const { port } = await webSocketServer(t, (socket) =>
		listenTo(socket, ({ op, password }) => {
			passwords.push([op, password])
			socket.send('{"level":1}')
			socket.send('{"login":true}')
			socket.send('{"level":2}')
		}),
	)
	const offline: string[] = []
	const firmware: string[] = []
	// What another domain would see while the login is still running.
	let sendEarly: Effect.Effect<string, never, ModuleContext> = Effect.succeed('')
	class Guarded extends Rpc.Session<Guarded>()('test/Guarded', {
		...protocol,
		dependsOn: ConfigValues.read(({ password }) => password),
		login: Effect.fn('Test.login')(function* (session) {
			offline.push(yield* Effect.suspend(() => sendEarly))
			const password = yield* ConfigValues.read((config) => Redacted.value(config.password))
			const { login } = yield* session.request({ op: 'login', password }, { reply: LoginResult })
			if (!login) {
				return yield* new ConnectionError({ kind: 'authentication', message: 'Wrong password' })
			}
			return { firmware: '1.2' }
		}),
	}) {}
	sendEarly = Guarded.send({ op: 'early' }).pipe(
		Effect.match({ onFailure: ({ message }) => message, onSuccess: () => 'sent' }),
	)
	const note = (name: string) =>
		Stream.runForEach(({ level }: typeof Level.Type) => Effect.sync(() => levels.push(name + level)))
	const always = domain({ name: 'Always', reactions: [Guarded.receive(Level).pipe(note('always '))] })
	const during = Effect.gen(function* () {
		const session = yield* Guarded
		firmware.push(session.login.firmware)
		return domain({ name: 'During', reactions: [session.receive(Level).pipe(note('session '))] })
	})
	const make = Effect.all([Domain.mount([always]), Session.supervise({ rpc: Guarded, domains: [during] })], {
		discard: true,
	})
	const { instance, statuses } = start(t, make)
	await instance.init({ port }, true, { password: 'secret' })
	await until(() => levels.length === 4)
	assert.deepEqual(levels.toSorted(), ['always 1', 'always 2', 'session 1', 'session 2'])
	assert.deepEqual(passwords, [['login', 'secret']])
	assert.deepEqual(offline, ['The device is disconnected.'])
	assert.deepEqual(firmware, ['1.2'])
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
	const { port } = await webSocketServer(t, (socket) => {
		connections++
		listenTo(socket, () => socket.send('{"login":false}'))
	})
	class Denied extends Rpc.Session<Denied>()('test/Denied', {
		...protocol,
		login: Effect.fn('Test.login')(function* (session) {
			yield* session.send({ op: 'login' })
			if (!(yield* session.next(LoginResult)).login) {
				return yield* new ConnectionError({ kind: 'authentication', message: 'Wrong password' })
			}
		}),
	}) {}
	const early = Effect.sync(() => assert.fail('Started without a login'))
	const make = Session.supervise({ rpc: Denied, domains: [early] })
	const { instance, statuses } = start(t, make)
	await instance.init({ port }, true)
	await until(() => statuses.length === 2)
	await wait(800)
	assert.deepEqual(statuses.at(-1), [Status.AuthenticationFailure, 'Wrong password'])
	assert.equal(connections, 1)
})

await test('requests match replies by ID, keep their order without one, and fail when the connection drops', async (t) => {
	const waiting: number[] = []
	const { port } = await webSocketServer(t, (socket) => {
		socket.send('{"level":0}')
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
		})
	})
	const results: unknown[] = []
	const done = await Effect.runPromise(Deferred.make<void>())
	const swap = (seq: number) =>
		Mixer.request({ op: 'swap', seq }, { reply: Reply, matching: (reply) => reply.seq === seq })
	const ask = (op: string) => Mixer.request({ op }, { reply: Reply })
	const exercise = Effect.gen(function* () {
		const swapped = yield* Effect.all([swap(1), swap(2)], { concurrency: 'unbounded' })
		const ordered = yield* Effect.all([ask('slow'), ask('fast')], { concurrency: 'unbounded' })
		results.push(...[...swapped, ...ordered].map(({ value }) => value))
		const silent = Mixer.request({ op: 'silent' }, { reply: Reply, timeout: Duration.millis(40) })
		results.push((yield* Effect.flip(silent)).message)
		results.push((yield* Effect.flip(ask('drop'))).message)
		yield* Deferred.succeed(done, undefined)
	}).pipe(Effect.catchCause((cause) => Effect.logError('Failed', cause)))
	// Started once, by a domain that outlives the session.
	const connected = domain({
		name: 'Exercise',
		reactions: [Mixer.receive(Level).pipe(Stream.take(1), Stream.runDrain, Effect.andThen(exercise))],
	})
	const make = Effect.all([Domain.mount([connected]), Session.supervise({ rpc: Mixer })], { discard: true })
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

await test('a domain can ask for the state of the session while it starts', async (t) => {
	const { port } = await webSocketServer(t, (socket) =>
		listenTo(socket, () => {
			socket.send('{"level":5}')
			socket.send('{"seq":1,"value":"ready"}')
		}),
	)
	const events: unknown[] = []
	const loading = Effect.gen(function* () {
		const session = yield* Mixer
		const { value } = yield* session.request({ op: 'state' }, { reply: Reply }).pipe(Effect.orDie)
		events.push(value)
		return domain({
			name: 'Loading',
			reactions: [
				session.receive(Level).pipe(Stream.runForEach(({ level }) => Effect.sync(() => events.push(level)))),
			],
		})
	})
	const make = Session.supervise({ rpc: Mixer, domains: [loading] })
	const { instance } = start(t, make)
	await instance.init({ port }, true)
	await until(() => events.length === 2)
	assert.deepEqual(events, ['ready', 5])
})

await test('a stuck subscriber loses its oldest messages without stopping the others', async (t) => {
	const total = 2000
	const { port } = await webSocketServer(t, (socket) => {
		for (let level = 1; level <= total; level++) {
			socket.send(JSON.stringify({ level }))
		}
	})
	const seen: number[] = []
	const both = domain({
		name: 'Both',
		reactions: [
			Mixer.receive(Level).pipe(Stream.runForEach(() => Effect.never)),
			Mixer.receive(Level).pipe(Stream.runForEach(({ level }) => Effect.sync(() => seen.push(level)))),
		],
	})
	const make = Effect.all([Domain.mount([both]), Session.supervise({ rpc: Mixer })], { discard: true })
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
	class Bearer extends Rpc.Session<Bearer>()('test/Bearer', {
		...protocol,
		connect: ConfigValues.read(({ port, password }) =>
			Transport.webSocket({
				url: `ws://127.0.0.1:${port}`,
				headers: { authorization: 'Bearer ' + Redacted.value(password) },
			}),
		),
	}) {}
	const make = Session.supervise({ rpc: Bearer })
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
	const { port } = await webSocketServer(t, (socket) => peers.push(socket))
	class Pinged extends Rpc.Session<Pinged>()('test/Pinged', {
		...protocol,
		connect: ConfigValues.read((config) =>
			webSocketTransport(`ws://127.0.0.1:${config.port}`, Duration.millis(300)),
		),
	}) {}
	const make = Session.supervise({ rpc: Pinged })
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
class Amplifier extends Rpc.Session<Amplifier>()('test/Amplifier', {
	connect: ConfigValues.read(({ port }) => Transport.tcp({ host: '127.0.0.1', port })),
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
	const following = domain({
		name: 'Following',
		reactions: [
			Amplifier.receive(Schema.toType(Volume)).pipe(
				Stream.runForEach(({ volume }) => Effect.sync(() => volumes.push(volume))),
			),
		],
	})
	const setting = domain({ name: 'Setting', reactions: [Amplifier.send('SET 7')] })
	const make = Effect.all([Domain.mount([following]), Session.supervise({ rpc: Amplifier, domains: [setting] })], {
		discard: true,
	})
	const { instance, statuses, logs } = start(t, make)
	await instance.init({ port }, true)
	await until(() => volumes.length === 3)
	assert.deepEqual(volumes, [1, 2, 7])
	assert.deepEqual(commands, ['SET 7'])
	assert.equal(logs.filter((line) => line.includes('invalid device message')).length, 1)
	await wait(1000)
	assert.equal(sockets.length, 1)
	answering = false
	await until(() => sockets.length === 2)
	assert.ok(statuses.some(([, message]) => message === 'The device stopped responding.'))
})

await test('a refused TCP connection says why and keeps retrying', async (t) => {
	const make = Session.supervise({ rpc: Amplifier })
	const { instance, statuses } = start(t, make)
	await instance.init({ port: 9 }, true)
	await until(() => statuses.length >= 4)
	assert.match(String(statuses[1][1]), /ECONNREFUSED/)
	assert.equal(statuses[2][0], Status.Connecting)
})

await test('a heartbeat that is answered like a request never takes its reply', async (t) => {
	const order: string[] = []
	const { port } = await webSocketServer(t, (socket) =>
		listenTo(socket, ({ op }) => {
			order.push(op)
			// Every reply looks the same, except for what it says about the last command.
			void wait(op === 'ping' ? 30 : 5).then(() => socket.send(JSON.stringify({ login: op === 'change' })))
		}),
	)
	class Plain extends Rpc.Session<Plain>()('test/Plain', {
		...protocol,
		heartbeat: { every: Duration.millis(50), command: { op: 'ping' }, reply: LoginResult },
	}) {}
	const answers: boolean[] = []
	const change = Plain.request({ op: 'change' }, { reply: LoginResult }).pipe(
		Effect.tap(({ login }) => Effect.sync(() => answers.push(login))),
		Effect.andThen(Effect.sleep(Duration.millis(7))),
		Effect.repeat({ times: 30 }),
		Effect.orDie,
	)
	const changer = Effect.gen(function* () {
		yield* Plain
		return domain({ name: 'Changer', reactions: [Effect.asVoid(change)] })
	})
	const { instance, statuses } = start(t, Session.supervise({ rpc: Plain, domains: [changer] }))
	await instance.init({ port }, true)
	await until(() => answers.length === 31, 500)
	assert.ok(answers.every(Boolean))
	assert.ok(order.filter((op) => op === 'ping').length > 3)
	assert.equal(statuses.at(-1)?.[0], Status.Ok)
})

await test('a session domain hears the first message, however its streams are put together', async (t) => {
	const { port } = await webSocketServer(t, (socket) => socket.send('{"level":1}'))
	class Plain extends Rpc.Session<Plain>()('test/First', protocol) {}
	const seen: string[] = []
	// Each of these starts listening in a fiber of its own, and some of them in one inside another.
	const ways: Record<string, <A>(stream: Stream.Stream<A>) => Stream.Stream<A>> = {
		plain: (stream) => stream,
		debounce: (stream) => stream.pipe(Stream.debounce(Duration.millis(5))),
		merge: (stream) => Stream.merge(stream, Stream.never),
		buffer: (stream) => stream.pipe(Stream.buffer({ capacity: 4 })),
		nested: (stream) =>
			Stream.merge(Stream.never, Stream.merge(Stream.never, stream.pipe(Stream.buffer({ capacity: 4 })))).pipe(
				Stream.debounce(Duration.millis(5)),
			),
	}
	const first = Effect.gen(function* () {
		const session = yield* Plain
		// The message is there before the domain is.
		yield* Effect.sleep(Duration.millis(50))
		return domain({
			name: 'First',
			reactions: Object.entries(ways).map(([name, way]) =>
				way(session.receive(Level)).pipe(Stream.runForEach(() => Effect.sync(() => seen.push(name)))),
			),
		})
	})
	const { instance } = start(t, Session.supervise({ rpc: Plain, domains: [first] }))
	await instance.init({ port }, true)
	await until(() => seen.length >= 1)
	await wait(100)
	assert.deepEqual(seen.toSorted(), Object.keys(ways).toSorted())
})
