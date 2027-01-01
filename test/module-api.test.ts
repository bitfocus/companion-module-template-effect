import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect, Layer, Option, Redacted, Schema, Stream } from 'effect'
import { ModuleContext } from '../src/module-api/module-context.ts'
import { testApi, testModule } from './api.ts'
import ModuleInstance from '../src/entrypoint.ts'
import { InstanceBase } from '@companion-module/base'
import { toCompanion } from '../src/module-api/instance.ts'
import { Json } from '../src/module-api/json.ts'
import {
	ConnectionError,
	Domain,
	Module,
	ModuleApi,
	Field,
	Status,
	Action,
	Value,
	Variables,
	Preset,
} from '../src/module-api/index.ts'
import { mount } from '../src/module-api/domain.ts'

await test('the schema drives form defaults and secret storage', async (t) => {
	const Config = Schema.Struct({
		token: Field.secret({ label: 'Token' }),
		url: Field.text({ label: 'Server' }),
		enabled: Field.checkbox({ label: 'Enabled' }),
	})
	const { Instance } = toCompanion(Module.make({ config: Module.configValues(Effect.succeed(Config)) }))
	const saveConfig = t.mock.fn()
	const instance = new Instance({ _isInstanceContext: true, id: 'one', label: 'example', saveConfig })
	t.after(() => instance.destroy())
	assert.deepEqual(
		instance.getConfigFields().map(({ type, id }) => [id, type]),
		[
			['token', 'secret-text'],
			['url', 'textinput'],
			['enabled', 'checkbox'],
		],
	)
	const program = Effect.gen(function* () {
		const api = yield* ModuleApi
		for (const key of Object.getOwnPropertyNames(InstanceBase.prototype)) {
			// ModuleStatus owns updateStatus.
			if (key !== 'constructor' && key !== 'updateStatus') {
				assert.ok(Object.hasOwn(api, key), `Missing command ${key}`)
			}
		}
		const decode = Json.decode(Config)
		const config = yield* decode({ token: 'private' })
		assert.ok(Redacted.isRedacted(config.token))
		assert.equal(config.url, '')
		assert.equal(config.enabled, false)
		yield* api.saveConfig(Config)(config)
	})
	await Effect.runPromise(program.pipe(Effect.provide(ModuleApi.layer(instance, () => assert.fail()))))
	assert.deepEqual(saveConfig.mock.calls[0].arguments, [{ url: '', enabled: false }, { token: 'private' }])
})

await test('a scoped shared socket streams datagrams, sends packets and leaves the group', async (t) => {
	const sharedUdpSocketHandlers = new Map<string, { receiveSocketMessage(data: unknown): void }>()
	const sharedUdpSocketSend = t.mock.fn(async () => {})
	const sharedUdpSocketLeave = t.mock.fn(async () => {})
	const instance = new ModuleInstance({
		_isInstanceContext: true,
		id: 'one',
		label: 'example',
		sharedUdpSocketHandlers,
		sharedUdpSocketJoin: async () => 'handle',
		sharedUdpSocketLeave,
		sharedUdpSocketSend,
	})
	t.after(() => instance.destroy())
	const program = Effect.gen(function* () {
		const api = yield* ModuleApi
		const socket = yield* api.createSharedUdpSocket('udp4', 5000)
		const handler = sharedUdpSocketHandlers.get('handle')
		assert.ok(handler)
		handler.receiveSocketMessage({ message: Buffer.from('ping'), source: { port: 1234 } })
		const [packet, source] = Option.getOrThrow(yield* Stream.runHead(socket.messages))
		assert.equal(packet.toString(), 'ping')
		yield* socket.send('pong', source.port, '127.0.0.1')
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(ModuleApi.layer(instance, () => assert.fail()))))
	assert.equal(sharedUdpSocketHandlers.size, 0)
	assert.deepEqual(sharedUdpSocketLeave.mock.calls[0].arguments, [{ handleId: 'handle' }])
	assert.deepEqual(sharedUdpSocketSend.mock.calls[0].arguments, [
		{
			handleId: 'handle',
			message: Buffer.from('pong'),
			address: '127.0.0.1',
			port: 1234,
		},
	])
})

await test('value feedbacks validate options, encode the result and retire with their domain', async () => {
	const readout = Domain.make('Readout', {
		feedbacks: [
			Value.make('read', {
				name: 'Read',
				options: Schema.Struct({ channel: Field.integer({ label: 'Channel', min: 1, max: 8, default: 1 }) }),
				result: Schema.BigInt,
				from: ({ channel }) => Stream.make(BigInt(channel)),
			}),
		],
	})
	const event = (channel: number) => ({
		id: 'test',
		controlId: 'button',
		feedbackId: 'read',
		type: 'value' as const,
		options: { channel },
		previousOptions: null,
	})
	const program = Effect.gen(function* () {
		const read = yield* Effect.scoped(
			Effect.gen(function* () {
				const { offer } = yield* readout.install(Effect.void)
				const [[, read]] = (yield* offer).feedbacks
				assert.ok(read && read.type === 'value')
				assert.equal(yield* read.callback(event(2)), '2')
				assert.equal(yield* read.callback(event(9)), null)
				return read
			}),
		)
		assert.equal(yield* read.callback(event(2)), null)
	})
	await Effect.runPromise(
		program.pipe(Effect.scoped, Effect.provideService(ModuleContext, testModule()), Effect.provide(testApi())),
	)
})

await test('domains share one registration and conflicting IDs are rejected', async (t) => {
	const config = Schema.Struct({})
	function bigint(name: string, id: string) {
		return Effect.map(Variables.make(Schema.Struct({ [id]: Schema.BigInt })), (state) =>
			Domain.make(name, {
				variables: state,
				actions: [Action.make(id, { name, run: () => Effect.void })],
				reactions: [state.publish({ [id]: 1n })],
			}),
		)
	}
	const host = {
		_isInstanceContext: true,
		id: 'test',
		label: 'test',
		setVariableDefinitions: t.mock.fn(),
		setActionDefinitions: t.mock.fn(),
		setFeedbackDefinitions: t.mock.fn(),
		setPresetDefinitions: t.mock.fn(),
		setVariableValues: t.mock.fn(),
		updateStatus: t.mock.fn(),
	}
	const audio = bigint('Audio', 'audio')
	const { Instance } = toCompanion(
		Module.make({
			config: Module.configValues(Effect.succeed(config)),
			domains: [audio, bigint('Video', 'video')],
		}),
	)
	const instance = new Instance(host)
	t.after(() => instance.destroy())
	await instance.init({})
	assert.equal(host.setActionDefinitions.mock.callCount(), 1)
	assert.deepEqual(host.setVariableDefinitions.mock.calls[0].arguments, [
		{ audio: { name: 'audio' }, video: { name: 'video' } },
	])
	assert.deepEqual(
		host.setVariableValues.mock.calls.map((call) => call.arguments),
		[[{ audio: '1' }], [{ video: '1' }]],
	)
	const conflict = toCompanion(
		Module.make({
			config: Module.configValues(Effect.succeed(config)),
			domains: [audio, bigint('Video', 'audio')],
		}),
	)
	const duplicate = new conflict.Instance(host)
	t.after(() => duplicate.destroy())
	await assert.rejects(duplicate.init({}), /Duplicate action id "audio"/)
})

await test('mounts merge by scope and a rename refreshes only the remaining presets', async (t) => {
	const controls = (name: string) =>
		Effect.map(Variables.make(Schema.Struct({ [name]: Schema.Int })), (state) => {
			const Press = Action.make(name, { name, run: () => Effect.void })
			return Domain.make(name, {
				variables: state,
				actions: [Press],
				presets: [Preset.make(name, { name, text: state.text(name), press: Press.with() })],
				reactions: [state.publish({ [name]: 0 })],
			})
		})
	const definition = Module.make({
		config: Module.configValues(Effect.succeed(Schema.Struct({}))),
		layer: Layer.effectDiscard(
			Effect.gen(function* () {
				yield* mount([controls('local')])
				yield* Effect.scoped(mount([controls('temporary')]))
			}),
		),
	})
	const { Instance } = toCompanion(definition)
	const host = {
		_isInstanceContext: true,
		id: 'one',
		label: 'first',
		updateStatus() {},
		setActionDefinitions: t.mock.fn(),
		setVariableDefinitions: t.mock.fn(),
		setVariableValues: t.mock.fn(),
		setFeedbackDefinitions: t.mock.fn(),
		setPresetDefinitions: t.mock.fn(),
	}
	const instance = new Instance(host)
	t.after(() => instance.destroy())
	await instance.init({})
	assert.deepEqual(
		host.setVariableDefinitions.mock.calls.map((call) => call.arguments[0]),
		[
			{ local: { name: 'local' } },
			{ local: { name: 'local' }, temporary: { name: 'temporary' } },
			{ local: { name: 'local' } },
		],
	)
	assert.deepEqual(
		host.setVariableValues.mock.calls.map((call) => call.arguments[0]),
		[{ local: 0 }, { temporary: 0 }, { temporary: undefined }],
	)
	const presets = host.setPresetDefinitions.mock
	assert.equal(presets.callCount(), 3)
	assert.partialDeepStrictEqual(presets.calls[2].arguments[1], { local: { style: { text: '$(first:local)' } } })
	host.label = 'second'
	await instance.configUpdated({})
	await instance.configUpdated({})
	assert.equal(presets.callCount(), 4)
	assert.partialDeepStrictEqual(presets.calls[3].arguments[1], { local: { style: { text: '$(second:local)' } } })
	assert.equal(host.setActionDefinitions.mock.callCount(), 3)
	assert.equal(host.setVariableDefinitions.mock.callCount(), 3)
})

await test('native Effect logs preserve severity, annotations, spans and redaction in Companion', async (t) => {
	const { Instance } = toCompanion(
		Module.make({
			config: Module.configValues(Effect.succeed(Schema.Struct({}))),
			layer: Module.http(
				Effect.fn('Test.http')(function* () {
					yield* Effect.logTrace('trace')
					yield* Effect.logDebug('debug')
					yield* Effect.logInfo('online').pipe(
						Effect.annotateLogs({ domain: 'example', secret: Redacted.make('do-not-print') }),
						Effect.withLogSpan('connect'),
					)
					yield* Effect.logWarning('warn')
					yield* Effect.logError('error')
					yield* Effect.logFatal('fatal')
					return { status: 200 }
				}),
			),
		}),
	)
	const host = {
		_isInstanceContext: true,
		id: 'one',
		label: 'example',
		setActionDefinitions() {},
		setFeedbackDefinitions() {},
		setVariableDefinitions() {},
		setPresetDefinitions() {},
		updateStatus() {},
	}
	const instance = new Instance(host)
	t.after(() => instance.destroy())
	const logs: string[][] = []
	t.mock.method(instance, 'log', (level: string, message: string) => {
		logs.push([level, message])
	})
	await instance.init({})
	assert.ok(instance.handleHttpRequest)
	await instance.handleHttpRequest({
		baseUrl: '',
		headers: {},
		hostname: '',
		ip: '',
		method: 'GET',
		originalUrl: '/',
		path: '/',
		query: {},
	})
	assert.deepEqual(
		logs.map(([level]) => level),
		['debug', 'debug', 'info', 'warn', 'error', 'error'],
	)
	assert.match(logs[2][1], /online.*domain=example.*connect=\d+ms/)
	assert.doesNotMatch(logs[2][1], /do-not-print/)
})

await test('device updates change the next form, preserve secrets and reject invalid values atomically', async (t) => {
	const config = Effect.gen(function* () {
		const ports = Field.stored(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 64 })))
		const settings = yield* Module.currentConfig({ ports })
		return Schema.Struct({
			key: Field.secret({ label: 'Key' }),
			ports,
			info: Field.staticText({
				label: 'Ports',
				value: Option.match(settings, {
					onNone: () => 'Waiting',
					onSome: (current) => String(current.ports ?? 0),
				}),
			}),
		})
	})
	const saveConfig = t.mock.fn()
	const ConfigValues = Module.configValues(config)
	const { Instance } = toCompanion({
		config: ConfigValues,
		main: Layer.effectDiscard(
			Effect.gen(function* () {
				const settings = yield* ConfigValues
				const increment = settings.update((current) => ({ ...current, ports: (current.ports ?? 0) + 1 }))
				let discovered = false
				const discover = Effect.fn('Test.discover')(function* () {
					if (discovered) {
						return
					}
					discovered = true
					yield* Effect.all([increment, increment], { concurrency: 'unbounded' }).pipe(Effect.orDie)
					yield* settings.update((current) => ({ ...current })).pipe(Effect.orDie)
					assert.ok(yield* Effect.isFailure(settings.update((current) => ({ ...current, ports: -1 }))))
					assert.equal(Option.getOrThrow(yield* settings.get).ports, 2)
				})
				yield* settings.onConfigure(discover)
			}),
		),
	})
	const instance = new Instance({
		_isInstanceContext: true,
		id: 'device',
		label: 'Device',
		saveConfig,
		updateStatus() {},
	})
	t.after(() => instance.destroy())
	const fields = () =>
		instance.getConfigFields().map((field) => (field.type === 'static-text' ? field.value : field.id))
	assert.deepEqual(fields(), ['key', 'Waiting'])
	await instance.init({}, true, { key: 'private' })
	assert.deepEqual(fields(), ['key', '2'])
	assert.deepEqual(
		saveConfig.mock.calls.map((call) => call.arguments),
		[
			[{ ports: 1 }, undefined],
			[{ ports: 2 }, undefined],
		],
	)
	await instance.configUpdated({ ports: 1 }, { key: 'updated' })
	assert.deepEqual(fields(), ['key', '2'])
})

await test('the generated port limit applies to the editor, host edits and module saves per instance', async (t) => {
	const config = Effect.gen(function* () {
		const ports = Field.stored(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 64 })))
		const current = yield* Module.currentConfig({ ports })
		const max = Option.isSome(current) ? (current.value.ports ?? 64) : 64
		return Schema.Struct({
			ports,
			input: Field.integer({ label: 'Input', min: 1, max, default: 1 }),
		})
	})
	const ConfigValues = Module.configValues(config)
	const accepted: number[] = []
	const { Instance } = toCompanion({
		config: ConfigValues,
		main: Layer.effectDiscard(
			Effect.gen(function* () {
				const settings = yield* ConfigValues
				const setPorts = (ports: number) =>
					settings.update((current) => ({ ...current, ports })).pipe(Effect.orDie)
				let limited = false
				yield* settings.onConfigure(
					Option.match({
						onNone: () => setPorts(64),
						onSome: Effect.fn('Test.configure')(function* ({ input }) {
							if (!limited) {
								limited = true
								yield* setPorts(4)
								assert.ok(
									yield* Effect.isFailure(settings.update((current) => ({ ...current, input: 5 }))),
								)
							}
							accepted.push(input)
						}),
					}),
				)
			}),
		),
	})
	const saveConfig = t.mock.fn()
	const updateStatus = t.mock.fn()
	const host = { _isInstanceContext: true, id: 'one', label: 'Router', saveConfig, updateStatus }
	const first = new Instance(host)
	const second = new Instance({ ...host, id: 'two' })
	t.after(() => first.destroy())
	t.after(() => second.destroy())
	const statuses = () => updateStatus.mock.calls.map((call): unknown => call.arguments[0])
	const limit = (instance: InstanceType<typeof Instance>) => {
		const field = instance.getConfigFields()[0]
		assert.ok(field.type === 'number')
		return field.max
	}
	assert.equal(limit(first), 64)
	await first.init({})
	assert.equal(limit(first), 4)
	assert.equal(limit(second), 64)
	assert.deepEqual(
		saveConfig.mock.calls.map((call) => call.arguments),
		[[{ ports: 4, input: 1 }, undefined]],
	)
	await first.configUpdated({ input: 4 })
	await first.configUpdated({ input: 5 })
	assert.deepEqual(accepted, [1, 4])
	assert.deepEqual(statuses(), [Status.Ok, Status.BadConfig])
	// A failed edit must not reset the device limit on the next attempt.
	assert.equal(limit(first), 4)
	await first.configUpdated({ input: 5 })
	await first.configUpdated({ input: 3 })
	assert.deepEqual(accepted, [1, 4, 3])
	assert.deepEqual(statuses(), [Status.Ok, Status.BadConfig, Status.Ok])
	assert.equal(saveConfig.mock.callCount(), 1)
})

await test('reactions run after registration, report failures independently and release resources', async (t) => {
	const events: string[] = []
	const logs: string[] = []
	const record = (event: string) =>
		Effect.sync(() => {
			events.push(event)
		})
	const meters = Domain.make('Meters', {
		reactions: [
			new ConnectionError({ kind: 'transient', message: 'meter unavailable' }),
			Effect.gen(function* () {
				yield* Effect.addFinalizer(() => record('released'))
				yield* record('started')
				return yield* Effect.never
			}),
		],
	})
	const { Instance } = toCompanion(
		Module.make({
			config: Module.configValues(Effect.succeed(Schema.Struct({}))),
			domains: [meters],
		}),
	)
	const instance = new Instance({
		_isInstanceContext: true,
		id: 'one',
		label: 'test',
		updateStatus() {},
		setActionDefinitions() {},
		setFeedbackDefinitions() {},
		setVariableDefinitions() {},
		setPresetDefinitions() {
			events.push('registered')
		},
	})
	t.mock.method(instance, 'log', (level: string, message: string) => {
		if (level === 'error') {
			logs.push(message)
		}
	})
	try {
		await instance.init({})
		await instance.configUpdated({})
		assert.deepEqual(events, ['registered', 'started'])
	} finally {
		await instance.destroy()
	}
	assert.deepEqual(events, ['registered', 'started', 'released'])
	assert.equal(logs.length, 1)
	assert.match(logs[0], /domain=Meters/)
	assert.match(logs[0], /meter unavailable/)
})
