import assert from 'node:assert/strict'
import { test } from 'node:test'
import * as Sdk from '@companion-module/base'
import { Context, Duration, Effect, Function, Match, Option, Redacted, Schema } from 'effect'
import {
	ActionContext,
	ButtonGraphicsDecorationType,
	ButtonGraphicsShowStatusIcons,
	Color,
	Domain,
	Escape,
	Field,
	INTERNAL_PRESET_MIN_API_VERSION,
	Module,
	ModuleApi,
	Network,
	Regex,
	Status,
	Upgrade,
	actionFields,
	feedbackFields,
} from '../src/module-api/index.ts'
import { toCompanion } from '../src/module-api/instance.ts'

// Adding a new value export to the SDK requires an explicit public equivalent here.
// Pure type helpers already have equivalents in Effect itself.
const equivalents = {
	InstanceBase: Module,
	InstanceStatus: Status,
	Regex,
	ButtonGraphicsDecorationType,
	ButtonGraphicsShowStatusIcons,
	INTERNAL_PRESET_MIN_API_VERSION,
	TCPHelper: Network.tcp,
	TelnetHelper: Network.telnet,
	UDPHelper: Network.udp,
	createModuleLogger: Effect.annotateLogs,
	literal: Function.identity,
	assertNever: Match.exhaustive,
	combineRgb: Color.combineRgb,
	splitRgb: Color.splitRgb,
	splitHsl: Color.splitHsl,
	splitHsv: Color.splitHsv,
	splitHex: Color.splitHex,
	parseEscapeCharacters: Escape.parse,
	substituteEscapeCharacters: Escape.substitute,
	EmptyUpgradeScript: Upgrade.empty,
	CreateConvertToBooleanFeedbackUpgradeScript: Upgrade.booleanFeedback,
	CreateUseActionResultStoreUpgradeScript: Upgrade.actionResultStore,
	CreateUseBuiltinInvertForFeedbacksUpgradeScript: Upgrade.builtinInvert,
	FixupBooleanOrVariablesValueToExpressions: Upgrade.booleanExpression,
	FixupNumericOrVariablesValueToExpressions: Upgrade.numericExpression,
} satisfies Record<keyof typeof Sdk, unknown>

await test('the entire SDK value surface has an equivalent', () => {
	assert.deepEqual(Object.keys(equivalents).sort(), Object.keys(Sdk).sort())
	for (const value of Object.values(equivalents)) {
		assert.notEqual(value, undefined)
	}
})

await test('color and escape effects preserve SDK behavior', async () => {
	const program = Effect.gen(function* () {
		const rgb = yield* Color.combineRgb(10, 20, 30)
		assert.deepEqual(yield* Color.splitRgb(rgb), { r: 10, g: 20, b: 30, a: 1 })
		assert.equal(yield* Color.splitHex(rgb), Sdk.splitHex(rgb))
		assert.deepEqual(yield* Color.splitHsv(rgb), Sdk.splitHsv(rgb))
		assert.deepEqual(yield* Color.splitHsl(rgb), Sdk.splitHsl(rgb))
		assert.equal(yield* Escape.parse('a\\nb'), Sdk.parseEscapeCharacters('a\\nb'))
		assert.equal(yield* Escape.substitute('a\nb'), Sdk.substituteEscapeCharacters('a\nb'))
	})
	await Effect.runPromise(program)
})

class Device extends Context.Service<Device, { readonly record: (entry: string) => Effect.Effect<void> }>()(
	'test/Device',
) {}

await test('lifecycle effects access shared services, configuration, independent secret saves and instance options', async (t) => {
	const config = Effect.gen(function* () {
		const api = yield* ModuleApi
		const label = yield* api.label
		return Schema.Struct({
			port: Field.integer({ label: label + ' Port', min: 1, max: 65535, default: 5000 }),
			key: Field.secret({ label: label + ' Key' }),
		})
	})
	const ConfigValues = Module.configValues(config)
	const calls: string[] = []
	const { Instance } = toCompanion(
		Module.define({
			config: ConfigValues,
			options: { disableNewConfigLayout: true },
			make: Effect.gen(function* () {
				const device = yield* Device
				const api = yield* ModuleApi
				const settings = yield* ConfigValues
				assert.equal(yield* api.id, 'one')
				assert.equal((yield* api.instanceOptions).disableNewConfigLayout, true)
				yield* api.setInstanceOptions({ disableVariableValidation: true })
				const save = api.saveConfig(yield* config)
				let saved = false
				yield* settings.onConfigure(
					Option.match({
						onNone: () => Effect.void,
						onSome: Effect.fn('Test.configure')(function* (current) {
							yield* device.record('configure ' + current.port)
							if (!saved) {
								saved = true
								assert.equal(Redacted.value(current.key), 'abc')
								yield* save(current, 'secrets').pipe(Effect.orDie)
								yield* save(current, 'config').pipe(Effect.orDie)
							}
						}),
					}),
				)
				yield* Effect.addFinalizer(() => device.record('destroy'))
				return {
					http: ({ path }: { path: string }) => device.record(path).pipe(Effect.as({ status: 201 })),
					recording: (active: boolean) => device.record('record ' + active),
				}
			}).pipe(
				Effect.provideService(Device, {
					record: (entry) =>
						Effect.sync(() => {
							calls.push(entry)
						}),
				}),
			),
		}),
	)
	const saveConfig = t.mock.fn()
	const instance = new Instance({
		_isInstanceContext: true,
		id: 'one',
		label: 'Demo',
		saveConfig,
		setActionDefinitions() {},
		setFeedbackDefinitions() {},
		setVariableDefinitions() {},
		setPresetDefinitions() {},
		updateStatus() {},
	})
	t.after(() => instance.destroy())
	assert.equal(instance.getConfigFields()[0].label, 'Demo Port')
	await instance.init({ port: 0 }, true, { key: 'abc' })
	assert.deepEqual(calls, [])
	await instance.configUpdated({ port: 1234 }, { key: 'abc' })
	assert.equal(instance.instanceOptions.disableVariableValidation, true)
	assert.deepEqual(
		saveConfig.mock.calls.map((call) => call.arguments),
		[
			[undefined, { key: 'abc' }],
			[{ port: 1234 }, undefined],
		],
	)
	await instance.configUpdated({ port: 1234 }, { key: 'abc' })
	instance.handleStartStopRecordActions?.(true)
	assert.ok(instance.handleHttpRequest)
	const response = await instance.handleHttpRequest({
		baseUrl: '',
		headers: {},
		hostname: '',
		ip: '',
		method: 'GET',
		originalUrl: '/',
		path: '/test',
		query: {},
	})
	assert.equal(response.status, 201)
	await instance.destroy()
	assert.deepEqual(calls, ['configure 1234', 'configure 1234', 'record true', '/test', 'destroy'])
})

await test('full definitions compose with domain actions and preserve host context, results and cancellation', async (t) => {
	const config = Schema.Struct({})
	const options = Schema.Struct({ name: Field.text({ label: 'Name' }) })
	const device = Domain.define({
		name: 'Device',
		variables: Schema.Struct({}),
		actions: { basic: { name: 'Basic', options: Schema.Struct({}) } },
		feedbacks: {},
		handlers: () =>
			Effect.succeed({
				actions: {
					basic: (_, event) =>
						ActionContext.use((ctx) => ctx.setCustomVariableValue('basic', event.surfaceId)),
				},
				feedbacks: {},
				definitions: {
					actions: {
						disabled: false,
						missing: undefined,
						read: {
							name: 'Read',
							hasResult: true,
							options: actionFields(options),
							callback: (event) =>
								ActionContext.use((ctx) =>
									ctx.setCustomVariableValue('test', event.options.name).pipe(Effect.as(42)),
								),
							learnTimeout: Duration.seconds(2),
							learn: () => Effect.succeed({ name: 'learned' }),
							optionsToMonitorForSubscribe: ['name'],
							subscribe: () => ActionContext.use((ctx) => ctx.setCustomVariableValue('subscribed', true)),
							unsubscribe: () =>
								ActionContext.use((ctx) => ctx.setCustomVariableValue('subscribed', false)),
						},
					},
					feedbacks: {
						disabled: false,
						value: {
							type: 'value',
							name: 'Value',
							options: feedbackFields(options),
							callback: ({ previousOptions }) => Effect.succeed(previousOptions?.name ?? null),
							learn: () => Effect.succeed({ name: 'original' }),
							unsubscribe: ({ id }) => ModuleApi.use((api) => api.checkFeedbacksById(id)),
						},
						image: {
							type: 'advanced',
							name: 'Image',
							options: [],
							affectedProperties: ['text'],
							callback: ({ image }) => Effect.succeed({ text: String(image?.width) }),
						},
					},
					compositeElements: { meter: { type: 'composite', name: 'Meter', options: [], elements: [] } },
					presets: () =>
						Effect.succeed({
							sections: [{ id: 'templates', name: 'Templates', definitions: [] }],
							definitions: {},
						}),
				},
			}),
	})
	let actions: Sdk.CompanionActionDefinitions = {}
	let feedbacks: Sdk.CompanionFeedbackDefinitions = {}
	const host = {
		_isInstanceContext: true,
		id: 'one',
		label: 'demo',
		setActionDefinitions(next: typeof actions) {
			actions = next
		},
		setFeedbackDefinitions(next: typeof feedbacks) {
			feedbacks = next
		},
		setVariableDefinitions() {},
		setPresetDefinitions: t.mock.fn(),
		setCompositeElementDefinitions: t.mock.fn(),
		checkFeedbacksById: t.mock.fn(),
		updateStatus() {},
	}
	const { Instance } = toCompanion({
		config: Module.configValues(Effect.succeed(config)),
		make: Domain.mount([device]),
	})
	const instance = new Instance(host)
	t.after(() => instance.destroy())
	await instance.init({})
	assert.equal(host.setCompositeElementDefinitions.mock.callCount(), 1)
	assert.equal(host.setPresetDefinitions.mock.callCount(), 1)
	assert.equal(actions.disabled, false)
	assert.equal(actions.missing, undefined)
	assert.equal(feedbacks.disabled, false)
	const event = {
		id: 'item',
		actionId: 'read',
		controlId: 'button',
		surfaceId: 'surface',
		options: { name: 'input' },
	}
	const context = {
		type: 'action',
		setCustomVariableValue: t.mock.fn(),
		signal: new AbortController().signal,
	} as const
	const read = actions.read
	assert.ok(read && read.hasResult && read.subscribe && read.unsubscribe && read.learn)
	assert.equal(read.learnTimeout, 2000)
	assert.deepEqual(await read.learn(event, context), { name: 'learned' })
	await assert.rejects(async () => read.learn?.(event, { ...context, signal: AbortSignal.abort() }))
	await read.subscribe(event, context)
	assert.equal(await read.callback(event, context), 42)
	await read.unsubscribe(event, context)
	assert.ok(actions.basic)
	await actions.basic.callback({ ...event, actionId: 'basic' }, context)
	assert.deepEqual(
		context.setCustomVariableValue.mock.calls.map((call) => call.arguments),
		[
			['subscribed', true],
			['test', 'input'],
			['subscribed', false],
			['basic', 'surface'],
		],
	)
	const info = {
		id: 'item',
		controlId: 'button',
		feedbackId: 'value',
		type: 'value',
		options: {},
		previousOptions: { name: 'old' },
	} as const
	const value = feedbacks.value
	const image = feedbacks.image
	const feedbackContext = { type: 'feedback', signal: context.signal } as const
	assert.ok(value && value.type === 'value' && value.learn && value.unsubscribe)
	assert.equal(await value.callback(info, feedbackContext), 'old')
	assert.deepEqual(await value.learn(info, feedbackContext), { name: 'original' })
	await value.unsubscribe(info, feedbackContext)
	assert.deepEqual(host.checkFeedbacksById.mock.calls[0].arguments, [['item']])
	assert.ok(image && image.type === 'advanced')
	assert.deepEqual(
		await image.callback({ ...info, type: 'advanced', image: { width: 72, height: 72 } }, feedbackContext),
		{ text: '72' },
	)
})

await test('host commands retain argument order, batching, nullable values and optional parameters', async (t) => {
	const calls: string[] = []
	const save = (name: string) =>
		t.mock.fn((..._args: unknown[]) => {
			calls.push(name)
		})
	const host = {
		_isInstanceContext: true,
		id: 'test',
		label: 'example',
		getVariableValue: (id: string) => (id === 'missing' ? undefined : null),
		checkAllFeedbacks: save('all'),
		checkFeedbacks: save('types'),
		checkFeedbacksById: save('ids'),
		subscribeActions: save('sub'),
		unsubscribeActions: save('unsub'),
		unsubscribeFeedbacks: save('unsub-feedback'),
		recordAction: save('record'),
		oscSend: save('osc'),
		updateStatus: save('status'),
	}
	const { Instance } = toCompanion({
		config: Module.configValues(Effect.succeed(Schema.Struct({}))),
		make: Effect.succeed({}),
	})
	const instance = new Instance(host)
	t.after(() => instance.destroy())
	const program = Effect.gen(function* () {
		const api = yield* ModuleApi
		assert.ok(Option.isNone(yield* api.getVariableValue('missing')))
		assert.deepEqual(yield* api.getVariableValue('present'), Option.some(null))
		yield* api.checkAllFeedbacks()
		yield* api.checkFeedbacks('a', 'b')
		yield* api.checkFeedbacksById('c', 'd')
		yield* api.subscribeActions('a', 'b')
		yield* api.unsubscribeActions('a')
		yield* api.unsubscribeFeedbacks('c')
		yield* api.recordAction({ actionId: 'capture', options: { value: 1 }, delay: Duration.millis(20) }, 'unique')
		yield* api.oscSend('127.0.0.1', 9000, '/set', [{ type: 'f', value: 0.5 }])
	})
	await Effect.runPromise(program.pipe(Effect.provide(ModuleApi.layer(instance, () => assert.fail()))))
	assert.deepEqual(calls, ['all', 'types', 'ids', 'sub', 'unsub', 'unsub-feedback', 'record', 'osc'])
	assert.deepEqual(host.checkFeedbacks.mock.calls[0].arguments, [['a', 'b']])
	assert.deepEqual(host.checkFeedbacksById.mock.calls[0].arguments, [['c', 'd']])
	assert.deepEqual(host.subscribeActions.mock.calls[0].arguments, [['a', 'b']])
	assert.deepEqual(host.unsubscribeActions.mock.calls[0].arguments, [['a']])
	assert.deepEqual(host.unsubscribeFeedbacks.mock.calls[0].arguments, [['c']])
	assert.deepEqual(host.recordAction.mock.calls[0].arguments, [
		{ actionId: 'capture', options: { value: 1 }, delay: Duration.toMillis(Duration.millis(20)) },
		'unique',
	])
	assert.deepEqual(host.oscSend.mock.calls[0].arguments, ['127.0.0.1', 9000, '/set', [{ type: 'f', value: 0.5 }]])
})
