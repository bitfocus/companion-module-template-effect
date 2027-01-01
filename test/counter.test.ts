import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Deferred, Duration, Effect, Fiber, Layer, Option, Schema, Stream, SubscriptionRef } from 'effect'
import { TestClock } from 'effect/testing'
import { companionLogger } from '../src/module-api/logger.ts'
import { BaseConfig, ConfigValues } from '../src/config.ts'
import { counter } from '../src/domains/counter.ts'
import { Json } from '../src/module-api/json.ts'
import { ModuleContext } from '../src/module-api/module-context.ts'
import { makeSettings, makeSettingsState } from '../src/module-api/settings.ts'
import { Send, type ActionDefinitions } from '../src/module-api/index.ts'
import { mount } from '../src/module-api/domain.ts'
import { DefaultSend } from '../src/module-api/send.ts'
import { testApi, testModule, testSettings, withDomains } from './api.ts'

const press = (amount: number) => ({
	id: 'event',
	actionId: 'add',
	controlId: 'button',
	surfaceId: undefined,
	options: { amount },
})

const mountCounter = Effect.gen(function* () {
	const { settings, accept } = yield* makeSettings(BaseConfig, yield* makeSettingsState<BaseConfig>())
	yield* accept({})
	const domain = yield* counter.pipe(
		Effect.provideService(ModuleContext, testModule()),
		Effect.provideService(ConfigValues, settings),
	)
	yield* mount([Effect.succeed(domain)])
	return { actions: domain.actions, settings }
}).pipe(withDomains)

const definitions = {
	setActionDefinitions: () => Effect.void,
	setFeedbackDefinitions: () => Effect.void,
	setVariableDefinitions: () => Effect.void,
	setPresetDefinitions: () => Effect.void,
}

await test('a domain can be tested on its own, without Companion', async () => {
	const config: BaseConfig = { target: 3, url: Option.none(), sourceCount: 0 }
	const program = Effect.gen(function* () {
		const { actions, feedbacks, variables, reactions } = yield* counter
		assert.match((yield* Effect.flip(actions.add.run({ amount: 1 }))).message, /valid target/)
		for (const reaction of reactions) {
			yield* Effect.forkScoped(reaction, { startImmediately: true })
		}
		yield* actions.add.run({ amount: 2 })
		assert.deepEqual(yield* variables.get, Option.some({ count: 2, target: 3 }))
		assert.deepEqual(yield* Stream.runHead(feedbacks.remaining.from({})), Option.some(1))
		assert.deepEqual(yield* Stream.runHead(feedbacks.atTarget.when({})), Option.some(false))
		yield* actions.add.run({ amount: 5 })
		assert.deepEqual(yield* Stream.runHead(feedbacks.atTarget.when({})), Option.some(true))
		yield* actions.reset.run({})
		assert.deepEqual(yield* variables.get, Option.some({ count: 0, target: 3 }))
	})
	await Effect.runPromise(
		program.pipe(
			Effect.scoped,
			Effect.provideService(ModuleContext, testModule()),
			Effect.provideService(ConfigValues, testSettings(config)),
		),
	)
})

await test('a mounted domain validates its input and publishes only what changed', async () => {
	let registered: ActionDefinitions = {}
	const published: unknown[] = []
	const warnings: string[] = []
	const logger = companionLogger({
		log: (level, message) => {
			assert.equal(level, 'warn')
			warnings.push(message)
		},
	})
	const api = testApi({
		...definitions,
		setActionDefinitions: (next) =>
			Effect.sync(() => {
				registered = next
			}),
		setVariableValues: (values) =>
			Effect.sync(() => {
				published.push(values)
			}),
	})
	const program = Effect.gen(function* () {
		const domain = yield* mountCounter
		const { add } = registered
		assert.ok(add)
		yield* add.callback(press(2))
		yield* add.callback(press(1.5))
		yield* domain.settings.update((current) => ({ ...current, target: 2 }))
		// Short steps let the module keep up when the machine is busy.
		yield* Effect.sleep(Duration.millis(10)).pipe(Effect.repeat({ times: 12 }))
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(Layer.merge(api, logger))))
	assert.equal(warnings.length, 1)
	assert.match(warnings[0], /amount/)
	assert.deepEqual(published, [{ count: 0, target: 10 }, { count: 2 }, { target: 2 }])
})

await test('a slow publication cannot be overtaken by a later button press', async () => {
	const published: number[] = []
	const release = await Effect.runPromise(Deferred.make<void>())
	const api = testApi({
		...definitions,
		setVariableValues: Effect.fn('Test.setVariableValues')(function* ({ count }) {
			assert.ok(typeof count === 'number')
			if (count === 1) {
				yield* Deferred.await(release)
			}
			published.push(count)
		}),
	})

	const program = Effect.gen(function* () {
		const domain = yield* mountCounter
		const { add } = domain.actions
		const first = yield* Effect.forkChild(add.run({ amount: 1 }), { startImmediately: true })
		const second = yield* Effect.forkChild(add.run({ amount: 2 }), { startImmediately: true })
		yield* Deferred.succeed(release, undefined)
		yield* Fiber.joinAll([first, second])
	})

	await Effect.runPromise(
		program.pipe(Effect.scoped, Effect.provideService(DefaultSend, Send.immediately), Effect.provide(api)),
	)
	assert.deepEqual(published, [0, 1, 3])
})

await test('JSON messages handle transformations and malformed input', async () => {
	const program = Effect.gen(function* () {
		const Packet = Schema.Struct({ seq: Schema.BigInt })
		const parse = Json.parse(Packet)
		const data = yield* Json.stringify(Packet)({ seq: 123n })
		assert.equal(data, '{"seq":"123"}')
		assert.deepEqual(yield* parse(data), { seq: 123n })
		assert.ok(yield* Effect.isFailure(parse('{')))
		assert.ok(yield* Effect.isFailure(parse('{"seq":"oops"}')))
	})
	await Effect.runPromise(program)
})

await test('unchanged settings stay silent while invalidation and recovery reach subscribers', async () => {
	const program = Effect.gen(function* () {
		const state = yield* makeSettingsState<BaseConfig>()
		const { settings, accept } = yield* makeSettings(BaseConfig, state)
		const snapshots = yield* SubscriptionRef.changes(state).pipe(
			Stream.map(({ active, lastValid }) => [active, Option.map(lastValid, ({ target }) => target)]),
			Stream.take(4),
			Stream.runCollect,
			Effect.forkChild({ startImmediately: true }),
		)
		yield* accept({ target: 3 })
		yield* settings.update((current) => ({ ...current }))
		yield* accept({ target: 3 })
		assert.ok(yield* Effect.isFailure(accept({ target: 0 })))
		yield* settings.update((current) => ({ ...current, target: 4 }))
		assert.ok(yield* Effect.isFailure(accept({ target: 0 })))
		yield* accept({ target: 3 })
		assert.deepEqual(yield* Fiber.join(snapshots), [
			[false, Option.none()],
			[true, Option.some(3)],
			[false, Option.some(3)],
			[true, Option.some(3)],
		])
	})
	await Effect.runPromise(program.pipe(Effect.provide(testApi())))
})

await test('a selection follows its own value and still hears repeated and invalid saves', async () => {
	const program = Effect.gen(function* () {
		const { settings, accept, notify } = yield* makeSettings(BaseConfig, yield* makeSettingsState<BaseConfig>())
		const target = settings.select((config) => config.target)
		assert.deepEqual(yield* target.get, Option.none())
		const changes = yield* target.changes.pipe(
			Stream.take(2),
			Stream.runCollect,
			Effect.forkChild({ startImmediately: true }),
		)
		const saves: Option.Option<number>[] = []
		yield* target.onConfigure((value) => Effect.sync(() => saves.push(value)))
		for (const config of [{ target: 3 }, { target: 3 }, { target: 3, sourceCount: 1 }, { target: 4 }]) {
			yield* accept(config)
			yield* notify(yield* settings.get)
			yield* TestClock.adjust(Duration.millis(1))
		}
		assert.deepEqual(yield* target.get, Option.some(4))
		yield* notify(Option.none())
		assert.deepEqual(yield* Fiber.join(changes), [3, 4])
		assert.deepEqual(saves, [Option.some(3), Option.some(3), Option.some(3), Option.some(4), Option.none()])
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(Layer.merge(testApi(), TestClock.layer()))))
})
