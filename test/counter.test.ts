import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Deferred, Effect, Fiber, Layer, Option, Schema, Stream, SubscriptionRef } from 'effect'
import { Device } from '../src/device.ts'
import { companionLogger } from '../src/module-api/logger.ts'
import { BaseConfig, ConfigValues } from '../src/config.ts'
import { counter } from '../src/domains/counter.ts'
import { makeSettings, makeSettingsState } from '../src/module-api/settings.ts'
import { ModuleApi, Domain } from '../src/module-api/index.ts'
import { testApi, withDomains } from './api.ts'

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
		Effect.provideServiceEffect(Device, Device.make),
		Effect.provideService(ConfigValues, settings),
	)
	yield* Domain.mount([Effect.succeed(domain)])
	return { actions: domain.actions, settings }
}).pipe(withDomains)

const definitions = {
	setActionDefinitions: () => Effect.void,
	setFeedbackDefinitions: () => Effect.void,
	setVariableDefinitions: () => Effect.void,
	setPresetDefinitions: () => Effect.void,
}

await test('a domain can be run in isolation against a substitute ModuleApi', async () => {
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
		setVariableValues: (values) =>
			Effect.sync(() => {
				published.push(values)
			}),
	})
	const program = Effect.gen(function* () {
		const domain = yield* mountCounter
		yield* domain.actions.add.callback(press(2))
		yield* domain.actions.add.callback(press(1.5))
		yield* domain.settings.update((current) => ({ ...current, target: 2 }))
		yield* Effect.yieldNow
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(Layer.merge(api, logger))))
	assert.equal(warnings.length, 1)
	assert.match(warnings[0], /amount/)
	assert.deepEqual(published, [
		{ count: 0, target: 10 },
		{ count: 2, target: 10 },
		{ count: 2, target: 2 },
	])
})

await test('a slow publication cannot be overtaken by a later button press', async () => {
	const published: number[] = []
	const release = await Effect.runPromise(Deferred.make<void>())
	const api = testApi({
		...definitions,
		setVariableValues: ({ count }) =>
			Effect.gen(function* () {
				assert.ok(typeof count === 'number')
				if (count === 1) {
					yield* Deferred.await(release)
				}
				published.push(count)
			}),
	})

	const program = Effect.gen(function* () {
		const domain = yield* mountCounter
		const add = domain.actions.add.callback
		const first = yield* Effect.forkChild(add(press(1)), { startImmediately: true })
		const second = yield* Effect.forkChild(add(press(2)), { startImmediately: true })
		yield* Deferred.succeed(release, undefined)
		yield* Fiber.joinAll([first, second])
	})

	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(api)))
	assert.deepEqual(published, [0, 1, 3])
})

await test('ModuleApi handles JSON transformations and malformed input', async () => {
	const program = Effect.gen(function* () {
		const { json } = yield* ModuleApi
		const Packet = Schema.Struct({ seq: Schema.BigInt })
		const parse = json.parse(Packet)
		const data = yield* json.stringify(Packet)({ seq: 123n })
		assert.equal(data, '{"seq":"123"}')
		assert.deepEqual(yield* parse(data), { seq: 123n })
		assert.ok(yield* Effect.isFailure(parse('{')))
		assert.ok(yield* Effect.isFailure(parse('{"seq":"oops"}')))
	})
	await Effect.runPromise(program.pipe(Effect.provide(testApi())))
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
