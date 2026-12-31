import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect, Fiber, Option, Stream } from 'effect'
import { ModuleApi, ModuleStatus, Status } from '../src/module-api/index.ts'
import { testApi } from './api.ts'

await test('status changes include the current report and suppress masked or identical updates', async () => {
	const calls: unknown[] = []
	const api = testApi({}, { updateStatus: (status, message) => calls.push([status, message]) })
	const program = Effect.gen(function* () {
		const status = yield* ModuleStatus
		const module = yield* ModuleApi
		const a = yield* ModuleStatus.create(Status.UnknownWarning)
		const b = yield* ModuleStatus.create(Status.UnknownWarning)
		yield* a.clear
		assert.ok(Option.isNone(yield* status.get))
		yield* module.updateStatus(Status.Ok)
		const reports = yield* status.changes.pipe(
			Stream.take(5),
			Stream.runCollect,
			Effect.forkChild({ startImmediately: true }),
		)
		yield* a.set('Waiting')
		yield* b.set('Waiting')
		yield* a.set('Retrying')
		yield* b.set('Waiting')
		yield* module.updateStatus(Status.Ok)
		yield* a.clear
		yield* b.clear
		assert.deepEqual(yield* status.get, Option.some({ status: Status.Ok }))
		const observed = yield* Fiber.join(reports)
		assert.deepEqual(observed, [
			{ status: Status.Ok },
			{ status: Status.UnknownWarning, message: 'Waiting' },
			{ status: Status.UnknownWarning, message: 'Retrying' },
			{ status: Status.UnknownWarning, message: 'Waiting' },
			{ status: Status.Ok },
		])
		assert.deepEqual(
			calls,
			observed.map(({ status, message }) => [status, message ?? null]),
		)
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(api)))
})

await test('a failed status write is retried and concurrent reports publish once', async () => {
	let writes = 0
	const layer = ModuleStatus.layer(() => {
		if (++writes === 1) {
			throw new Error('Host unavailable')
		}
	})
	const program = Effect.gen(function* () {
		const status = yield* ModuleStatus
		const device = yield* ModuleStatus.create(Status.UnknownError)
		const set = device.set()
		assert.ok(yield* Effect.isFailure(Effect.sandbox(set)))
		assert.ok(Option.isNone(yield* status.get))
		yield* Effect.all([set, set, set], { concurrency: 'unbounded' })
		assert.equal(writes, 2)
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(layer)))
})

await test('a status follows the scope that created it', async () => {
	const calls: unknown[] = []
	const layer = ModuleStatus.layer((status, message) => calls.push([status, message]))
	const program = Effect.gen(function* () {
		const outer = yield* ModuleStatus.create(Status.UnknownWarning)
		yield* outer.set('Low signal')
		const inner = yield* Effect.scoped(
			Effect.gen(function* () {
				const denied = yield* ModuleStatus.create(Status.AuthenticationFailure)
				yield* denied.set()
				yield* denied.clear
				yield* denied.set('Denied')
				return denied
			}),
		)
		yield* inner.set('Too late')
		const connection = yield* ModuleStatus.track
		yield* connection.set(Status.Connecting)
		yield* connection.set(Status.ConnectionFailure, 'Refused')
		yield* connection.set(Status.Ok)
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(layer)))
	const warning = [Status.UnknownWarning, 'Low signal']
	assert.deepEqual(calls, [
		warning,
		[Status.AuthenticationFailure, undefined],
		warning,
		[Status.AuthenticationFailure, 'Denied'],
		warning,
		[Status.Connecting, undefined],
		[Status.ConnectionFailure, 'Refused'],
		warning,
		[Status.Ok, undefined],
	])
})
