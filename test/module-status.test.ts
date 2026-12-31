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
		yield* status.clear('missing')
		assert.ok(Option.isNone(yield* status.get))
		yield* module.updateStatus(Status.Ok)
		const reports = yield* status.changes.pipe(
			Stream.take(5),
			Stream.runCollect,
			Effect.forkChild({ startImmediately: true }),
		)
		yield* status.set('a', Status.UnknownWarning, 'Waiting')
		yield* status.set('b', Status.UnknownWarning, 'Waiting')
		yield* status.set('a', Status.UnknownWarning, 'Retrying')
		yield* status.set('b', Status.UnknownWarning, 'Waiting')
		yield* module.updateStatus(Status.Ok)
		yield* status.clear('a')
		yield* status.clear('b')
		yield* status.clear('module')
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
	await Effect.runPromise(program.pipe(Effect.provide(api)))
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
		const set = status.set('device', Status.UnknownError)
		assert.ok(yield* Effect.isFailure(Effect.sandbox(set)))
		assert.ok(Option.isNone(yield* status.get))
		yield* Effect.all([set, set, set], { concurrency: 'unbounded' })
		assert.equal(writes, 2)
	})
	await Effect.runPromise(program.pipe(Effect.provide(layer)))
})
