import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect } from 'effect'
import { ModuleStatus, Status } from '../src/module-api/index.ts'
import { testApi } from './api.ts'

await test('the host hears about every visible change, but not about masked or identical ones', async () => {
	const calls: unknown[] = []
	const api = testApi({}, { updateStatus: (status, message) => calls.push([status, message]) })
	const program = Effect.gen(function* () {
		const status = yield* ModuleStatus
		const a = yield* ModuleStatus.create(Status.UnknownWarning)
		const b = yield* ModuleStatus.create(Status.UnknownWarning)
		yield* a.clear
		assert.deepEqual(calls, [])
		yield* status.ready
		yield* a.set('Waiting')
		yield* b.set('Waiting')
		yield* a.set('Retrying')
		yield* b.set('Waiting')
		yield* status.ready
		yield* a.clear
		yield* b.clear
		assert.deepEqual(calls, [
			[Status.Ok, null],
			[Status.UnknownWarning, 'Waiting'],
			[Status.UnknownWarning, 'Retrying'],
			[Status.UnknownWarning, 'Waiting'],
			[Status.Ok, null],
		])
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
		const device = yield* ModuleStatus.create(Status.UnknownError)
		const set = device.set()
		assert.ok(yield* Effect.isFailure(Effect.sandbox(set)))
		assert.equal(writes, 1)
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
