import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect } from 'effect'
import { ModuleApi } from '../src/module-api/index.ts'
import { testApi } from './api.ts'

await test('variable values are compared per key, including structured values and explicit clears', async () => {
	const patches: unknown[] = []
	const api = testApi(
		{},
		{
			setVariableValues: (patch) => patches.push(structuredClone(patch)),
		},
	)
	const program = Effect.gen(function* () {
		const { setVariableValues: publish } = yield* ModuleApi
		const channels = [{ id: 1, live: false }]
		yield* publish({})
		yield* publish({ channels, gain: 0, label: '', muted: false })
		yield* publish({ channels: [{ live: false, id: 1 }], label: '', gain: 0 })
		yield* publish({ muted: true, gain: 0 })
		yield* publish({ channels, muted: true })
		channels[0].live = true
		yield* publish({ channels })
		yield* publish({ label: null })
		yield* publish({ label: undefined })
		yield* publish({ label: undefined, gain: 0 })
		yield* publish({ label: '' })
	})
	await Effect.runPromise(program.pipe(Effect.provide(api)))
	assert.deepEqual(patches, [
		{ channels: [{ id: 1, live: false }], gain: 0, label: '', muted: false },
		{ muted: true },
		{ channels: [{ id: 1, live: true }] },
		{ label: null },
		{ label: undefined },
		{ label: '' },
	])
})

await test('definition changes replace the map and only retired variables lose their cached values', async () => {
	const definitions: unknown[] = []
	const patches: unknown[] = []
	const api = testApi(
		{},
		{
			setVariableDefinitions: (next) => definitions.push(structuredClone(next)),
			setVariableValues: (next) => patches.push(next),
		},
	)
	const program = Effect.gen(function* () {
		const { setVariableDefinitions: define, setVariableValues: publish } = yield* ModuleApi
		const left = { name: 'Left' }
		const right = { name: 'Right' }
		const values = { left: 1, right: 2 }
		yield* define({ left, right })
		yield* publish(values)
		yield* define({ right, left })
		left.name = 'Main'
		yield* define({ left, right })
		yield* publish(values)
		yield* define({ left })
		yield* publish({ left: 1 })
		yield* define({ left, right })
		yield* publish(values)
		yield* define({})
		yield* define({})
		yield* define({ left })
		yield* publish({ left: 1 })
	})
	await Effect.runPromise(program.pipe(Effect.provide(api)))
	assert.deepEqual(definitions, [
		{ left: { name: 'Left' }, right: { name: 'Right' } },
		{ left: { name: 'Main' }, right: { name: 'Right' } },
		{ left: { name: 'Main' } },
		{ left: { name: 'Main' }, right: { name: 'Right' } },
		{},
		{ left: { name: 'Main' } },
	])
	assert.deepEqual(patches, [{ left: 1, right: 2 }, { right: 2 }, { left: 1 }])
})

await test('failed host calls are retried on the next publication and concurrent duplicates are suppressed', async () => {
	let definitions = 0
	let patches = 0
	const api = testApi(
		{},
		{
			setVariableDefinitions() {
				if (++definitions === 1) {
					throw new Error('Registration failed')
				}
			},
			setVariableValues() {
				if (++patches === 1) {
					throw new Error('Publication failed')
				}
			},
		},
	)
	const program = Effect.gen(function* () {
		const service = yield* ModuleApi
		const define = service.setVariableDefinitions({ level: { name: 'Level' } })
		const publish = service.setVariableValues({ level: 42 })
		for (const command of [define, publish]) {
			assert.ok(yield* Effect.isFailure(Effect.sandbox(command)))
			yield* Effect.all([command, command, command], { concurrency: 'unbounded' })
		}
	})
	await Effect.runPromise(program.pipe(Effect.provide(api)))
	assert.equal(definitions, 2)
	assert.equal(patches, 2)
})
