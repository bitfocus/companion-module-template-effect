import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import {
	InstanceStatus,
	type CompanionActionDefinitions,
	type CompanionFeedbackDefinitions,
} from '@companion-module/base'
import ModuleInstance from '../src/module-api/entrypoint.ts'

async function connect(t: TestContext, config: { target?: number; url?: string } = {}) {
	let actions: CompanionActionDefinitions<{
		add: { options: { amount: number } }
		reset: { options: Record<string, never> }
	}>
	let feedbacks: CompanionFeedbackDefinitions<{ atTarget: { type: 'boolean'; options: Record<string, never> } }>
	const values: { count?: number; target?: number } = {}
	const host = {
		_isInstanceContext: true,
		id: 'test',
		label: 'counter',
		setActionDefinitions(definitions: typeof actions) {
			actions = definitions
		},
		setFeedbackDefinitions(definitions: typeof feedbacks) {
			feedbacks = definitions
		},
		setVariableDefinitions() {},
		setPresetDefinitions() {},
		setVariableValues: t.mock.fn((next: typeof values) => {
			Object.assign(values, next)
		}),
		checkFeedbacks: t.mock.fn(),
		updateStatus: t.mock.fn(),
	}
	const instance = new ModuleInstance(host)
	t.after(async () => instance.destroy())
	await instance.init(config)

	const event = { id: 'event', controlId: 'button', surfaceId: undefined }
	const signal = new AbortController().signal
	const context = { type: 'action', signal, setCustomVariableValue() {} } as const
	return {
		instance,
		host,
		values,
		async add(amount: number, signal = context.signal) {
			assert.ok(actions.add)
			await actions.add.callback({ ...event, actionId: 'add', options: { amount } }, { ...context, signal })
		},
		async reset() {
			assert.ok(actions.reset)
			await actions.reset.callback({ ...event, actionId: 'reset', options: {} }, context)
		},
		async atTarget() {
			assert.ok(feedbacks.atTarget)
			return feedbacks.atTarget.callback(
				{ ...event, type: 'boolean', feedbackId: 'atTarget', options: {}, previousOptions: null },
				{ type: 'feedback', signal },
			)
		},
	}
}

await test('actions publish variables and refresh feedback when the target is reached or reset', async (t) => {
	const counter = await connect(t, { target: 3 })
	assert.deepEqual(counter.values, { count: 0, target: 3 })
	assert.equal(await counter.atTarget(), false)
	await counter.add(3)
	assert.equal(counter.values.count, 3)
	assert.equal(await counter.atTarget(), true)
	await counter.reset()
	assert.equal(counter.values.count, 0)
	assert.equal(await counter.atTarget(), false)
	assert.deepEqual(
		counter.host.checkFeedbacks.mock.calls.map((call) => call.arguments),
		[[['atTarget']], [['atTarget']], [['atTarget']]],
	)
})

await test('the counter publishes only the changed variable after initialization', async (t) => {
	const counter = await connect(t, { target: 3 })
	const writes = counter.host.setVariableValues.mock
	writes.resetCalls()
	await counter.add(1)
	await counter.instance.configUpdated({ target: 4 })
	await counter.reset()
	await counter.reset()
	assert.deepEqual(
		writes.calls.map((call) => call.arguments[0]),
		[{ count: 1 }, { target: 4 }, { count: 0 }],
	)
})

await test('invalid input leaves the last good state intact and a corrected target takes effect immediately', async (t) => {
	const counter = await connect(t)
	await counter.add(5)
	await counter.add(-1)
	await counter.instance.configUpdated({ target: 0 })
	assert.deepEqual(counter.values, { count: 5, target: 10 })
	assert.equal(counter.host.updateStatus.mock.calls.at(-1)?.arguments[0], InstanceStatus.BadConfig)
	await counter.instance.configUpdated({ target: 4 })
	assert.equal(counter.host.updateStatus.mock.calls.at(-1)?.arguments[0], InstanceStatus.Ok)
	assert.equal(await counter.atTarget(), true)
})

await test('concurrent actions accumulate independently for each connection', async (t) => {
	const first = await connect(t)
	const second = await connect(t)
	await Promise.all([first.add(1), first.add(2), second.add(4)])
	assert.equal(first.values.count, 3)
	assert.equal(second.values.count, 4)
})

await test('an already cancelled action cannot change the count', async (t) => {
	const counter = await connect(t)
	await assert.rejects(counter.add(1, AbortSignal.abort()))
	assert.equal(counter.values.count, 0)
	assert.equal(counter.host.checkFeedbacks.mock.callCount(), 1)
})

await test('destroy releases the runtime and prevents further updates', async (t) => {
	const counter = await connect(t)
	await counter.instance.destroy()
	await assert.rejects(counter.add(1), /disposed/)
	assert.equal(counter.values.count, 0)
})

await test('an invalid initial target leaves actions inactive until a valid configuration arrives', async (t) => {
	const counter = await connect(t, { target: 0 })
	await counter.add(4)
	assert.deepEqual(counter.values, {})
	assert.equal(await counter.atTarget(), false)
	assert.equal(counter.host.checkFeedbacks.mock.callCount(), 0)
	await counter.instance.configUpdated({ target: 2 })
	await counter.add(2)
	assert.deepEqual(counter.values, { count: 2, target: 2 })
	assert.equal(await counter.atTarget(), true)
})

await test('only threshold crossings recheck feedback after initialization', async (t) => {
	const counter = await connect(t, { target: 3 })
	await counter.reset()
	await counter.add(1)
	await counter.instance.configUpdated({ target: 3 })
	assert.equal(counter.host.checkFeedbacks.mock.callCount(), 1)
	await counter.add(2)
	await counter.add(1)
	assert.equal(counter.host.checkFeedbacks.mock.callCount(), 2)
	await counter.instance.configUpdated({ target: 5 })
	assert.equal(counter.host.checkFeedbacks.mock.callCount(), 3)
})
