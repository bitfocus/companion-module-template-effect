import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import {
	InstanceStatus,
	type CompanionActionDefinitions,
	type CompanionFeedbackDefinitions,
} from '@companion-module/base'
import ModuleInstance from '../src/entrypoint.ts'
import { setTimeout as wait } from 'node:timers/promises'

// Changes that do not come from an action are collected for up to 50 ms.
// Short steps let the module keep up when the machine is busy.
const pause = async (steps: number) => {
	for (let step = 0; step < steps; step++) {
		await wait(10)
	}
}
const sent = () => pause(12)

// A feedback follows a change right after the action that caused it.
const settled = () => pause(3)

async function connect(t: TestContext, config: { target?: number; url?: string } = {}) {
	let actions: CompanionActionDefinitions<{
		add: { options: { amount: number } }
		reset: { options: Record<string, never> }
	}>
	let feedbacks: CompanionFeedbackDefinitions<{
		atTarget: { type: 'boolean'; options: Record<string, never> }
		remaining: { type: 'value'; options: Record<string, never> }
	}>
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
		setVariableDefinitions: t.mock.fn(),
		setPresetDefinitions: t.mock.fn(),
		setVariableValues: t.mock.fn((next: typeof values) => {
			Object.assign(values, next)
		}),
		checkFeedbacks: t.mock.fn(),
		checkFeedbacksById: t.mock.fn(),
		updateStatus: t.mock.fn(),
	}
	const instance = new ModuleInstance(host)
	t.after(async () => instance.destroy())
	await instance.init(config)
	await sent()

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
		async remaining() {
			await settled()
			assert.ok(feedbacks.remaining && feedbacks.remaining.type === 'value')
			return feedbacks.remaining.callback(
				{
					...event,
					id: 'remaining',
					type: 'value',
					feedbackId: 'remaining',
					options: {},
					previousOptions: null,
				},
				{ type: 'feedback', signal },
			)
		},
		async atTarget() {
			await settled()
			assert.ok(feedbacks.atTarget)
			return feedbacks.atTarget.callback(
				{
					...event,
					id: 'atTarget',
					type: 'boolean',
					feedbackId: 'atTarget',
					options: {},
					previousOptions: null,
				},
				{ type: 'feedback', signal },
			)
		},
	}
}

await test('Count up links the action, feedback and live variables on one preset', async (t) => {
	const counter = await connect(t, { target: 3 })
	assert.deepEqual(counter.host.setVariableDefinitions.mock.calls[0].arguments[0], {
		count: { name: 'Current count' },
		target: { name: 'Target count' },
	})
	assert.partialDeepStrictEqual(counter.host.setPresetDefinitions.mock.calls[0].arguments[1], {
		add: {
			name: 'Count up',
			style: { text: '+1\n$(counter:count) / $(counter:target)' },
			steps: [{ down: [{ actionId: 'add', options: { amount: 1 } }] }],
			feedbacks: [{ feedbackId: 'atTarget', options: {}, style: { bgcolor: 0x147a44 } }],
		},
	})
	for (const count of [1, 2, 3]) {
		await counter.add(1)
		assert.equal(counter.values.count, count)
		assert.equal(await counter.remaining(), 3 - count)
		assert.equal(await counter.atTarget(), count === 3)
	}
})

await test('actions publish variables and refresh feedback when the target is reached or reset', async (t) => {
	const counter = await connect(t, { target: 3 })
	assert.deepEqual(counter.values, { count: 0, target: 3, selectedSource: '' })
	assert.equal(await counter.atTarget(), false)
	await counter.add(3)
	assert.equal(counter.values.count, 3)
	assert.equal(await counter.atTarget(), true)
	await counter.reset()
	assert.equal(counter.values.count, 0)
	assert.equal(await counter.atTarget(), false)
	assert.deepEqual(
		counter.host.checkFeedbacksById.mock.calls.map((call) => call.arguments),
		[[['atTarget']], [['atTarget']]],
	)
})

await test('the counter publishes only the changed variable after initialization', async (t) => {
	const counter = await connect(t, { target: 3 })
	const writes = counter.host.setVariableValues.mock
	writes.resetCalls()
	await counter.add(1)
	await counter.instance.configUpdated({ target: 4 })
	await sent()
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
	await sent()
	assert.deepEqual(counter.values, { count: 5, target: 10, selectedSource: '' })
	assert.equal(counter.host.updateStatus.mock.calls.at(-1)?.arguments[0], InstanceStatus.BadConfig)
	await counter.instance.configUpdated({ target: 4 })
	await sent()
	assert.equal(counter.host.updateStatus.mock.calls.at(-1)?.arguments[0], InstanceStatus.Ok)
	assert.equal(await counter.atTarget(), true)
})

await test('concurrent actions accumulate independently for each connection', async (t) => {
	const first = await connect(t, { target: 3 })
	const second = await connect(t, { target: 7 })
	await Promise.all([first.add(1), first.add(2), second.add(4)])
	assert.deepEqual(first.values, { count: 3, target: 3, selectedSource: '' })
	assert.deepEqual(second.values, { count: 4, target: 7, selectedSource: '' })
	await first.instance.configUpdated({ target: 5 })
	assert.equal(await first.remaining(), 2)
	assert.equal(await second.remaining(), 3)
})

await test('an already cancelled action cannot change the count', async (t) => {
	const counter = await connect(t)
	await assert.rejects(counter.add(1, AbortSignal.abort()))
	assert.equal(counter.values.count, 0)
	assert.equal(counter.host.checkFeedbacksById.mock.callCount(), 0)
})

await test('destroy releases the runtime and prevents further updates', async (t) => {
	const counter = await connect(t)
	await counter.instance.destroy()
	await assert.rejects(counter.add(1), /disposed/)
	assert.equal(counter.values.count, 0)
})

await test('shutting down with invalid settings does not report a healthy module', async (t) => {
	const counter = await connect(t, { target: 0 })
	await counter.instance.destroy()
	assert.deepEqual(
		counter.host.updateStatus.mock.calls.map((call) => call.arguments[0]),
		[InstanceStatus.BadConfig],
	)
})

await test('an invalid initial target leaves actions inactive until a valid configuration arrives', async (t) => {
	const counter = await connect(t, { target: 0 })
	await counter.add(4)
	assert.deepEqual(counter.values, {})
	assert.equal(await counter.remaining(), null)
	assert.equal(await counter.atTarget(), false)
	assert.equal(counter.host.checkFeedbacksById.mock.callCount(), 0)
	await counter.instance.configUpdated({ target: 2 })
	await sent()
	await counter.add(2)
	assert.deepEqual(counter.values, { count: 2, target: 2, selectedSource: '' })
	assert.equal(await counter.atTarget(), true)
})

await test('each feedback is checked only when its own result changes', async (t) => {
	const counter = await connect(t, { target: 3 })
	const checks = async () => {
		await sent()
		const { calls } = counter.host.checkFeedbacksById.mock
		const ids = calls
			.flatMap((call) => call.arguments)
			.flat()
			.map(String)
		counter.host.checkFeedbacksById.mock.resetCalls()
		return ids.toSorted()
	}
	assert.equal(await counter.remaining(), 3)
	assert.equal(await counter.atTarget(), false)
	await counter.reset()
	assert.deepEqual(await checks(), [])
	await counter.add(1)
	await counter.instance.configUpdated({ target: 3 })
	assert.deepEqual(await checks(), ['remaining'])
	await counter.add(2)
	assert.deepEqual(await checks(), ['atTarget', 'remaining'])
	await counter.add(1)
	assert.deepEqual(await checks(), [])
	await counter.instance.configUpdated({ target: 5 })
	assert.deepEqual(await checks(), ['atTarget', 'remaining'])
	assert.equal(await counter.remaining(), 1)
})
