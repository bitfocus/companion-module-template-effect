import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { CompanionMigrationAction } from '@companion-module/base'
import { Effect } from 'effect'
import { UpgradeScripts } from '../src/module-api/entrypoint.ts'
import { toUpgradeScript, UpgradeInput, Upgrade } from '../src/module-api/upgrades.ts'

const context = { currentConfig: { target: 3 } }
const props = { config: null, secrets: null, actions: [], feedbacks: [] }

await test('the static upgrade fills only missing amounts and is safe to replay', () => {
	const action: CompanionMigrationAction = { id: 'a', controlId: 'button', actionId: 'add', options: {} }
	const actions = [
		action,
		{ ...action, id: 'b', options: { amount: { isExpression: true, value: '$(counter:count)' } } },
		{ ...action, id: 'c', options: { amount: { isExpression: false, value: 4 } } },
		{ ...action, id: 'd', actionId: 'reset' },
	] satisfies CompanionMigrationAction[]

	const upgrade = UpgradeScripts[0]
	const result = upgrade(context, { ...props, actions })
	assert.deepEqual(result, {
		updatedConfig: null,
		updatedActions: [{ ...action, options: { amount: { isExpression: false, value: 1 } } }],
		updatedFeedbacks: [],
	})
	assert.deepEqual(action.options, {})
	assert.deepEqual(upgrade(context, { ...props, actions: result.updatedActions }).updatedActions, [])
})

await test('each script receives its own call inputs and runs only when requested', () => {
	const calls: number[] = []
	const step = (index: number): Upgrade =>
		Effect.gen(function* () {
			const { context, props } = yield* UpgradeInput
			calls.push(index)
			return { updatedConfig: props.config ?? context.currentConfig, updatedActions: [], updatedFeedbacks: [] }
		})

	const scripts = [step(0), step(1)].map(toUpgradeScript)
	assert.deepEqual(calls, [])
	assert.deepEqual(scripts[1](context, props).updatedConfig, { target: 3 })
	assert.deepEqual(calls, [1])
	assert.deepEqual(scripts[1](context, { ...props, config: { target: 8 } }).updatedConfig, { target: 8 })
	assert.deepEqual(calls, [1, 1])
})

await test('all built-in migrations run as isolated reusable effects', () => {
	const literal = { isExpression: false, value: 'true' } as const
	const saved = {
		...props,
		actions: [{ id: 'a', controlId: 'c', actionId: 'read', options: { destination: literal } }],
		feedbacks: [{ id: 'f', controlId: 'c', feedbackId: 'flag', options: { invert: literal, bg: literal } }],
	}
	const run = (upgrade: Upgrade) => toUpgradeScript(upgrade)(context, saved)
	assert.deepEqual(run(Upgrade.empty), {
		updatedActions: [],
		updatedFeedbacks: [],
		updatedConfig: null,
		updatedSecrets: null,
	})
	assert.deepEqual(run(Upgrade.booleanFeedback({ flag: true })).updatedFeedbacks[0].style, { bgcolor: literal })
	assert.deepEqual(run(Upgrade.builtinInvert({ flag: 'invert' })).updatedFeedbacks[0].isInverted, {
		isExpression: false,
		value: true,
	})
	assert.deepEqual(run(Upgrade.actionResultStore({ read: 'destination' })).updatedActions[0].storeResult, {
		type: 'custom-variable',
		variableName: literal,
	})
	assert.deepEqual(saved.feedbacks[0].options, { invert: literal, bg: literal })
	assert.deepEqual(saved.actions[0].options, { destination: literal })
	assert.deepEqual(Effect.runSync(Upgrade.booleanExpression(literal)), { isExpression: false, value: true })
	assert.deepEqual(Effect.runSync(Upgrade.numericExpression({ isExpression: false, value: '4' })), {
		isExpression: false,
		value: 4,
	})
})
