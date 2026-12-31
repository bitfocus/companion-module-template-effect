import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect, Option, Schema } from 'effect'
import type { CompanionInputFieldBase } from '@companion-module/base'
import { Field } from '../src/module-api/index.ts'
import { actionFields, configFields, feedbackFields } from '../src/module-api/fields.ts'
import { Json } from '../src/module-api/json.ts'

const choices = [
	{ id: 'a', label: 'A' },
	{ id: 'b', label: 'B' },
] as const
const common = {
	info: Field.staticText({ label: 'About', value: 'Example' }),
	text: Field.text({ label: 'Name', minLength: 1, regex: '/^[a-z]+$/i', default: 'demo', multiline: true }),
	active: Field.checkbox({ label: 'Active', default: true }),
	level: Field.number({ label: 'Level', min: 0, max: 1, step: 0.1, default: 0.5, range: true }),
	mode: Field.dropdown({ label: 'Mode', choices, default: 'a' }),
	channels: Field.multiDropdown({ label: 'Channels', choices, default: ['a'], minSelection: 1, maxSelection: 2 }),
	color: Field.color({ label: 'Color', default: 0xff0000 }),
}
const config = Schema.Struct({
	...common,
	device: Field.bonjourDevice({ label: 'Device' }),
	token: Field.secret({ label: 'Token' }),
})
const action = Schema.Struct({ ...common, variable: Field.customVariable({ label: 'Destination' }) })

await test('every SDK field has a schema, and each form exposes only legal editors', () => {
	const types = {
		'static-text': true,
		textinput: true,
		checkbox: true,
		number: true,
		dropdown: true,
		multidropdown: true,
		colorpicker: true,
		'bonjour-device': true,
		'secret-text': true,
		'custom-variable': true,
	} satisfies Record<CompanionInputFieldBase['type'], true>
	const fields = configFields(config)
	const actions = actionFields(action)
	assert.deepEqual(new Set([...fields, ...actions].map((field) => field.type)), new Set(Object.keys(types)))
	assert.equal(feedbackFields(Schema.Struct(common)).length, 7)
	assert.ok(fields.every((item) => item.width > 0))
	assert.ok(actions.every((item) => !('width' in item)))
	assert.throws(() => configFields(action), /action options/)
	assert.throws(() => feedbackFields(action), /action options/)
	assert.throws(() => actionFields(config), /configuration/)
})

await test('choices, constraints and defaults drive the decoded handler types', async () => {
	const program = Effect.gen(function* () {
		const decode = Json.decode(config)
		const defaults = yield* decode({})
		const mode: 'a' | 'b' = defaults.mode
		assert.equal(mode, 'a')
		assert.equal(defaults.color, 0xff0000)
		assert.equal(defaults.level, 0.5)
		assert.equal(defaults.active, true)
		assert.ok(Option.isNone(defaults.device))
		const next = yield* decode({ device: 'switch.local', channels: ['b', 'a'] })
		assert.deepEqual(next.device, Option.some('switch.local'))
		assert.deepEqual(next.channels, ['b', 'a'])
		assert.equal((yield* Json.object(config)(next)).device, 'switch.local')
		for (const input of [
			{ level: 2 },
			{ text: '123' },
			{ mode: 'c' },
			{ channels: [] },
			{ channels: ['a', 'a'] },
			{ channels: ['c'] },
			{ color: 'red' },
		]) {
			assert.ok(yield* Effect.isFailure(decode(input)))
		}
		const extended = Schema.Struct({
			mode: Field.dropdown({ label: 'Mode', choices, allowCustom: true, default: 'custom' }),
			color: Field.color({ label: 'Color', returnType: 'string', default: '#abcdef' }),
		})
		const custom = yield* Json.decode(extended)({ mode: 'other' })
		assert.deepEqual(custom, { mode: 'other', color: '#abcdef' })
	})
	await Effect.runPromise(program)
})

await test('stored fields have no editor and cannot appear in action or feedback options', () => {
	const data = Schema.Struct({ cache: Field.stored(Schema.Int) })
	assert.deepEqual(configFields(data), [])
	assert.throws(() => actionFields(data), /configuration/)
	assert.throws(() => feedbackFields(data), /configuration/)
	assert.throws(
		() => configFields(Schema.Struct({ key: Field.stored(Field.secret({ label: 'Key' })) })),
		/plain schema/,
	)
})
