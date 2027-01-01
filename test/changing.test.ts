import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { CompanionVariableDefinitions } from '@companion-module/base'
import { Deferred, Effect, Fiber, Layer, Logger, Result, Schema, Stream, SubscriptionRef } from 'effect'
import type { DomainRegistry } from '../src/module-api/domain-registry.ts'
import { type DomainServices, type Mountable, mount } from '../src/module-api/domain.ts'
import { configFields } from '../src/module-api/fields.ts'
import {
	Action,
	type ActionContext,
	type ActionDefinitions,
	Domain,
	Feedback,
	type FeedbackDefinitions,
	Field,
	LiveMap,
	Preset,
	type PresetDefinitions,
	Send,
	Variable,
} from '../src/module-api/index.ts'
import { DefaultSend } from '../src/module-api/send.ts'
import { settle } from '../src/module-api/settle.ts'
import { testApi, withDomains } from './api.ts'

interface Port {
	readonly id: number
	readonly label: string
}
const camera = { id: 1, label: 'Camera' }
const replay = { id: 2, label: 'Replay' }

// What Companion knows, and how often it was told.
function companion() {
	const shown = {
		actions: {} as ActionDefinitions,
		feedbacks: {} as FeedbackDefinitions,
		presets: {} as PresetDefinitions,
		variables: {} as CompanionVariableDefinitions,
		updates: 0,
		asked: [] as string[],
		checked: [] as string[],
		values: [] as object[],
		logs: [] as string[],
	}
	const api = testApi({
		setActionDefinitions: (next) =>
			Effect.sync(() => {
				shown.actions = next
				shown.updates++
			}),
		setFeedbackDefinitions: (next) =>
			Effect.sync(() => {
				shown.feedbacks = next
			}),
		setPresetDefinitions: (_, next) =>
			Effect.sync(() => {
				shown.presets = next
			}),
		setVariableDefinitions: (next) =>
			Effect.sync(() => {
				shown.variables = next
			}),
		setVariableValues: (next) =>
			Effect.sync(() => {
				// Companion ignores a value that it does not know the variable of.
				for (const [id, value] of Object.entries(next)) {
					assert.ok(value === undefined || id in shown.variables, id)
				}
				shown.values.push(next)
			}),
		checkFeedbacks: (...ids) =>
			Effect.sync(() => {
				shown.asked.push(...ids)
			}),
		checkFeedbacksById: (...ids) =>
			Effect.sync(() => {
				shown.checked.push(...ids)
			}),
	})
	const press = (id: string, options: Record<string, number | string> = {}) =>
		Effect.suspend(() => {
			const action = shown.actions[id]
			assert.ok(action)
			return action.callback({ actionId: id, options, id: 'a', controlId: 'b', surfaceId: undefined })
		})
	const read = (button: string, options: Record<string, number | string>, id = 'routed') =>
		Effect.suspend(() => {
			const feedback = shown.feedbacks[id]
			assert.ok(feedback)
			const event = { feedbackId: id, options, id: button, controlId: 'b', previousOptions: null }
			return feedback.type === 'boolean'
				? feedback.callback({ ...event, type: 'boolean' })
				: feedback.callback({ ...event, type: 'value' })
		})
	const choices = (id: string) => {
		const action = shown.actions[id]
		const [option] = action ? action.options : []
		return option?.type === 'dropdown' || option?.type === 'multidropdown'
			? { default: option.default, ids: option.choices.map((choice) => choice.id) }
			: undefined
	}
	const logger = Logger.make(({ message }) => {
		shown.logs.push(String(message))
	})
	const run = (
		domains: readonly Mountable<never>[],
		check: Effect.Effect<void, never, DomainServices | DomainRegistry | ActionContext>,
	) =>
		Effect.runPromise(
			mount(domains).pipe(
				Effect.andThen(wait),
				Effect.andThen(check),
				withDomains,
				Effect.scoped,
				Effect.provideService(DefaultSend, Send.immediately),
				Effect.provide(Layer.provideMerge(Logger.layer([logger]), api)),
			),
		)
	return { shown, press, read, choices, run }
}
// A change crosses a few streams, and then goes to Companion together with the others.
const wait = Effect.repeat(settle, { times: 5 })
const portsRef = (ports: readonly Port[]) => Effect.runPromise(SubscriptionRef.make(ports))

await test('a dropdown gets new choices, and the buttons that use it keep running', async () => {
	const { shown, press, read, choices, run } = companion()
	const ports = await portsRef([camera])
	const routed = await Effect.runPromise(SubscriptionRef.make(1))
	const options = Schema.Struct({
		source: Field.dropdown({ label: 'Source', choices: SubscriptionRef.changes(ports) }),
	})
	const started: number[] = []
	const routes: number[] = []
	const Routed = Feedback.make('routed', {
		name: 'Routed',
		options,
		style: {},
		when: ({ source }) => {
			started.push(source)
			return SubscriptionRef.changes(routed).pipe(Stream.map((current) => current === source))
		},
	})
	const Route = Action.make('route', {
		name: 'Route',
		options,
		run: ({ source }) => Effect.sync(() => routes.push(source)),
	})
	const program = Effect.gen(function* () {
		assert.deepEqual(choices('route'), { default: 1, ids: [1] })
		assert.equal(shown.updates, 1)
		assert.equal(yield* read('one', { source: 1 }), true)
		assert.equal(yield* read('two', { source: 2 }), false)
		assert.deepEqual(started, [1])

		// Both controls follow the list, and Companion hears about it once.
		yield* SubscriptionRef.set(ports, [camera, replay])
		yield* wait
		assert.deepEqual(choices('route'), { default: 1, ids: [1, 2] })
		assert.equal(shown.updates, 2)
		assert.deepEqual(started, [1, 2])
		// An expression can return the number as text. A missing option gets the first choice.
		yield* press('route', { source: '2' })
		yield* press('route')
		assert.deepEqual(routes, [2, 1])

		yield* SubscriptionRef.set(routed, 2)
		yield* wait
		assert.deepEqual(shown.checked.splice(0).toSorted(), ['one', 'two'])
		// A button whose choice disappears turns off, and continues when it is back.
		yield* SubscriptionRef.set(ports, [camera])
		yield* wait
		assert.deepEqual(shown.checked.splice(0), ['two'])
		assert.equal(yield* read('two', { source: 2 }), false)
		yield* press('route', { source: 2 })
		assert.deepEqual(routes, [2, 1])
		assert.ok(shown.logs.includes('The selected choice is unavailable: source'))
		yield* SubscriptionRef.set(ports, [camera, replay])
		yield* wait
		assert.deepEqual(shown.checked, ['two'])
		assert.equal(yield* read('two', { source: 2 }), true)
		assert.deepEqual(started, [1, 2, 2])
	})
	await run([Domain.make('Panel', { actions: [Route], feedbacks: [Routed] })], program)
})

await test('a control is hidden while there is nothing to choose from', async () => {
	const { shown, read, choices, run } = companion()
	const ports = await portsRef([])
	const changes = SubscriptionRef.changes(ports)
	let running = 0
	const pick = (
		id: string,
		field: Pick<Parameters<typeof Field.dropdown>[0], 'allowCustom' | 'allowInvalidValues'>,
	) =>
		Action.make(id, {
			name: id,
			options: Schema.Struct({ source: Field.dropdown({ label: 'Source', choices: changes, ...field }) }),
			run: () => Effect.void,
		})
	const Several = Action.make('several', {
		name: 'Several',
		options: Schema.Struct({ sources: Field.multiDropdown({ label: 'Sources', choices: changes, default: [2] }) }),
		run: () => Effect.void,
	})
	const Routed = Feedback.make('routed', {
		name: 'Routed',
		options: Schema.Struct({ source: Field.dropdown({ label: 'Source', choices: changes }) }),
		style: {},
		when: () =>
			Stream.unwrap(
				Effect.acquireRelease(
					Effect.sync(() => running++),
					() => Effect.sync(() => running--),
				).pipe(Effect.as(Stream.concat(Stream.make(true), Stream.never))),
			),
	})
	const program = Effect.gen(function* () {
		assert.deepEqual(Object.keys(shown.actions), ['custom', 'anything'])
		assert.deepEqual(Object.keys(shown.feedbacks), [])
		yield* SubscriptionRef.set(ports, [camera, replay])
		yield* wait
		assert.deepEqual(Object.keys(shown.actions), ['plain', 'custom', 'anything', 'several'])
		assert.deepEqual(choices('several'), { default: [2], ids: [1, 2] })
		// Companion did not know this feedback before, so its buttons have to be read.
		assert.deepEqual(shown.asked, ['routed'])
		assert.equal(yield* read('one', { source: 1 }), true)
		assert.equal(running, 1)
		// Nobody tells us about buttons that are removed while the feedback is hidden.
		yield* SubscriptionRef.set(ports, [])
		yield* wait
		assert.deepEqual(Object.keys(shown.feedbacks), [])
		assert.equal(running, 0)
		yield* SubscriptionRef.set(ports, [camera])
		yield* wait
		assert.deepEqual(shown.asked, ['routed', 'routed'])
		assert.equal(yield* read('one', { source: 1 }), true)
		assert.deepEqual(shown.logs, [])
	})
	const actions = [
		pick('plain', {}),
		pick('custom', { allowCustom: true }),
		pick('anything', { allowInvalidValues: true }),
	]
	await run([Domain.make('Panel', { actions: [...actions, Several], feedbacks: [Routed] })], program)
})

await test('variables and presets from a stream follow it, and values wait for their variable', async () => {
	const { shown, run } = companion()
	const ports = await portsRef([camera])
	const changes = SubscriptionRef.changes(ports)
	const labels = Domain.make('Labels', {
		variables: changes.pipe(
			Stream.map((ports) =>
				ports.map(({ id, label }) => Variable.make(`label_${id}`, { name: `Label ${id}`, value: label })),
			),
		),
		presets: changes.pipe(
			Stream.map((ports) =>
				ports.map(({ id, label }) => Preset.make(`show_${id}`, { name: label, text: label })),
			),
		),
	})
	const program = Effect.gen(function* () {
		assert.deepEqual(shown.variables, { label_1: { name: 'Label 1' } })
		assert.deepEqual(shown.values.splice(0), [{ label_1: 'Camera' }])
		yield* SubscriptionRef.set(ports, [camera, replay])
		yield* wait
		assert.deepEqual(shown.values.splice(0), [{ label_2: 'Replay' }])
		assert.deepEqual(Object.keys(shown.presets), ['show_1', 'show_2'])
		yield* SubscriptionRef.set(ports, [{ ...camera, label: 'Jib' }])
		yield* wait
		assert.deepEqual(shown.values.splice(0), [{ label_2: undefined }, { label_1: 'Jib' }])
		assert.deepEqual(Object.keys(shown.variables), ['label_1'])
		// A variable that comes back has its value again, also when that is the same.
		yield* SubscriptionRef.set(ports, [{ ...camera, label: 'Jib' }, replay])
		yield* wait
		assert.deepEqual(shown.values, [{ label_2: 'Replay' }])
	})
	await run([labels], program)
})

await test('a variable can follow a stream of its own', async () => {
	const { shown, run } = companion()
	const ports = await portsRef([camera, replay])
	const levels = await Effect.runPromise(LiveMap.make<number, number>())
	const following = new Map<number, number>()
	const count = (id: number, by: number) => Effect.sync(() => following.set(id, (following.get(id) ?? 0) + by))
	const level = (id: number) =>
		Stream.unwrap(
			Effect.acquireRelease(count(id, 1), () => count(id, -1)).pipe(
				Effect.as(levels.follow(id).pipe(Stream.filterMap(Result.fromOption(() => undefined)))),
			),
		)
	const meters = Domain.make('Meters', {
		variables: SubscriptionRef.changes(ports).pipe(
			Stream.map((ports) =>
				ports.map(({ id, label }) => Variable.make(`level_${id}`, { name: label, value: level(id) })),
			),
		),
	})
	const program = Effect.gen(function* () {
		// Without a value yet, Companion only hears that they exist.
		assert.deepEqual(Object.keys(shown.variables), ['level_1', 'level_2'])
		assert.deepEqual(shown.values, [])
		yield* levels.set([[2, 5]])
		yield* wait
		assert.deepEqual(shown.values.splice(0), [{ level_2: 5 }])
		assert.equal(shown.updates, 1)
		// A new name starts a new stream, and the value stays.
		yield* SubscriptionRef.set(ports, [camera, { ...replay, label: 'Jib' }])
		yield* wait
		assert.deepEqual(shown.variables, { level_1: { name: 'Camera' }, level_2: { name: 'Jib' } })
		assert.deepEqual(shown.values, [])
		yield* SubscriptionRef.set(ports, [camera])
		yield* wait
		assert.deepEqual(shown.values.splice(0), [{ level_2: undefined }])
		assert.deepEqual(
			[...following],
			[
				[1, 1],
				[2, 0],
			],
		)
		yield* levels.set([[2, 6]])
		yield* wait
		assert.deepEqual(shown.values, [])
	})
	await run([meters], program)
	assert.ok([...following.values()].every((total) => total === 0))
})

await test('a variable whose stream fails is cleared, and the others go on', async () => {
	const { shown, run } = companion()
	const level = await Effect.runPromise(SubscriptionRef.make(1))
	const broken = await Effect.runPromise(Deferred.make<never, { readonly message: string }>())
	const domain = Domain.make('Meters', {
		variables: [
			Variable.make('works', { name: 'Works', value: SubscriptionRef.changes(level) }),
			Variable.make('breaks', {
				name: 'Breaks',
				value: Stream.concat(Stream.make('on'), Stream.fromEffect(Deferred.await(broken))),
			}),
			Variable.make('fixed', { name: 'Fixed', value: 'always' }),
		],
	})
	const program = Effect.gen(function* () {
		assert.deepEqual(shown.values.splice(0), [{ works: 1, breaks: 'on', fixed: 'always' }])
		yield* Deferred.fail(broken, { message: 'The meter is gone.' })
		yield* SubscriptionRef.set(level, 2)
		yield* wait
		assert.deepEqual(Object.assign({}, ...shown.values), { works: 2, breaks: undefined })
		assert.deepEqual(shown.logs, ['The meter is gone.'])
	})
	await run([domain], program)
})

await test('a mistake in a list from a device is reported, and the rest still works', async () => {
	const { shown, press, run } = companion()
	const names = await Effect.runPromise(SubscriptionRef.make<readonly string[]>(['one']))
	const pressed: string[] = []
	const named = (name: string) => Action.make(name, { name, run: () => Effect.sync(() => pressed.push(name)) })
	const program = Effect.gen(function* () {
		yield* SubscriptionRef.set(names, ['one', 'fixed', 'two'])
		yield* wait
		assert.deepEqual(Object.keys(shown.actions), ['fixed', 'one', 'two'])
		assert.deepEqual(shown.logs, ['Duplicate action id "fixed". Only the first one is used.'])
		yield* press('two')
		assert.deepEqual(pressed, ['two'])
	})
	await run(
		[
			Domain.make('Fixed', { actions: [named('fixed')] }),
			Domain.make('Device', {
				actions: SubscriptionRef.changes(names).pipe(Stream.map((names) => names.map(named))),
			}),
		],
		program,
	)
})

await test('a new list leaves the controls that are still in it alone', async () => {
	const { shown, press, read, run } = companion()
	const isLarge = await Effect.runPromise(SubscriptionRef.make(false))
	const release = await Effect.runPromise(Deferred.make<void>())
	let starts = 0
	let finished = false
	const Slow = Action.make('slow', {
		name: 'Slow',
		run: () =>
			Effect.andThen(
				Deferred.await(release),
				Effect.sync(() => {
					finished = true
				}),
			),
	})
	const Extra = Action.make('extra', { name: 'Extra', run: () => Effect.void })
	const Kept = Feedback.make('kept', {
		name: 'Kept',
		style: {},
		when: Stream.suspend(() => {
			starts++
			return Stream.concat(Stream.make(true), Stream.never)
		}),
	})
	const Other = Feedback.make('other', { name: 'Other', style: {}, when: Stream.make(true) })
	const large = SubscriptionRef.changes(isLarge)
	const domain = Domain.make('Panel', {
		actions: large.pipe(Stream.map((isLarge) => (isLarge ? [Extra] : [Slow]))),
		feedbacks: large.pipe(Stream.map((isLarge) => (isLarge ? [Kept, Other] : [Kept]))),
	})
	const program = Effect.gen(function* () {
		const pending = yield* Effect.forkChild(press('slow'), { startImmediately: true })
		assert.equal(yield* read('a', {}, 'kept'), true)
		yield* SubscriptionRef.set(isLarge, true)
		yield* wait
		assert.deepEqual(Object.keys(shown.actions), ['extra'])
		assert.deepEqual(shown.asked, ['kept', 'other'])
		assert.equal(yield* read('a', {}, 'kept'), true)
		assert.equal(starts, 1)
		// It was already running, so it finishes.
		yield* Deferred.succeed(release, undefined)
		yield* Fiber.join(pending)
		assert.ok(finished)
	})
	await run([domain], program)
})

await test('settings need a list of choices, because their form is made only once', () => {
	const form = Schema.Struct({ source: Field.dropdown({ label: 'Source', choices: Stream.make([camera]) }) })
	assert.throws(() => configFields(form), /"source" needs a list of choices/)
})
