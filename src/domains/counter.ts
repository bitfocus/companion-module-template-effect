import { Effect, Equal, Option, Ref, Schema, Semaphore, Stream } from 'effect'
import { Domain, Field } from '../module-api/index.ts'
import { Device } from '../device.ts'
import { ConfigValues, amountRange } from '../config.ts'

const Increment = Schema.Struct({
	amount: Field.integer({ label: 'Amount', ...amountRange, default: 1 }),
})

const State = Schema.Struct({
	count: Schema.Int.annotate({ title: 'Current count' }),
	target: Schema.Int.annotate({ title: 'Target count' }),
})
type State = typeof State.Type
const remaining = ({ count, target }: State) => Math.max(0, target - count)
const atTarget = ({ count, target }: State) => count >= target

class NotConfigured extends Schema.TaggedError<NotConfigured, { readonly brand: unique symbol }>()(
	'NotConfigured',
	{},
) {
	override get message() {
		return 'Set a valid target before changing the count.'
	}
}

export const counter = Domain.define({
	name: 'Counter',
	variables: State,
	actions: {
		add: { name: 'Add to count', options: Increment },
		reset: { name: 'Reset count', options: Schema.Struct({}) },
	},
	feedbacks: {
		atTarget: {
			name: 'Count has reached the target',
			options: Schema.Struct({}),
			style: { bgcolor: 0x147a44, color: 0xffffff },
		},
		remaining: {
			name: 'Amount left to reach the target',
			options: Schema.Struct({}),
			value: Schema.NullOr(Schema.Int),
		},
	},
	presets: (variable) => ({
		add: {
			name: 'Count up',
			text: `+1\n${variable('count')} / ${variable('target')}`,
			press: { id: 'add', options: { amount: 1 } },
			when: { id: 'atTarget', options: {} },
		},
		reset: { name: 'Reset count', text: 'Reset', press: { id: 'reset', options: {} } },
	}),
	handlers: Effect.fn('Counter.handlers')(function* ({ api, publish }) {
		const settings = yield* ConfigValues
		const state = yield* Ref.make(Option.none<State>())
		const writes = yield* Semaphore.make(1)

		const commit = Effect.fn('Counter.commit')(function* (previous: Option.Option<State>, next: State) {
			if (Option.isSome(previous) && Equal.equals(previous.value, next)) {
				return
			}
			yield* Ref.set(state, Option.some(next))
			yield* publish(next)
			if (Option.isNone(previous) || atTarget(previous.value) !== atTarget(next)) {
				yield* api.checkFeedbacks('atTarget', 'remaining')
			} else if (remaining(previous.value) !== remaining(next)) {
				yield* api.checkFeedbacks('remaining')
			}
		}, Effect.uninterruptible)

		const updateTarget = Effect.fn('Counter.updateTarget')(function* (target: number) {
			const previous = yield* Ref.get(state)
			yield* commit(previous, { count: Option.isSome(previous) ? previous.value.count : 0, target })
		}, Semaphore.withPermit(writes))

		const update = Effect.fn('Counter.update')(function* (change: (count: number) => number) {
			const previous = yield* Ref.get(state)
			if (Option.isNone(previous)) {
				return yield* new NotConfigured()
			}
			yield* commit(previous, { ...previous.value, count: change(previous.value.count) })
		}, Semaphore.withPermit(writes))

		const add = ({ amount }: typeof Increment.Type) => update((count) => count + amount)

		const device = yield* Device
		return {
			reactions: [
				settings.changes.pipe(
					Stream.map(({ target }) => target),
					Stream.changes,
					Stream.runForEach(updateTarget),
				),
				device.increments.pipe(
					Stream.runForEach((increment) =>
						add(increment).pipe(Effect.catch((error) => Effect.logWarning(error.message))),
					),
				),
			],
			actions: {
				add,
				reset: () => update(() => 0),
			},
			feedbacks: {
				atTarget: () => Ref.get(state).pipe(Effect.map(Option.exists(atTarget))),
				remaining: () => Ref.get(state).pipe(Effect.map(Option.map(remaining)), Effect.map(Option.getOrNull)),
			},
		}
	}),
})
