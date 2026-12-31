import { Effect, Equal, Option, Schema, Semaphore, Stream } from 'effect'
import { Domain, Field, action, feedback, value, variables } from '../module-api/index.ts'
import { Device, Increment } from '../device.ts'
import { ConfigValues, amountRange } from '../config.ts'

const AddOptions = Schema.Struct({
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

export const counter = Domain.define(
	{
		device: Device,
		targets: ConfigValues.select(({ target }) => target),
		state: variables(State),
		writes: Semaphore.make(1),
	},
	({ device, targets, state, writes, refresh }) => {
		const commit = Effect.fn('Counter.commit')(function* (previous: Option.Option<State>, next: State) {
			if (Option.isSome(previous) && Equal.equals(previous.value, next)) {
				return
			}
			yield* state.publish(next)
			if (Option.isNone(previous) || atTarget(previous.value) !== atTarget(next)) {
				yield* refresh('atTarget', 'remaining')
			} else if (remaining(previous.value) !== remaining(next)) {
				yield* refresh('remaining')
			}
		}, Effect.uninterruptible)

		const updateTarget = Effect.fn('Counter.updateTarget')(function* (target: number) {
			const previous = yield* state.get
			yield* commit(previous, { count: Option.isSome(previous) ? previous.value.count : 0, target })
		}, Semaphore.withPermit(writes))

		const update = Effect.fn('Counter.update')(function* (change: (count: number) => number) {
			const previous = yield* state.get
			if (Option.isNone(previous)) {
				return yield* new NotConfigured()
			}
			yield* commit(previous, { ...previous.value, count: change(previous.value.count) })
		}, Semaphore.withPermit(writes))

		const add = ({ amount }: typeof AddOptions.Type) => update((count) => count + amount)

		return {
			name: 'Counter',
			variables: state,
			actions: {
				add: action({ name: 'Add to count', options: AddOptions, run: add }),
				reset: action({ name: 'Reset count', run: () => update(() => 0) }),
			},
			feedbacks: {
				atTarget: feedback({
					name: 'Count has reached the target',
					style: { bgcolor: 0x147a44, color: 0xffffff },
					when: () => state.get.pipe(Effect.map(Option.exists(atTarget))),
				}),
				remaining: value({
					name: 'Amount left to reach the target',
					result: Schema.NullOr(Schema.Int),
					read: () => state.get.pipe(Effect.map(Option.map(remaining)), Effect.map(Option.getOrNull)),
				}),
			},
			presets: {
				add: {
					name: 'Count up',
					text: `+1\n${state.text('count')} / ${state.text('target')}`,
					press: { id: 'add', options: { amount: 1 } },
					when: { id: 'atTarget' },
				},
				reset: { name: 'Reset count', text: 'Reset', press: { id: 'reset' } },
			},
			reactions: [
				targets.changes.pipe(Stream.runForEach(updateTarget)),
				device
					.receive(Increment)
					.pipe(
						Stream.runForEach((increment) =>
							add(increment).pipe(Effect.catch((error) => Effect.logWarning(error.message))),
						),
					),
			],
		}
	},
)
