import { Effect, Option, Schema, Stream } from 'effect'
import { Color } from '../colors.ts'
import { Action, Domain, Feedback, Field, Preset, Value, Variables } from '../module-api/index.ts'
import { Increment, RemoteSession } from '../remote-session.ts'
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

export const counter = Effect.gen(function* () {
	const targets = yield* ConfigValues.select(({ target }) => target)
	const state = yield* Variables.make(State)
	const progress = state.changes('count', 'target')
	const updateTarget = (target: number) => state.update(({ count = 0 }) => ({ count, target }))
	const update = Effect.fn('Counter.update')(function* (change: (count: number) => number) {
		if (Option.isNone(yield* state.read('target'))) {
			return yield* new NotConfigured()
		}
		yield* state.update(({ count = 0 }) => ({ count: change(count) }))
	})

	const add = ({ amount }: typeof AddOptions.Type) => update((count) => count + amount)

	const Add = Action.make('add', { name: 'Add to count', options: AddOptions, run: add })
	const Reset = Action.make('reset', { name: 'Reset count', run: () => update(() => 0) })
	const AtTarget = Feedback.make('atTarget', {
		name: 'Count has reached the target',
		style: { bgcolor: Color.green, color: Color.white },
		when: progress.pipe(Stream.map(atTarget)),
	})
	const Remaining = Value.make('remaining', {
		name: 'Amount left to reach the target',
		result: Schema.Int,
		from: progress.pipe(Stream.map(remaining)),
	})

	return Domain.make('Counter', {
		variables: state,
		actions: [Add, Reset],
		feedbacks: [AtTarget, Remaining],
		presets: [
			Preset.make('add', {
				name: 'Count up',
				text: `+1\n${state.text('count')} / ${state.text('target')}`,
				press: Add.with({ amount: 1 }),
				when: AtTarget.with(),
			}),
			Preset.make('reset', { name: 'Reset count', text: 'Reset', press: Reset.with() }),
		],
		reactions: [
			targets.changes.pipe(Stream.runForEach(updateTarget)),
			RemoteSession.receive(Increment).pipe(
				Stream.runForEach((increment) =>
					add(increment).pipe(Effect.catch((error) => Effect.logWarning(error.message))),
				),
			),
		],
	})
})
