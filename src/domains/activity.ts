import { Effect, Option, Schema, Semaphore, Stream } from 'effect'
import { Device, Increment } from '../device.ts'
import { Domain, action, feedback, variables } from '../module-api/index.ts'

const State = Schema.Struct({
	updates: Schema.Int.annotate({ title: 'Remote updates received' }),
	lastAmount: Schema.Int.annotate({ title: 'Last remote increment' }),
})

export const activity = Domain.define(
	{ device: Device, state: variables(State), writes: Semaphore.make(1) },
	({ device, state, writes, refresh }) => {
		const updates = state.get.pipe(
			Effect.map(Option.match({ onNone: () => 0, onSome: (current) => current.updates })),
		)
		const record = Effect.fn('Activity.record')(
			function* (amount: number) {
				const previous = yield* updates
				const next = amount === 0 ? 0 : previous + 1
				yield* state.publish({ updates: next, lastAmount: amount })
				if ((previous === 0) !== (next === 0)) {
					yield* refresh('hasActivity')
				}
			},
			Effect.uninterruptible,
			Semaphore.withPermit(writes),
		)

		return {
			name: 'Remote activity',
			variables: state,
			actions: {
				clearActivity: action({ name: 'Clear remote activity', run: () => record(0) }),
			},
			feedbacks: {
				hasActivity: feedback({
					name: 'Received a remote update',
					style: { bgcolor: 0x2657ad },
					when: () => updates.pipe(Effect.map((count) => count > 0)),
				}),
			},
			presets: {
				activity: {
					name: 'Clear remote activity',
					text: `Updates: ${state.text('updates')}\nLast: +${state.text('lastAmount')}`,
					press: { id: 'clearActivity' },
					when: { id: 'hasActivity' },
				},
			},
			reactions: [record(0), device.receive(Increment).pipe(Stream.runForEach(({ amount }) => record(amount)))],
		}
	},
)
