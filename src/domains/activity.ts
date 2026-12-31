import { Effect, Ref, Schema, Semaphore, Stream } from 'effect'
import { Device, Increment } from '../device.ts'
import { Domain } from '../module-api/index.ts'

export const activity = Domain.define({
	name: 'Remote activity',
	variables: Schema.Struct({
		updates: Schema.Int.annotate({ title: 'Remote updates received' }),
		lastAmount: Schema.Int.annotate({ title: 'Last remote increment' }),
	}),
	actions: {
		clearActivity: { name: 'Clear remote activity', options: Schema.Struct({}) },
	},
	feedbacks: {
		hasActivity: { name: 'Received a remote update', options: Schema.Struct({}), style: { bgcolor: 0x2657ad } },
	},
	presets: (variable) => ({
		activity: {
			name: 'Clear remote activity',
			text: `Updates: ${variable('updates')}\nLast: +${variable('lastAmount')}`,
			press: { id: 'clearActivity', options: {} },
			when: { id: 'hasActivity', options: {} },
		},
	}),
	handlers: Effect.fn('Activity.handlers')(function* ({ api, publish }) {
		const device = yield* Device

		const total = yield* Ref.make(0)
		const writes = yield* Semaphore.make(1)
		const record = Effect.fn('Activity.record')(
			function* (amount: number) {
				const previous = yield* Ref.get(total)
				const updates = amount === 0 ? 0 : previous + 1
				yield* Ref.set(total, updates)
				yield* publish({ updates, lastAmount: amount })
				if ((previous === 0) !== (updates === 0)) {
					yield* api.checkFeedbacks('hasActivity')
				}
			},
			Effect.uninterruptible,
			Semaphore.withPermit(writes),
		)

		return {
			reactions: [record(0), device.receive(Increment).pipe(Stream.runForEach(({ amount }) => record(amount)))],
			actions: { clearActivity: () => record(0) },
			feedbacks: { hasActivity: () => Ref.get(total).pipe(Effect.map((count) => count > 0)) },
		}
	}),
})
