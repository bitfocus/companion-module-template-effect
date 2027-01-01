import { Effect, Schema, Stream } from 'effect'
import { Color } from '../colors.ts'
import { Increment, RemoteSession } from '../remote-session.ts'
import { Action, Domain, Feedback, Preset, Variables } from '../module-api/index.ts'

const State = Schema.Struct({
	updates: Schema.Int.annotate({ title: 'Remote updates received' }),
	lastAmount: Schema.Int.annotate({ title: 'Last remote increment' }),
})

// Counts what arrives during one connection, so it asks for the session itself.
export const activity = Effect.gen(function* () {
	const session = yield* RemoteSession
	const state = yield* Variables.make(State)
	const clear = state.publish({ updates: 0, lastAmount: 0 })
	const record = ({ amount }: typeof Increment.Type) =>
		state.update(({ updates = 0 }) => ({ updates: updates + 1, lastAmount: amount }))

	const Clear = Action.make('clearActivity', { name: 'Clear remote activity', run: () => clear })
	const HasActivity = Feedback.make('hasActivity', {
		name: 'Received a remote update',
		style: { bgcolor: Color.blue },
		when: state.changes('updates').pipe(Stream.map(({ updates }) => updates > 0)),
	})

	return Domain.make('Remote activity', {
		variables: state,
		actions: [Clear],
		feedbacks: [HasActivity],
		presets: [
			Preset.make('activity', {
				name: 'Clear remote activity',
				text: `Updates: ${state.text('updates')}\nLast: +${state.text('lastAmount')}`,
				press: Clear.with(),
				when: HasActivity.with(),
			}),
		],
		reactions: [clear, session.receive(Increment).pipe(Stream.runForEach(record))],
	})
})
