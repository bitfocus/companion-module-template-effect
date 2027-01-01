import { Effect, Option, Schema, Stream } from 'effect'
import { Action, Domain, Feedback, Preset, Variable } from '../../../../src/module-api/index.ts'
import { Color } from '../colors.ts'
import { commands } from '../hub/commands.ts'
import { lockFields, parseLockState, portField } from '../fields.ts'
import { Hub, type Lock, isLocked } from '../hub/state.ts'
import { livePorts } from '../ports.ts'
import { labelText } from './labels.ts'

const lockNames = { unlocked: 'Unlocked', ours: 'Owned', others: 'Locked' }
export const lockText = Option.match({ onNone: () => '?', onSome: (lock: Lock) => lockNames[lock] })

// A locked destination keeps its source until it is unlocked.
export const locks = Effect.gen(function* () {
	const ports = yield* livePorts
	const { video } = yield* Hub
	const { lock } = yield* commands
	const output = portField('Destination', ports.outputs)

	const ChangeLock = Action.make('lock_output', {
		name: 'Lock: Change destination lock state',
		options: Schema.Struct({ output, ...lockFields }),
		run: ({ output, lock_state, ignore_lock }) =>
			Effect.flatMap(parseLockState(lock_state), (change) => lock(output, change, ignore_lock)),
	})
	const Locked = Feedback.make('lock_output', {
		name: 'Lock: If destination is locked',
		options: Schema.Struct({ output }),
		style: { bgcolor: Color.red, color: Color.white },
		when: ({ output }) => video.locks.follow(output).pipe(Stream.map(Option.exists(isLocked))),
	})

	return Domain.make('Locks', {
		variables: Stream.map(ports.outputs, (outputs) =>
			outputs.map(({ id }) =>
				Variable.make(`output_${id}_lock_state`, {
					name: `Lock state of output ${id}`,
					value: video.locks.follow(id).pipe(Stream.map(lockText)),
				}),
			),
		),
		actions: [ChangeLock],
		feedbacks: [Locked],
		presets: Stream.map(ports.outputs, (outputs) =>
			outputs.map(({ id, label }) =>
				Preset.make(`lock_${id}`, {
					name: `Lock ${label}`,
					text: `Lock\n${labelText.output(id)}`,
					press: ChangeLock.with({ output: id, lock_state: 'T', ignore_lock: false }),
					when: Locked.with({ output: id }),
				}),
			),
		),
	})
})
