import { Effect, Option, Schema, Stream } from 'effect'
import { Action, Domain, Feedback, Preset } from '../../../../src/module-api/index.ts'
import { Color } from '../colors.ts'
import { commands } from '../hub/commands.ts'
import type { OutputId, Ports } from '../config.ts'
import { lockFields, parseLockState, portField, portVariables } from '../fields.ts'
import { Hub, type Lock, isLocked } from '../hub/state.ts'
import { labelText } from './labels.ts'

export const lockText = (lock: Lock | undefined) =>
	lock ? { unlocked: 'Unlocked', ours: 'Owned', others: 'Locked' }[lock] : '?'

// A locked destination keeps its source until it is unlocked.
export const locks = Effect.fn('Locks')(function* (ports: Ports) {
	const { outputs } = ports
	const { video } = yield* Hub
	const { lock } = yield* commands(ports)
	const states = yield* portVariables(outputs, [
		{
			key: (id) => `output_${id}_lock_state`,
			title: (id) => `Lock state of output ${id}`,
			show: (locks: ReadonlyMap<OutputId, Lock>, id) => lockText(locks.get(id)),
		},
	])
	const output = portField('Destination', outputs)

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
		variables: states.variables,
		actions: [ChangeLock],
		feedbacks: [Locked],
		presets: outputs.map(({ id, label }) =>
			Preset.make(`lock_${id}`, {
				name: `Lock ${label}`,
				text: `Lock\n${labelText.output(id)}`,
				press: ChangeLock.with({ output: id, lock_state: 'T', ignore_lock: false }),
				when: Locked.with({ output: id }),
			}),
		),
		reactions: [video.locks.changes.pipe(Stream.runForEach(states.show))],
	})
})
