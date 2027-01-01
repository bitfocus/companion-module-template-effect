import { Effect, Option, Schema, Stream } from 'effect'
import { Action, Domain, Feedback, Preset, Variable, Variables } from '../../../../src/module-api/index.ts'
import { Color } from '../colors.ts'
import { commands } from '../hub/commands.ts'
import type { SerialId } from '../config.ts'
import { ignoreLock, labelField, labelOf, lockFields, parseLockState, portField } from '../fields.ts'
import { Hub, isLocked } from '../hub/state.ts'
import { livePorts } from '../ports.ts'
import { lockText } from './locks.ts'

const labelKey = (id: SerialId) => `serial_${id}`

// Serial ports have labels, routes and locks of their own. Only some hubs have them.
export const serial = Effect.gen(function* () {
	const { serials } = yield* livePorts
	const { serial } = yield* Hub
	const { routeSerial, lockSerial, renameSerial } = yield* commands

	const Rename = Action.make('rename_serial', {
		name: 'Serial: Rename port',
		options: Schema.Struct({ serial: portField('Serial Port', serials), label: labelField('Serial name') }),
		run: ({ serial, label }) => renameSerial(serial, label),
	})
	const Route = Action.make('route_serial', {
		name: 'Serial: Route port',
		options: Schema.Struct({
			source: portField('Source', serials),
			destination: portField('Destination', serials),
			ignore_lock: ignoreLock,
		}),
		run: ({ source, destination, ignore_lock }) => routeSerial(destination, source, ignore_lock),
	})
	const ChangeLock = Action.make('lock_serial', {
		name: 'Lock: Change serial port lock state',
		options: Schema.Struct({ serial: portField('Port', serials), ...lockFields }),
		run: ({ serial, lock_state, ignore_lock }) =>
			Effect.flatMap(parseLockState(lock_state), (change) => lockSerial(serial, change, ignore_lock)),
	})
	const Routed = Feedback.make('serial_bg', {
		name: 'Serial: Destination has specific source routed',
		options: Schema.Struct({ input: portField('Source', serials), output: portField('Destination', serials) }),
		style: { bgcolor: Color.yellow, color: Color.black },
		when: ({ input, output }) => serial.routes.follow(output).pipe(Stream.map(Option.contains(input))),
	})
	const Locked = Feedback.make('lock_serial', {
		name: 'Lock: If serial port is locked',
		options: Schema.Struct({ serial: portField('Port', serials) }),
		style: { bgcolor: Color.red, color: Color.white },
		when: ({ serial: port }) => serial.locks.follow(port).pipe(Stream.map(Option.exists(isLocked))),
	})

	return Domain.make('Serial ports', {
		variables: Stream.map(serials, (serials) =>
			serials.flatMap(({ id, label }) => [
				Variable.make(labelKey(id), { name: `Label of serial port ${id}`, value: label }),
				Variable.make(`serial_${id}_route`, {
					name: `Label of serial routed to serial port ${id}`,
					value: serial.routes
						.follow(id)
						.pipe(Stream.map((source) => labelOf(serials, Option.getOrUndefined(source)))),
				}),
				Variable.make(`serial_${id}_lock_state`, {
					name: `Lock state of serial ${id}`,
					value: serial.locks.follow(id).pipe(Stream.map(lockText)),
				}),
			]),
		),
		actions: [Rename, Route, ChangeLock],
		feedbacks: [Routed, Locked],
		presets: Stream.map(serials, (serials) =>
			serials.flatMap((output) =>
				serials
					.filter(({ id }) => id !== output.id)
					.map((input) =>
						Preset.make(`route_serial_${output.id}_${input.id}`, {
							name: `${input.label} to ${output.label}`,
							group: `To ${output.id}: ${output.label}`,
							text: Variables.text(labelKey(input.id)),
							press: Route.with({ source: input.id, destination: output.id, ignore_lock: false }),
							when: Routed.with({ input: input.id, output: output.id }),
						}),
					),
			),
		),
	})
})
