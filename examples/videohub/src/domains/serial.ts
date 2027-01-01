import { Effect, Option, Schema, Stream } from 'effect'
import { Action, Domain, Feedback, Preset } from '../../../../src/module-api/index.ts'
import { Color } from '../colors.ts'
import { commands } from '../hub/commands.ts'
import type { Ports, SerialId } from '../config.ts'
import { ignoreLock, labelField, labelOf, lockFields, parseLockState, portField, portVariables } from '../fields.ts'
import { Hub, type Lock, isLocked } from '../hub/state.ts'
import { lockText } from './locks.ts'

interface Shown {
	readonly routes: ReadonlyMap<SerialId, SerialId>
	readonly locks: ReadonlyMap<SerialId, Lock>
}

// Serial ports have labels, routes and locks of their own. Only some hubs have them.
export const serial = Effect.fn('Serial')(function* (ports: Ports) {
	const { serials } = ports
	const { serial } = yield* Hub
	const { routeSerial, lockSerial, renameSerial } = yield* commands(ports)
	const labels = yield* portVariables(serials, [
		{
			key: (id) => `serial_${id}`,
			title: (id) => `Label of serial port ${id}`,
			show: (_: Shown, id) => labelOf(serials, id),
		},
		{
			key: (id) => `serial_${id}_route`,
			title: (id) => `Label of serial routed to serial port ${id}`,
			show: ({ routes }: Shown, id) => labelOf(serials, routes.get(id)),
		},
		{
			key: (id) => `serial_${id}_lock_state`,
			title: (id) => `Lock state of serial ${id}`,
			show: ({ locks }: Shown, id) => lockText(locks.get(id)),
		},
	])
	const shown = Stream.zipLatestWith(serial.routes.changes, serial.locks.changes, (routes, locks) => ({
		routes,
		locks,
	}))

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
		variables: labels.variables,
		actions: [Rename, Route, ChangeLock],
		feedbacks: [Routed, Locked],
		presets: serials.flatMap((output) =>
			serials
				.filter(({ id }) => id !== output.id)
				.map((input) =>
					Preset.make(`route_serial_${output.id}_${input.id}`, {
						name: `${input.label} to ${output.label}`,
						group: `To ${output.id}: ${output.label}`,
						text: labels.variables.text(`serial_${input.id}`),
						press: Route.with({ source: input.id, destination: output.id, ignore_lock: false }),
						when: Routed.with({ input: input.id, output: output.id }),
					}),
				),
		),
		reactions: [shown.pipe(Stream.runForEach(labels.show))],
	})
})
