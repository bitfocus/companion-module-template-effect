import { Effect, Option } from 'effect'
import { ConfigValues, type InputId, type OutputId, type SerialId } from '../config.ts'
import { Hub, type Matrix, isLocked } from './state.ts'
import { Problem } from '../problem.ts'
import { Videohub } from './session.ts'

export type LockChange = 'T' | 'U' | 'O'

// The hub accepts a change to a locked destination, and then does nothing. Better to say so.
const unlessLocked = <Destination extends number, Source>(
	matrix: Matrix<Destination, Source>,
	destination: Destination,
	ignoreLock: boolean,
) =>
	Effect.flatMap(matrix.locks.get(destination), (lock) =>
		ignoreLock || !Option.exists(lock, isLocked)
			? Effect.void
			: new Problem({ message: `Destination ${destination} is locked.` }),
	)

const changeLock = Effect.fn('Commands.lock')(function* <Destination, Source, E, R>(
	matrix: Matrix<Destination, Source>,
	destination: Destination,
	change: LockChange,
	force: boolean,
	send: (value: 'U' | 'O' | 'F') => Effect.Effect<void, E, R>,
) {
	const wasLocked = Option.exists(yield* matrix.locks.get(destination), isLocked)
	if (force) {
		yield* send('F')
	}
	yield* send(change === 'T' ? (wasLocked ? 'U' : 'O') : change)
})

/** Everything this module asks of the hub. It knows which outputs are monitoring outputs. */
export const commands = Effect.gen(function* () {
	const { video, serial } = yield* Hub
	const settings = yield* ConfigValues
	// Monitoring outputs come after the other outputs here, and have numbers of their own on the hub.
	const locate = Effect.map(settings.get, (config) => {
		const before = Option.match(config, { onNone: () => Infinity, onSome: ({ outputCount }) => outputCount })
		return (output: OutputId) =>
			output > before ? { isMonitor: true, port: output - before } : { isMonitor: false, port: output }
	})

	const sendRoutes = Effect.fn('Commands.sendRoutes')(function* (routes: readonly (readonly [OutputId, InputId])[]) {
		const find = yield* locate
		const located = routes.map(([output, value]) => ({ ...find(output), value }))
		const rows = (monitors: boolean) =>
			located.filter(({ isMonitor }) => isMonitor === monitors).map(({ port, value }) => ({ port, value }))
		for (const change of [
			{ title: 'VIDEO OUTPUT ROUTING', body: rows(false) },
			{ title: 'VIDEO MONITORING OUTPUT ROUTING', body: rows(true) },
		] as const) {
			if (change.body.length) {
				yield* Videohub.change(change)
			}
		}
	})
	const route = (output: OutputId, input: InputId, ignoreLock: boolean) =>
		Effect.andThen(unlessLocked(video, output, ignoreLock), sendRoutes([[output, input]]))

	return {
		route,
		/** Sends them together, and ignores locks. */
		routeAll: sendRoutes,
		routePrevious: (output: OutputId, ignoreLock: boolean) =>
			video.goBack(output, (input) => route(output, input, ignoreLock)),
		routeSerial: (destination: SerialId, source: SerialId, ignoreLock: boolean) =>
			Effect.andThen(
				unlessLocked(serial, destination, ignoreLock),
				Videohub.change({ title: 'SERIAL PORT ROUTING', body: [{ port: destination, value: source }] }),
			),
		lock: (output: OutputId, change: LockChange, force: boolean) =>
			Effect.flatMap(locate, (find) => {
				const { isMonitor, port } = find(output)
				const title = isMonitor ? 'MONITORING OUTPUT LOCKS' : 'VIDEO OUTPUT LOCKS'
				return changeLock(video, output, change, force, (value) =>
					Videohub.change({ title, body: [{ port, value }] }),
				)
			}),
		lockSerial: (port: SerialId, change: LockChange, force: boolean) =>
			changeLock(serial, port, change, force, (value) =>
				Videohub.change({ title: 'SERIAL PORT LOCKS', body: [{ port, value }] }),
			),
		renameInput: (port: InputId, value: string) =>
			Videohub.change({ title: 'INPUT LABELS', body: [{ port, value }] }),
		renameOutput: (output: OutputId, value: string) =>
			Effect.flatMap(locate, (find) => {
				const { isMonitor, port } = find(output)
				const title = isMonitor ? 'MONITORING OUTPUT LABELS' : 'OUTPUT LABELS'
				return Videohub.change({ title, body: [{ port, value }] })
			}),
		renameSerial: (port: SerialId, value: string) =>
			Videohub.change({ title: 'SERIAL PORT LABELS', body: [{ port, value }] }),
	}
})
