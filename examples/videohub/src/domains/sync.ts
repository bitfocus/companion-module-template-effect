import { Duration, Effect, Option, Schema, Stream } from 'effect'
import { Domain } from '../../../../src/module-api/index.ts'
import { ConfigValues, InputId, type Known, type KnownPort, OutputId, SerialId, knownHub } from '../config.ts'
import { Hub, type Lock } from '../hub/state.ts'
import * as Protocol from '../hub/protocol.ts'
import { Videohub } from '../hub/session.ts'

// The hub sends everything that belongs together at once.
const settled = Duration.millis(10)
const lockOf = { O: 'ours', L: 'others', U: 'unlocked', F: 'unlocked' } as const

type Routes = typeof Protocol.OutputRouting.Type.body
type Locks = typeof Protocol.OutputLocks.Type.body
const Descriptions = Schema.Union([
	Protocol.InputLabels,
	Protocol.OutputLabels,
	Protocol.MonitorLabels,
	Protocol.SerialLabels,
	Protocol.InputStatus,
	Protocol.OutputStatus,
	Protocol.SerialStatus,
])
type Description = typeof Descriptions.Type

// Only what changed is reported, so it is laid over what we have.
function describe(known: Known, { title, body }: Description): Known {
	const rows = new Map(body.map(({ port, value }) => [port, value]))
	const change = (ports: readonly KnownPort[], apply: (port: KnownPort, value: string) => KnownPort, first = 1) =>
		ports.map((port, index) => {
			const value = rows.get(first + index)
			return value === undefined ? port : apply(port, value)
		})
	const label = (port: KnownPort, value: string) => ({ ...port, label: value })
	const status = (port: KnownPort, value: string) => ({ ...port, fitted: value !== 'None' })
	const { inputs, outputs, monitors, serials } = known
	const next: Record<Description['title'], Partial<Known>> = {
		'INPUT LABELS': { inputs: change(inputs, label) },
		'OUTPUT LABELS': { outputs: change(outputs, label) },
		'MONITORING OUTPUT LABELS': { monitors: change(monitors, label) },
		'SERIAL PORT LABELS': { serials: change(serials, label) },
		'VIDEO INPUT STATUS': { inputs: change(inputs, status) },
		'VIDEO OUTPUT STATUS': {
			outputs: change(outputs, status),
			monitors: change(monitors, status, outputs.length + 1),
		},
		'SERIAL PORT STATUS': { serials: change(serials, status) },
	}
	return { ...known, ...next[title] }
}

// Keeps what we know about the hub up to date during a session, and forgets what can change without us.
export const sync = Effect.gen(function* () {
	const session = yield* Videohub
	const { video, serial } = yield* Hub
	const settings = yield* ConfigValues
	yield* Effect.addFinalizer(() => Effect.andThen(video.forget, serial.forget))

	const { model, inputs, outputs, monitors, serials } = session.login
	// Starts from what it had last time, because a slow hub can need a moment to report the names.
	const before = Option.getOrUndefined(Option.flatMap(yield* settings.get, knownHub))
	const ports = (total: number, kind: string, known: readonly KnownPort[] = []): KnownPort[] =>
		Array.from({ length: total }, (_, index) => known.at(index) ?? { label: `${kind} ${index + 1}`, fitted: true })
	const start: Known = {
		address: session.address,
		model,
		inputs: ports(inputs, 'Input', before?.inputs),
		outputs: ports(outputs, 'Output', before?.outputs),
		monitors: ports(monitors, 'Monitor', before?.monitors),
		serials: ports(serials, 'Serial', before?.serials),
	}
	// Most controls follow this, so labels that arrive together are saved once.
	const descriptions = session.receive(Descriptions).pipe(
		Stream.scan(() => start, describe),
		Stream.debounce(settled),
	)
	const save = (known: Known) =>
		settings.update((config) =>
			Option.isSome(knownHub({ ...config, known }))
				? {
						...config,
						known,
						inputCount: inputs,
						outputCount: outputs,
						monitoringCount: monitors,
						serialCount: serials,
					}
				: config,
		)

	const outputRows = <A, B>(body: readonly { port: number; value: A }[], offset: number, value: (from: A) => B) =>
		body.map((row) => [OutputId.make(offset + row.port), value(row.value)] as const)
	const inputOf = (source: number) => (source ? InputId.make(source) : undefined)
	const lock = (letter: Locks[number]['value']): Lock => lockOf[letter]
	const videoRoutes = (body: Routes, offset = 0) => video.reportRoutes(outputRows(body, offset, inputOf))
	const videoLocks = (body: Locks, offset = 0) => video.locks.set(outputRows(body, offset, lock))

	return Domain.make('Synchronize', {
		reactions: [
			session.receive(Protocol.OutputRouting).pipe(Stream.runForEach(({ body }) => videoRoutes(body))),
			session.receive(Protocol.MonitorRouting).pipe(Stream.runForEach(({ body }) => videoRoutes(body, outputs))),
			session
				.receive(Protocol.SerialRouting)
				.pipe(
					Stream.runForEach(({ body }) =>
						serial.reportRoutes(
							body.map(({ port, value }) => [
								SerialId.make(port),
								value ? SerialId.make(value) : undefined,
							]),
						),
					),
				),
			session.receive(Protocol.OutputLocks).pipe(Stream.runForEach(({ body }) => videoLocks(body))),
			session.receive(Protocol.MonitorLocks).pipe(Stream.runForEach(({ body }) => videoLocks(body, outputs))),
			session
				.receive(Protocol.SerialLocks)
				.pipe(
					Stream.runForEach(({ body }) =>
						serial.locks.set(body.map(({ port, value }) => [SerialId.make(port), lock(value)])),
					),
				),
			descriptions.pipe(
				Stream.runForEach((known) =>
					save(known).pipe(Effect.catch((error) => Effect.logWarning(error.message))),
				),
			),
		],
	})
})
