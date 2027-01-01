import { Effect, Option, Stream } from 'effect'
import { type BaseConfig, ConfigValues, InputId, type KnownPort, OutputId, SerialId, knownHub } from './config.ts'

export interface Port<Id> {
	readonly id: Id
	readonly label: string
}
export interface Ports {
	readonly inputs: readonly Port<InputId>[]
	readonly outputs: readonly Port<OutputId>[]
	readonly serials: readonly Port<SerialId>[]
}

// Every port that can be used. Empty slots are left out.
function knownPorts(config: BaseConfig): Ports {
	const known = Option.getOrUndefined(knownHub(config))
	const named = <Id>(
		total: number,
		ports: readonly KnownPort[] | undefined,
		kind: string,
		id: (number: number) => Id,
	): readonly Port<Id>[] =>
		Array.from({ length: total }, (_, index) => ports?.[index] ?? { label: `${kind} ${index + 1}`, fitted: true })
			.map(({ label, fitted }, index) => ({ id: id(index + 1), label, fitted }))
			.filter(({ fitted }) => fitted)
			.map(({ id, label }) => ({ id, label }))

	const { inputCount, outputCount, monitoringCount, serialCount } = config
	return {
		inputs: named(inputCount, known?.inputs, 'Input', (number) => InputId.make(number)),
		outputs: [
			...named(outputCount, known?.outputs, 'Output', (number) => OutputId.make(number)),
			...named(monitoringCount, known?.monitors, 'Monitor', (number) => OutputId.make(outputCount + number)),
		],
		serials: named(serialCount, known?.serials, 'Serial', (number) => SerialId.make(number)),
	}
}

const noPorts: Ports = { inputs: [], outputs: [], serials: [] }

/** The ports of the hub. It decides how many there are and what they are called, so most controls follow them. */
export const livePorts = Effect.gen(function* () {
	const { get, changes } = yield* ConfigValues.select(knownPorts)
	return {
		now: Effect.map(
			get,
			Option.getOrElse(() => noPorts),
		),
		changes,
		inputs: Stream.map(changes, ({ inputs }) => inputs),
		outputs: Stream.map(changes, ({ outputs }) => outputs),
		serials: Stream.map(changes, ({ serials }) => serials),
	}
})
