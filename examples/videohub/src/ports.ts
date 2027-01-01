import { Context, Effect, Layer, Option, Stream, SubscriptionRef } from 'effect'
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

const idsOf = <Id>(ports: readonly Port<Id>[]) => ports.map(({ id }) => id)

/**
 * The ports of the hub. It decides how many there are and what they are called, so most controls follow them.
 * Worked out once for everybody, because a large hub has hundreds.
 */
export class HubPorts extends Context.Service<
	HubPorts,
	{
		readonly now: Effect.Effect<Ports>
		readonly changes: Stream.Stream<Ports>
		readonly inputs: Stream.Stream<Ports['inputs']>
		readonly outputs: Stream.Stream<Ports['outputs']>
		readonly serials: Stream.Stream<Ports['serials']>
		// Does not change when somebody renames an output.
		readonly outputIds: Stream.Stream<readonly OutputId[]>
	}
>()('videohub/HubPorts') {
	static readonly layer = Layer.effect(
		this,
		Effect.gen(function* () {
			const known = yield* ConfigValues.select(knownPorts)
			const ref = yield* SubscriptionRef.make(noPorts)
			yield* known.changes.pipe(
				Stream.runForEach((ports) => SubscriptionRef.set(ref, ports)),
				Effect.forkScoped({ startImmediately: true }),
			)
			const changes = SubscriptionRef.changes(ref)
			const outputs = Stream.map(changes, ({ outputs }) => outputs)
			return {
				now: SubscriptionRef.get(ref),
				changes,
				inputs: Stream.map(changes, ({ inputs }) => inputs),
				outputs,
				serials: Stream.map(changes, ({ serials }) => serials),
				outputIds: outputs.pipe(Stream.map(idsOf), Stream.changes),
			}
		}),
	)
}
