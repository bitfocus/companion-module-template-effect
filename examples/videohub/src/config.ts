import { Effect, Option, Schema } from 'effect'
import { Field, Module } from '../../../src/module-api/index.ts'

const PortNumber = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 20_000 }))
export const InputId = PortNumber.pipe(Schema.brand('InputId'))
export type InputId = typeof InputId.Type
// Monitoring outputs are numbered after the other outputs.
export const OutputId = PortNumber.pipe(Schema.brand('OutputId'))
export type OutputId = typeof OutputId.Type
export const SerialId = PortNumber.pipe(Schema.brand('SerialId'))
export type SerialId = typeof SerialId.Type

// What the hub reported last, so buttons show the right names while it is offline.
const KnownPort = Schema.Struct({ label: Schema.String, fitted: Schema.Boolean })
export type KnownPort = typeof KnownPort.Type
const KnownPorts = Schema.Array(KnownPort)
const Known = Schema.Struct({
	address: Schema.String,
	model: Schema.String,
	inputs: KnownPorts,
	outputs: KnownPorts,
	monitors: KnownPorts,
	serials: KnownPorts,
})
export type Known = typeof Known.Type

const isManual = '!$(options:bonjourHost)'
const connection = {
	bonjourHost: Field.bonjourDevice({ label: 'Device', width: 6 }),
	host: Field.text({ label: 'Videohub IP', width: 6, isVisibleExpression: isManual }),
	port: Field.integer({ label: 'Port', min: 1, max: 65535, default: 9990, isVisibleExpression: isManual }),
	known: Field.stored(Known),
}
type Connection = Schema.Struct<typeof connection>['Type']

export interface Address {
	readonly host: string
	readonly port: number
}
// A discovered hub is saved as "address:port".
export function address({ bonjourHost, host, port }: Connection): Option.Option<Address> {
	if (Option.isSome(bonjourHost)) {
		const [, name, found] = /^(.+):(\d+)$/.exec(bonjourHost.value) ?? []
		return name ? Option.some({ host: name, port: Number(found) }) : Option.none()
	}
	return host.trim() === '' ? Option.none() : Option.some({ host: host.trim(), port })
}

/** What is known about the hub at the current address. */
export const knownHub = (config: Connection) =>
	Option.filter(Option.fromUndefinedOr(config.known), (hub) =>
		Option.exists(address(config), ({ host, port }) => `${host}:${port}` === hub.address),
	)

const count = (label: string, value: number) => Field.integer({ label, min: 0, max: 10_000, default: value, width: 3 })

const BaseConfig = Effect.gen(function* () {
	const current = yield* Module.currentConfig(connection)
	const model = Option.match(Option.flatMap(current, knownHub), {
		onNone: () => 'Not connected yet',
		onSome: ({ model }) => model,
	})
	return Schema.Struct({
		info: Field.staticText({ label: 'Model', value: model }),
		...connection,
		take: Field.checkbox({ label: 'Enable Take? (XY only)' }),
		countInfo: Field.staticText({
			label: 'Size',
			value: 'The hub fills these in when it connects. Set them yourself to prepare buttons before that.',
		}),
		inputCount: count('Input Count', 12),
		outputCount: count('Output Count', 12),
		monitoringCount: count('Monitoring Output Count (when present)', 0),
		serialCount: count('Serial Port Count (when present)', 0),
	})
})
export type BaseConfig = Effect.Success<typeof BaseConfig>['Type']
export const ConfigValues = Module.configValues(BaseConfig)

export interface Port<Id> {
	readonly id: Id
	readonly label: string
}
export interface Ports {
	readonly inputs: readonly Port<InputId>[]
	readonly outputs: readonly Port<OutputId>[]
	readonly serials: readonly Port<SerialId>[]
	// How many outputs come before the first monitoring output.
	readonly monitorsAfter: number
}

// Every port that can be used. Empty slots are left out.
export function knownPorts(config: BaseConfig): Ports {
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
		monitorsAfter: outputCount,
	}
}
