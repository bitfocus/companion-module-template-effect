import { Schema, SchemaTransformation } from 'effect'

// The Videohub Ethernet Protocol. A message is a block of lines, such as:
//
//   VIDEO OUTPUT ROUTING:
//   0 5
//   1 2
//
// An empty line ends it. The same blocks report a change and ask for one.

const Block = Schema.Struct({ title: Schema.String, body: Schema.Array(Schema.String) })
const BlockText = Schema.String.pipe(
	Schema.decodeTo(
		Block,
		SchemaTransformation.transform({
			decode: (text): typeof Block.Type => {
				const [title, ...body] = text.split('\n').filter((line) => line !== '')
				return { title: (title ?? '').replace(/:$/, ''), body }
			},
			encode: ({ title, body }) => [`${title}:`, ...body].join('\n'),
		}),
	),
)

// The hub counts from 0. Its front panel, its own software and this module count from 1.
const PortNumber = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1))

// One line is a port and its value: "0 Camera 1". The value can be empty.
const Line = Schema.Struct({ port: Schema.Int, value: Schema.String })
const LineText = Schema.String.pipe(
	Schema.decodeTo(
		Line,
		SchemaTransformation.transform({
			decode: (line): typeof Line.Type => {
				const [index, value = ''] = line.split(/ (.*)/, 2)
				return { port: Number(index) + 1, value }
			},
			encode: ({ port, value }) => `${port - 1} ${value}`,
		}),
	),
)

// A port can be routed to nothing. The hub writes -1 for that, which makes it 0 here.
const Source = Schema.String.pipe(
	Schema.decodeTo(
		Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
		SchemaTransformation.transform({
			decode: (index) => Number(index) + 1,
			encode: (source) => String(source - 1),
		}),
	),
)
// O is locked by us, L by somebody else, and U is unlocked. F unlocks what somebody else has locked.
const LockLetter = Schema.Literals(['O', 'L', 'U', 'F'])

const block = <const Title extends string, Body extends Schema.Top>(title: Title, body: Body) =>
	Schema.Struct({ title: Schema.Literal(title), body })
const table = <const Title extends string, Value extends Schema.Codec<unknown, string>>(title: Title, value: Value) =>
	block(
		title,
		Schema.Array(
			LineText.pipe(
				Schema.decodeTo(
					Schema.Struct({ port: PortNumber, value }),
					SchemaTransformation.passthrough({ strict: false }),
				),
			),
		),
	)

// "Model name: Blackmagic Smart Videohub"
const Count = Schema.optionalKey(Schema.FiniteFromString)
const DeviceInfo = Schema.Array(Schema.String).pipe(
	Schema.decodeTo(
		Schema.Struct({
			'Device present': Schema.optionalKey(Schema.String),
			'Model name': Schema.optionalKey(Schema.String),
			'Video inputs': Count,
			'Video outputs': Count,
			'Video monitoring outputs': Count,
			'Serial ports': Count,
		}),
		SchemaTransformation.transform({
			decode: (lines) => Object.fromEntries(lines.map((line) => line.split(/: ?(.*)/, 2))),
			encode: (info) => Object.entries(info).map(([key, value]) => `${key}: ${String(value)}`),
		}),
	),
)
export const Device = block('VIDEOHUB DEVICE', DeviceInfo)

export const InputLabels = table('INPUT LABELS', Schema.String)
export const OutputLabels = table('OUTPUT LABELS', Schema.String)
export const MonitorLabels = table('MONITORING OUTPUT LABELS', Schema.String)
export const SerialLabels = table('SERIAL PORT LABELS', Schema.String)

export const OutputRouting = table('VIDEO OUTPUT ROUTING', Source)
export const MonitorRouting = table('VIDEO MONITORING OUTPUT ROUTING', Source)
export const SerialRouting = table('SERIAL PORT ROUTING', Source)

export const OutputLocks = table('VIDEO OUTPUT LOCKS', LockLetter)
export const MonitorLocks = table('MONITORING OUTPUT LOCKS', LockLetter)
export const SerialLocks = table('SERIAL PORT LOCKS', LockLetter)

// What is plugged into the hub. "None" is an empty slot.
export const InputStatus = table('VIDEO INPUT STATUS', Schema.String)
export const OutputStatus = table('VIDEO OUTPUT STATUS', Schema.String)
export const SerialStatus = table('SERIAL PORT STATUS', Schema.String)

const Empty = Schema.Array(Schema.String)
export const Ack = block('ACK', Empty)
export const Nak = block('NAK', Empty)
const Ping = block('PING', Empty)

const changes = [
	InputLabels,
	OutputLabels,
	MonitorLabels,
	SerialLabels,
	OutputRouting,
	MonitorRouting,
	SerialRouting,
	OutputLocks,
	MonitorLocks,
	SerialLocks,
] as const
const messages = [...changes, InputStatus, OutputStatus, SerialStatus, Device, Ack, Nak] as const
const known = new Set<string>(messages.map(({ fields }) => fields.title.literal))
// Hubs also report things this module has no use for, such as the direction of serial ports.
const Other = Schema.Struct({
	title: Schema.String.check(Schema.makeFilter((title) => !known.has(title) || 'This block is not well formed')),
	body: Empty,
})

const inText = <S extends Schema.Codec<unknown, typeof Block.Type>>(schema: S) =>
	BlockText.pipe(Schema.decodeTo(schema, SchemaTransformation.passthrough({ strict: false })))

export const Incoming = inText(Schema.Union([...messages, Other]))
export const Outgoing = inText(Schema.Union([...changes, Ping]))
const Change = Schema.Union(changes)
export type Change = typeof Change.Type
