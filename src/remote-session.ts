import { Option, Schema } from 'effect'
import { Session, Transport } from './module-api/index.ts'
import { ConfigValues, Discovery, SourceId, amountRange } from './config.ts'

export const Increment = Schema.Struct({
	amount: Schema.Int.check(Schema.isBetween({ minimum: amountRange.min, maximum: amountRange.max })),
})

export const Tally = Schema.Struct({ source: SourceId, live: Schema.Boolean })
export type Tally = typeof Tally.Type

const TallyCommand = Schema.Struct({
	command: Schema.Literals(['watchTally', 'getTally', 'unwatchTally']),
	source: SourceId,
})

// Where the remote is, what it can say, and what we can ask of it.
export class RemoteSession extends Session.Service<RemoteSession>()('example/RemoteSession', {
	connect: ConfigValues.read(({ url }) => Option.map(url, Transport.webSocket)),
	incoming: Schema.Union([Discovery, Increment, Tally]),
	outgoing: Schema.Union([Schema.Struct({ command: Schema.Literal('requestSources') }), TallyCommand]),
}) {}
