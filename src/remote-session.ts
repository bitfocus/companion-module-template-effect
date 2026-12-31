import { Option, Schema } from 'effect'
import { Rpc, Transport } from './module-api/index.ts'
import { ConfigValues, Discovery, amountRange } from './config.ts'

export const Increment = Schema.Struct({
	amount: Schema.Int.check(Schema.isBetween({ minimum: amountRange.min, maximum: amountRange.max })),
})

// Where the remote is, what it can say, and what we can ask of it.
export class RemoteSession extends Rpc.Session<RemoteSession>()('example/RemoteSession', {
	connect: ConfigValues.read(({ url }) => Option.map(url, Transport.webSocket)),
	incoming: Schema.Union([Discovery, Increment]),
	outgoing: Schema.Struct({ command: Schema.Literal('requestSources') }),
}) {}
