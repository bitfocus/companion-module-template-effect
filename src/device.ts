import { Schema } from 'effect'
import { Rpc } from './module-api/index.ts'
import { Discovery, amountRange } from './config.ts'

export const Increment = Schema.Struct({
	amount: Schema.Int.check(Schema.isBetween({ minimum: amountRange.min, maximum: amountRange.max })),
})

// What the device can say, and what we can ask of it.
export class Device extends Rpc.Service<Device>()('example/Device', {
	incoming: Schema.Union([Discovery, Increment]),
	outgoing: Schema.Struct({ command: Schema.Literal('requestSources') }),
}) {}
