import { Context, Effect, Layer, Option, PubSub, Schema, Stream } from 'effect'
import { webSocketClient, type ConnectionError, type Session, type Settings } from './module-api/index.ts'
import { type BaseConfig, Discovery, amountRange, sourceChoices, type Source } from './config.ts'

const Increment = Schema.Struct({
	amount: Schema.Int.check(Schema.isBetween({ minimum: amountRange.min, maximum: amountRange.max })),
})
type Increment = typeof Increment.Type
const Packet = Schema.Union([Discovery, Increment])

const Command = Schema.Struct({ command: Schema.Literal('requestSources') })

// Shared by all domains in one module instance. Only the transport changes on reconnect.
export class Device extends Context.Service<
	Device,
	{
		readonly increments: Stream.Stream<Increment>
		readonly sources: Stream.Stream<readonly Source[]>
		readonly requestSources: Effect.Effect<void, ConnectionError | Schema.SchemaError>
		readonly session: (config: BaseConfig) => Option.Option<Session>
	}
>()('example/Device') {
	static readonly make = Effect.fn('Device.make')(function* (settings: Settings<BaseConfig>) {
		const events = yield* Effect.acquireRelease(PubSub.bounded<Increment>(256), PubSub.shutdown)
		const client = yield* webSocketClient({
			incoming: Packet,
			outgoing: Command,
			receive: (event, url) => {
				if ('amount' in event) {
					return PubSub.publish(events, event).pipe(Effect.asVoid)
				}
				const detected = { url, device: event }
				return settings.update((current) =>
					Option.contains(current.url, url) ? { ...current, detected } : current,
				)
			},
		})
		return Device.of({
			increments: Stream.fromPubSub(events),
			sources: settings.changes.pipe(Stream.map(sourceChoices)),
			requestSources: client.send({ command: 'requestSources' }),
			session: ({ url }) => Option.map(url, client.session),
		})
	})
	static readonly layer = (settings: Settings<BaseConfig>) => Layer.effect(this, this.make(settings))
}
