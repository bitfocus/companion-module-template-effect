import { Context, Effect, Layer, Option, PubSub, Schema, Stream } from 'effect'
import { webSocket, type Session, type Settings } from './module-api/index.ts'
import { type BaseConfig, Discovery, amountRange, sourceChoices, type Source } from './config.ts'

const Increment = Schema.Struct({
	amount: Schema.Int.check(Schema.isBetween({ minimum: amountRange.min, maximum: amountRange.max })),
})
type Increment = typeof Increment.Type
const Packet = Schema.Union([Discovery, Increment])

// One service per Companion instance. Subscribers survive individual reconnects.
export class Feed extends Context.Service<
	Feed,
	{
		readonly increments: Stream.Stream<Increment>
		readonly sources: Stream.Stream<readonly Source[]>
		readonly connection: (config: BaseConfig) => Option.Option<Session>
	}
>()('example/Feed') {
	static readonly make = Effect.fn('Feed.make')(function* (settings: Settings<BaseConfig>) {
		const events = yield* Effect.acquireRelease(PubSub.bounded<Increment>(256), PubSub.shutdown)
		const connection = ({ url }: BaseConfig) =>
			Option.map(url, (address) =>
				webSocket(address, Packet, (event) => {
					if ('amount' in event) {
						return PubSub.publish(events, event).pipe(Effect.asVoid)
					}
					const detected = { url: address, device: event }
					return settings.update((current) =>
						Option.contains(current.url, address) ? { ...current, detected } : current,
					)
				}),
			)
		return Feed.of({
			increments: Stream.fromPubSub(events),
			sources: settings.changes.pipe(Stream.map(sourceChoices)),
			connection,
		})
	})
	static readonly layer = (settings: Settings<BaseConfig>) => Layer.effect(this, this.make(settings))
}
