import { Effect, Option, Schema, SchemaTransformation } from 'effect'
import { Field, Module } from './module-api/index.ts'

export const amountRange = { min: 1, max: 9999 }
const maxSources = 1024
export const SourceId = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65535 })).pipe(
	Schema.brand('SourceId'),
)
export type SourceId = typeof SourceId.Type
const Source = Schema.Struct({
	id: SourceId,
	label: Schema.NonEmptyString.check(Schema.isMaxLength(128)),
})
export type Source = typeof Source.Type

// Live and persisted inventories share one contract. Static text can contain HTML.
export const Discovery = Schema.Struct({
	model: Schema.optionalKey(Schema.NonEmptyString.check(Schema.isMaxLength(80), Schema.isPattern(/^[^<>&]+$/))),
	sources: Schema.Array(Source).check(
		Schema.isMaxLength(maxSources),
		Schema.makeFilter(
			(items) => new Set(items.map((source) => source.id)).size === items.length || 'Source IDs must be unique',
		),
	),
})

const webSocketAddress = Schema.String.check(
	Schema.makeFilter((value) => {
		const url = URL.parse(value)
		return (
			(url && ['ws:', 'wss:'].includes(url.protocol) && !value.includes('#') && !url.username && !url.password) ||
			'Expected a ws:// or wss:// address without credentials or a fragment'
		)
	}),
)

const optionalWebSocket = Field.text({ label: 'Counter WebSocket URL (leave blank for local use)' }).pipe(
	Schema.decodeTo(
		Schema.Option(webSocketAddress),
		SchemaTransformation.transform({
			decode: (value) => (value === '' ? Option.none() : Option.some(value)),
			encode: (value) => Option.getOrElse(value, () => ''),
		}),
	),
)

const connection = {
	url: optionalWebSocket,
	detected: Field.stored(Schema.Struct({ url: Schema.String, device: Discovery })),
}

function detected({ url, detected }: Schema.Struct<typeof connection>['Type']) {
	return detected && Option.contains(url, detected.url) ? detected.device : undefined
}

export const BaseConfig = Effect.gen(function* () {
	const current = yield* Module.currentConfig(connection)
	const device = Option.isSome(current) ? detected(current.value) : undefined
	return Schema.Struct({
		target: Field.integer({ label: 'Target count', ...amountRange, default: 10 }),
		...connection,
		sourceCount: Field.integer({
			label: 'Manual source count (0 for automatic)',
			min: 0,
			max: maxSources,
			default: 0,
		}),
		info: Field.staticText({
			label: 'Last detected device',
			value: device
				? `${device.model ?? 'Unknown model'} (${device.sources.length} sources)`
				: 'Awaiting discovery',
		}),
	})
})
export type BaseConfig = Effect.Success<typeof BaseConfig>['Type']
export const ConfigValues = Module.configValues(BaseConfig)

export function sourceChoices(config: BaseConfig): readonly Source[] {
	const sources = detected(config)?.sources ?? []
	if (!config.sourceCount) {
		return sources
	}
	const byId = new Map(sources.map((source) => [source.id, source]))
	return Array.from({ length: config.sourceCount }, (_, index) => {
		const id = SourceId.make(index + 1)
		return byId.get(id) ?? { id, label: `Source ${id}` }
	})
}
