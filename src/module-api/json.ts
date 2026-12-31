import { Effect, Schema } from 'effect'

const validateObject = Schema.decodeUnknownEffect(Schema.JsonObject)

// Keep codecs at the boundary. A domain can work with Dates, brands and transformed values.
export const Json = {
	decode: <A>(schema: Schema.Decoder<A>) => Schema.decodeUnknownEffect(Schema.toCodecJson(schema)),
	encode: <A>(schema: Schema.Codec<A, unknown>) => Schema.encodeEffect(Schema.toCodecJson(schema)),
	object: <A>(schema: Schema.Codec<A, unknown>) => {
		const encode = Schema.encodeEffect(Schema.toCodecJson(schema))
		return (value: A) => encode(value).pipe(Effect.flatMap(validateObject))
	},
	parse: <A>(schema: Schema.Codec<A, unknown>) =>
		Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.toCodecJson(schema))),
	stringify: <A>(schema: Schema.Codec<A, unknown>) =>
		Schema.encodeEffect(Schema.fromJsonString(Schema.toCodecJson(schema))),
}
