import { Predicate, Schema } from 'effect'

// Transient failures are retried. The other kinds wait until the settings are saved again.
export class ConnectionError extends Schema.TaggedError<ConnectionError, { readonly brand: unique symbol }>()(
	'ConnectionError',
	{
		message: Schema.String,
		kind: Schema.Literals(['transient', 'authentication', 'configuration']),
	},
) {}

// Network errors arrive wrapped in events and aggregates, and some carry only a code.
export function describeCause(cause: unknown): string | undefined {
	const read = (key: string) => (Predicate.hasProperty(cause, key) ? cause[key] : undefined)
	const errors = read('errors')
	const nested = read('error') ?? (Array.isArray(errors) ? errors[0] : undefined)
	const text = [read('message'), read('code')].find((value) => Predicate.isString(value) && value !== '')
	return (nested ? describeCause(nested) : undefined) ?? (Predicate.isString(text) ? text : undefined)
}
