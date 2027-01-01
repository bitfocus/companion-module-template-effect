import { Schema } from 'effect'

/** Why an action did nothing, for the person who pressed the button. */
export class Problem extends Schema.TaggedError<Problem, { readonly brand: unique symbol }>()('Problem', {
	message: Schema.String,
}) {}
