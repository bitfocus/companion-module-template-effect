import type {
	CompanionInputFieldBase,
	SomeCompanionConfigField,
	SomeCompanionActionInputField,
	SomeCompanionFeedbackInputField,
} from '@companion-module/base'
import { Effect, Schema, SchemaIssue, SchemaTransformation, Struct } from 'effect'

type Kind = CompanionInputFieldBase['type']
type Input = (SomeCompanionConfigField | SomeCompanionActionInputField | SomeCompanionFeedbackInputField) & {
	width: number
}
type Options<K extends Kind> = Omit<Extract<Input, { type: K }>, 'id' | 'type' | 'width'> & { width?: number }
type Editor = (id: string) => Input
type Choice = string | number
type Choices<Id extends Choice> = readonly { readonly id: Id; readonly label: string }[]

declare module 'effect/Schema' {
	namespace Annotations {
		interface Annotations {
			readonly companionEditor?: Editor
			readonly companionStored?: boolean
		}
	}
}

const editor =
	(companionEditor: Editor) =>
	<S extends Schema.Top>(schema: S) =>
		Schema.annotateKey<S>({ companionEditor })(schema)

function textSchema({ minLength, regex }: { minLength?: number; regex?: string }) {
	const schema = Schema.String.check(Schema.isMinLength(minLength ?? 0))
	if (!regex) {
		return schema
	}
	const literal = /^\/(.*)\/([imsu]*)$/.exec(regex)
	return schema.check(Schema.isPattern(literal ? new RegExp(literal[1], literal[2]) : new RegExp(regex)))
}

// Keep the keys exhaustive over the installed SDK. The public helpers use idiomatic names.
const editors = {
	'static-text': ({ width = 12, ...options }: Options<'static-text'>) =>
		Schema.optionalKey(Schema.Never).pipe(editor((id) => ({ ...options, id, type: 'static-text', width }))),
	'secret-text': ({ width = 12, ...options }: Options<'secret-text'>) =>
		Schema.RedactedFromValue(textSchema(options), { label: options.label }).pipe(
			Schema.withDecodingDefaultKey(Effect.succeed(options.default ?? '')),
			editor((id) => ({ ...options, type: 'secret-text', id, width })),
		),
	'bonjour-device': ({ width = 12, ...options }: Options<'bonjour-device'>) =>
		Schema.OptionFromNullOr(Schema.String).pipe(
			Schema.withDecodingDefaultKey(Effect.succeed(null)),
			editor((id) => ({ ...options, id, type: 'bonjour-device', width })),
		),
	'custom-variable': ({ width = 12, ...options }: Options<'custom-variable'>) =>
		Schema.String.pipe(editor((id) => ({ ...options, id, type: 'custom-variable', width }))),
	textinput: ({ width = 12, default: value = '', ...options }: Options<'textinput'>) =>
		textSchema(options).pipe(
			Schema.withDecodingDefaultKey(Effect.succeed(value)),
			editor((id) => ({ ...options, type: 'textinput', id, width, default: value })),
		),
	number: ({ width = 6, ...options }: Options<'number'>) =>
		(options.asInteger ? Schema.Int : Schema.Finite)
			.check(Schema.isBetween({ minimum: options.min, maximum: options.max }))
			.pipe(
				Schema.withDecodingDefaultKey(Effect.succeed(options.default)),
				editor((id) => ({ ...options, id, type: 'number', width })),
			),
	checkbox: ({
		width = 6,
		default: value = false,
		...options
	}: Omit<Options<'checkbox'>, 'default'> & { default?: boolean }) =>
		Schema.Boolean.pipe(
			Schema.withDecodingDefaultKey(Effect.succeed(value)),
			editor((id) => ({ ...options, type: 'checkbox', id, width, default: value })),
		),
	colorpicker: <const T extends 'number' | 'string' = 'number'>({
		width = 6,
		...options
	}: Omit<Options<'colorpicker'>, 'default' | 'returnType'> & {
		returnType?: T
		default: T extends 'string' ? string : number
	}) =>
		Schema.Union([Schema.Int, Schema.String]).pipe(
			Schema.refine(
				(value): value is T extends 'string' ? string : number =>
					typeof value === (options.returnType ?? 'number'),
			),
			Schema.withDecodingDefaultKey(Effect.succeed(options.default)),
			editor((id) => ({ ...options, id, type: 'colorpicker', width })),
		),
	dropdown: <const Id extends Choice, const Custom extends boolean = false, const Invalid extends boolean = false>({
		width = 6,
		choices,
		...options
	}: Omit<Options<'dropdown'>, 'choices' | 'default' | 'allowCustom' | 'allowInvalidValues'> & {
		choices: Choices<Id>
		default: NoInfer<Id> | (Custom extends true ? string : never)
		allowCustom?: Custom
		/** Passes on whatever an expression returns, so the value can be any text or number. */
		allowInvalidValues?: Invalid
	}) => {
		type Value = Id | (Custom extends true ? string : never) | (Invalid extends true ? Choice : never)
		const custom = Schema.is(textSchema(options))
		// Large inventories can validate the same dropdown for thousands of presets.
		const ids = new Set<Choice>(choices.map(({ id }) => id))
		// An expression often returns the text "3" for the choice 3.
		const byText = new Map<string, Choice>(choices.map(({ id }) => [String(id), id]))
		const Either = Schema.Union([Schema.String, Schema.Finite])
		return Either.pipe(
			Schema.decodeTo(
				Either,
				SchemaTransformation.transform({
					decode: (value: Choice) => (ids.has(value) ? value : (byText.get(String(value)) ?? value)),
					encode: (value: Choice) => value,
				}),
			),
			Schema.refine(
				(value): value is Value =>
					ids.has(value) ||
					options.allowInvalidValues === true ||
					(options.allowCustom === true && custom(value)),
				{ message: 'The selected choice is unavailable' },
			),
			Schema.withDecodingDefaultKey(Effect.succeed(options.default)),
			editor((id) => ({ ...options, id, type: 'dropdown', width, choices: [...choices] })),
		)
	},
	multidropdown: <const Id extends Choice>({
		width = 12,
		choices,
		default: values,
		...options
	}: Omit<Options<'multidropdown'>, 'choices' | 'default'> & {
		choices: Choices<Id>
		default: readonly NoInfer<Id>[]
	}) =>
		Schema.Array(Schema.Literals(choices.map(({ id }) => id)))
			.check(
				Schema.isUnique(),
				Schema.isBetweenLength(options.minSelection ?? 0, options.maxSelection ?? choices.length),
			)
			.pipe(
				Schema.withDecodingDefaultKey(Effect.succeed(values)),
				editor((id) => ({
					...options,
					id,
					type: 'multidropdown',
					width,
					choices: [...choices],
					default: [...values],
				})),
			),
} satisfies Record<Kind, unknown>

export const Field = {
	/** Non-secret device metadata persisted with config, without a form control. */
	stored: <S extends Schema.Top>(schema: S) =>
		Schema.optionalKey(schema).pipe(Schema.annotateKey({ companionStored: true })),
	staticText: editors['static-text'],
	text: editors.textinput,
	secret: editors['secret-text'],
	checkbox: editors.checkbox,
	number: editors.number,
	integer: (options: Omit<Options<'number'>, 'asInteger'>) => editors.number({ ...options, asInteger: true }),
	color: editors.colorpicker,
	dropdown: editors.dropdown,
	multiDropdown: editors.multidropdown,
	bonjourDevice: editors['bonjour-device'],
	/** @deprecated Companion recommends the action result flow for new modules. */
	customVariable: editors['custom-variable'],
}

export type Form = Schema.Codec<unknown, unknown> & { readonly fields: Schema.Struct.Fields }

// Schema.decodeTo keeps the editor on the input side of the transformation.
function fieldEditor(schema: Schema.Constraint): Editor | undefined {
	const build = Schema.resolveAnnotationsKey(schema)?.companionEditor
	if (build || !('from' in schema) || !Schema.isSchema(schema.from)) {
		return build
	}
	return fieldEditor(schema.from)
}

function fields(schema: Form, config = false) {
	return Struct.keys(schema.fields).flatMap((id) => {
		const field = schema.fields[id]
		const build = fieldEditor(field)
		if (Schema.resolveAnnotationsKey(field)?.companionStored) {
			if (!config || build) {
				throw new Error('Stored fields require a plain schema in the connection configuration.')
			}
			return []
		}
		if (!build) {
			throw new Error(`Missing editor for field "${id}". Use Field or supply a companionEditor annotation.`)
		}
		return build(id)
	})
}

export function configFields(schema: Form): SomeCompanionConfigField[] {
	return fields(schema, true).map((field) => {
		if (field.type === 'custom-variable') {
			throw new Error(`"${field.id}" is only supported in action options.`)
		}
		return field
	})
}

const formatIssues = SchemaIssue.makeFormatterStandardSchemaV1()

// Built-in issue messages name the rule and never the rejected value, so secrets stay private.
// These reach the log. Keep the value out of the message of a custom check too.
export function describeIssues(schema: Form, { issue }: Schema.SchemaError) {
	return formatIssues(issue).issues.map(({ path, message }) => {
		const id = path?.[0]
		if (typeof id !== 'string' || !Object.hasOwn(schema.fields, id)) {
			return { id: undefined, label: 'Settings', message }
		}
		return { id, label: fieldEditor(schema.fields[id])?.(id).label ?? id, message }
	})
}

export function actionFields(schema: Form): SomeCompanionActionInputField[] {
	return fields(schema).map(({ width: _width, ...option }) => {
		if (option.type === 'secret-text' || option.type === 'bonjour-device') {
			throw new Error(`"${option.id}" belongs in the connection configuration.`)
		}
		return option
	})
}

export function feedbackFields(schema: Form): SomeCompanionFeedbackInputField[] {
	return actionFields(schema).map((field) => {
		if (field.type === 'custom-variable') {
			throw new Error(`"${field.id}" is only supported in action options.`)
		}
		return field
	})
}
