import type {
	CompanionInputFieldBase,
	SomeCompanionConfigField,
	SomeCompanionActionInputField,
	SomeCompanionFeedbackInputField,
} from '@companion-module/base'
import { Effect, Schema, SchemaIssue, SchemaTransformation, Stream, Struct } from 'effect'
import type { DomainServices } from './domain.ts'

type Kind = CompanionInputFieldBase['type']
type Input = (SomeCompanionConfigField | SomeCompanionActionInputField | SomeCompanionFeedbackInputField) & {
	width: number
}
type Options<K extends Kind> = Omit<Extract<Input, { type: K }>, 'id' | 'type' | 'width'> & { width?: number }
// A dropdown with live choices is drawn again when they change.
type Editor = (id: string, choices?: Lookup) => Input
type Choice = string | number
export type Choices<Id extends Choice = Choice> = readonly { readonly id: Id; readonly label: string }[]
type LiveChoices<Id extends Choice = Choice> = Stream.Stream<Choices<Id>, never, DomainServices>
// A list that changes has no fixed default, so the first choice is used unless there is a better one.
type Choosable<Id extends Choice, Default> =
	| { choices: Choices<Id>; default: Default }
	| { choices: LiveChoices<Id>; default?: Default }

// How a dropdown uses choices that only the running domain knows.
interface LiveDropdown {
	readonly changes: LiveChoices
	// Undefined when it is not one of the choices.
	readonly read: (value: unknown, choices: Lookup) => unknown
	readonly fallback: (choices: Lookup) => unknown
	// Without choices, there is nothing it could be set to.
	readonly isRequired: boolean
}

declare module 'effect/Schema' {
	namespace Annotations {
		interface Annotations {
			readonly companionEditor?: Editor
			readonly companionChoices?: LiveDropdown | undefined
			readonly companionStored?: boolean
		}
	}
}

const editor =
	(companionEditor: Editor, companionChoices?: LiveDropdown) =>
	<S extends Schema.Top>(schema: S) =>
		Schema.annotateKey<S>({ companionEditor, companionChoices })(schema)

export interface Lookup {
	readonly list: Choices
	readonly find: (value: unknown) => Choice | undefined
}
// Large inventories can validate the same dropdown for thousands of presets.
export function lookup(list: Choices): Lookup {
	const ids = new Map<unknown, Choice>(list.map(({ id }) => [id, id]))
	// An expression often returns the text "3" for the choice 3.
	const byText = new Map<unknown, Choice>(list.map(({ id }) => [String(id), id]))
	return { list, find: (value) => ids.get(value) ?? byText.get(typeof value === 'number' ? String(value) : value) }
}

const Either = Schema.Union([Schema.String, Schema.Finite])
// Live choices are checked by the running domain, which then passes on only what is in the list.
const choice = <Value extends Choice>(known: Lookup | undefined, accepts: (value: Choice) => boolean) =>
	Either.pipe(
		Schema.decodeTo(
			Either,
			SchemaTransformation.transform({
				decode: (value: Choice) => known?.find(value) ?? value,
				encode: (value: Choice) => value,
			}),
		),
		Schema.refine((value): value is Value => !known || known.find(value) === value || accepts(value), {
			message: 'The selected choice is unavailable',
		}),
	)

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
		default: preferred,
		...options
	}: Omit<Options<'dropdown'>, 'choices' | 'default' | 'allowCustom' | 'allowInvalidValues'> & {
		allowCustom?: Custom
		/** Passes on whatever an expression returns, so the value can be any text or number. */
		allowInvalidValues?: Invalid
	} & Choosable<Id, NoInfer<Id> | (Custom extends true ? string : never)>) => {
		type Value = Id | (Custom extends true ? string : never) | (Invalid extends true ? Choice : never)
		const custom = Schema.is(textSchema(options))
		const accepts = (value: unknown): value is Choice =>
			(options.allowInvalidValues === true && Schema.is(Either)(value)) ||
			(options.allowCustom === true && custom(value))
		const read = (value: unknown, known: Lookup) => known.find(value) ?? (accepts(value) ? value : undefined)
		const fallback = (known: Lookup) => read(preferred, known) ?? known.list.at(0)?.id
		const live = Stream.isStream(choices)
		const fixed = live ? undefined : lookup(choices)
		return choice<Value>(fixed, accepts).pipe(
			Schema.withDecodingDefaultKey(Effect.succeed(preferred ?? '')),
			editor(
				(id, known = fixed ?? lookup([])) => ({
					...options,
					id,
					type: 'dropdown',
					width,
					choices: [...known.list],
					default: (live ? fallback(known) : preferred) ?? '',
				}),
				live
					? {
							changes: choices,
							read,
							fallback,
							isRequired: !options.allowCustom && !options.allowInvalidValues,
						}
					: undefined,
			),
		)
	},
	multidropdown: <const Id extends Choice>({
		width = 12,
		choices,
		default: preferred = [],
		...options
	}: Omit<Options<'multidropdown'>, 'choices' | 'default'> & Choosable<Id, readonly NoInfer<Id>[]>) => {
		const live = Stream.isStream(choices)
		const fixed = live ? undefined : lookup(choices)
		const read = (values: unknown, known: Lookup) => {
			const found = Array.isArray(values) ? values.map((value) => known.find(value)) : [undefined]
			return found.includes(undefined) ? undefined : found
		}
		const inList = (known: Lookup) => preferred.filter((id) => known.find(id) !== undefined)
		return Schema.Array(choice<Id>(fixed, () => false))
			.check(
				Schema.isUnique(),
				Schema.isBetweenLength(
					options.minSelection ?? 0,
					options.maxSelection ?? fixed?.list.length ?? Number.MAX_SAFE_INTEGER,
				),
			)
			.pipe(
				Schema.withDecodingDefaultKey(Effect.succeed(preferred)),
				editor(
					(id, known = fixed ?? lookup([])) => ({
						...options,
						id,
						type: 'multidropdown',
						width,
						choices: [...known.list],
						default: live ? inList(known) : [...preferred],
					}),
					live ? { changes: choices, read, fallback: inList, isRequired: true } : undefined,
				),
			)
	},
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
function annotations(schema: Schema.Constraint) {
	const own = Schema.resolveAnnotationsKey(schema)
	if (own?.companionEditor || !('from' in schema) || !Schema.isSchema(schema.from)) {
		return own
	}
	return annotations(schema.from)
}
const fieldEditor = (schema: Schema.Constraint) => annotations(schema)?.companionEditor

/** The dropdowns whose choices come from a stream. */
export const liveChoices = (schema: Form) =>
	Struct.keys(schema.fields).flatMap((id) => {
		const live = annotations(schema.fields[id])?.companionChoices
		return live ? [{ id, ...live }] : []
	})

type Shown = ReadonlyMap<string, Lookup>
function fields(schema: Form, config = false, choices?: Shown) {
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
		return build(id, choices?.get(id))
	})
}

export function configFields(schema: Form): SomeCompanionConfigField[] {
	const [live] = liveChoices(schema)
	if (live) {
		throw new Error(`"${live.id}" needs a list of choices. Only controls can follow a stream of them.`)
	}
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

export function actionFields(schema: Form, choices?: Shown): SomeCompanionActionInputField[] {
	return fields(schema, false, choices).map(({ width: _width, ...option }) => {
		if (option.type === 'secret-text' || option.type === 'bonjour-device') {
			throw new Error(`"${option.id}" belongs in the connection configuration.`)
		}
		return option
	})
}

export function feedbackFields(schema: Form, choices?: Shown): SomeCompanionFeedbackInputField[] {
	return actionFields(schema, choices).map((field) => {
		if (field.type === 'custom-variable') {
			throw new Error(`"${field.id}" is only supported in action options.`)
		}
		return field
	})
}
