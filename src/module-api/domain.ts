import type {
	CompanionActionEvent,
	CompanionFeedbackInfo,
	CompanionPresetDefinitions,
	CompanionFeedbackButtonStyleResult,
} from '@companion-module/base'
import { Effect, Fiber, Predicate, Record, Schema, type Scope } from 'effect'
import type { ModuleStatus } from './module-status.ts'
import { type Form, actionFields, feedbackFields } from './fields.ts'
import type { ActionContext } from './callbacks.ts'
import {
	DomainRegistry,
	dynamic,
	type Domain as DomainEffect,
	type Definitions,
	type Reaction,
} from './domain-registry.ts'
import { ModuleApi } from './module-api.ts'

type Endpoints = Record<string, { name: string; options: Form }>
type Styled = { style: CompanionFeedbackButtonStyleResult; value?: never }
type Valued = { value: Schema.Codec<unknown, unknown>; style?: never }
type Feedbacks = Record<string, { name: string; options: Form } & (Styled | Valued)>
type Selection<T extends Endpoints, Kind = unknown> = {
	[K in keyof T & string]: T[K] extends Kind ? { id: K; options: T[K]['options']['Type'] } : never
}[keyof T & string]
type Button<A extends Endpoints, F extends Feedbacks> = {
	name: string
	text: string
	press: Selection<A>
	when?: Selection<F, Styled>
}

type Handler<Input, Output, Event, R = never> = (
	input: Input,
	event: Omit<Event, 'options'>,
) => Effect.Effect<Output, { readonly message: string }, Scope.Scope | ModuleApi | ModuleStatus | R>

type Handlers<T extends Endpoints, Output, Event, R = never> = {
	readonly [K in keyof T]: Handler<T[K]['options']['Type'], Output, Event, R>
}
type FeedbackResult<T> = T extends Valued ? T['value']['Type'] : boolean
type Programs<A extends Endpoints, F extends Feedbacks> = {
	readonly reactions?: readonly Reaction[]
	readonly actions: Handlers<A, void, CompanionActionEvent, ActionContext>
	readonly definitions?: Definitions
	readonly feedbacks: {
		readonly [K in keyof F]: Handler<F[K]['options']['Type'], FeedbackResult<F[K]>, CompanionFeedbackInfo>
	}
}

function bind<T extends Endpoints, B, E extends { options: unknown }, R>(
	api: ModuleApi['Service'],
	lifetime: Scope.Scope,
	endpoints: T,
	handlers: Handlers<T, B, E, R>,
) {
	return <Output>(
		key: keyof T & string,
		fallback: Output,
		encode: (value: B) => Effect.Effect<Output, Schema.SchemaError>,
	) => {
		const decode = api.json.decode(endpoints[key].options)
		const handler = handlers[key]
		return (event: E) =>
			Effect.suspend(() => {
				if (Predicate.isTagged(lifetime.state, 'Closed')) {
					return Effect.succeed(fallback)
				}
				const run = decode(event.options).pipe(
					Effect.flatMap((input) => handler(input, event)),
					Effect.flatMap(encode),
					Effect.catch((error) =>
						Effect.logWarning(error.message).pipe(
							Effect.annotateLogs({ endpoint: key }),
							Effect.as(fallback),
						),
					),
				)
				// A callback belongs to both the SDK request and this particular domain generation.
				return Effect.uninterruptibleMask((restore) =>
					Effect.forkIn(restore(run), lifetime, { startImmediately: true }).pipe(
						Effect.flatMap((fiber) =>
							restore(Fiber.join(fiber)).pipe(Effect.onInterrupt(() => Fiber.interrupt(fiber))),
						),
					),
				)
			})
	}
}

export const Domain = {
	dynamic,
	mount: <R = never>(domains: readonly DomainEffect<R>[]) =>
		DomainRegistry.use((registry) => registry.mount(domains)),
	define: Effect.fn('Domain.define')(function* <
		V extends Form,
		A extends Endpoints,
		F extends Feedbacks,
		R = never,
	>(contract: {
		name: string
		variables: V
		actions: A
		feedbacks: F
		presets?: (variable: (key: keyof V['fields'] & string) => string) => Record<string, Button<A, F>>
		handlers: (context: {
			readonly api: ModuleApi['Service']
			readonly publish: (values: V['Type']) => Effect.Effect<void>
		}) => Effect.Effect<Programs<A, F>, never, R>
	}) {
		const lifetime = yield* Effect.scope
		const api = yield* ModuleApi
		const encode = api.json.object(contract.variables)
		const publish = (values: V['Type']) =>
			encode(values).pipe(
				Effect.matchEffect({
					onFailure: (error) => Effect.logError(error.message),
					onSuccess: (encoded) => api.setVariableValues(encoded),
				}),
			)
		const handlers = yield* contract.handlers({ api, publish })
		const actionOptions = Record.map(contract.actions, ({ options }) => api.json.object(options))
		const feedbackOptions = Record.map(contract.feedbacks, ({ options }) => api.json.object(options))
		const action = bind<A, void, CompanionActionEvent, ActionContext>(
			api,
			lifetime,
			contract.actions,
			handlers.actions,
		)
		const feedback = bind<F, unknown, CompanionFeedbackInfo, never>(
			api,
			lifetime,
			contract.feedbacks,
			handlers.feedbacks,
		)
		return {
			name: contract.name,
			reactions: handlers.reactions,
			definitions: handlers.definitions,
			actions: Record.map(contract.actions, (item, id) => ({
				name: item.name,
				options: actionFields(item.options),
				callback: action(id, undefined, Effect.succeed),
			})),
			feedbacks: Record.map(contract.feedbacks, (item, id) => {
				const fields = { name: item.name, options: feedbackFields(item.options) }
				if (item.value) {
					return {
						...fields,
						type: 'value' as const,
						callback: feedback(id, null, api.json.encode(item.value)),
					}
				}
				return {
					...fields,
					type: 'boolean' as const,
					defaultStyle: item.style,
					callback: feedback(id, false, Schema.decodeUnknownEffect(Schema.Boolean)),
				}
			}),
			variables: Record.map(contract.variables.fields, (field, id) => ({
				name: Schema.resolveAnnotations(field)?.title ?? id,
			})),
			presets: Effect.fn('Domain.presets')(function* (label: string) {
				const buttons = contract.presets?.((id) => `$(${label}:${id})`) ?? {}
				const definitions: CompanionPresetDefinitions = {}
				for (const [id, { name, text, press, when }] of Object.entries(buttons)) {
					const values = yield* actionOptions[press.id](press.options)
					const feedbacks = []
					if (when) {
						const feedback = contract.feedbacks[when.id]
						const input = yield* feedbackOptions[when.id](when.options)
						feedbacks.push({ feedbackId: when.id, options: input, style: feedback.style })
					}
					definitions[id] = {
						type: 'simple',
						name,
						style: { text, size: 'auto', color: 0xffffff, bgcolor: 0x142338, show_topbar: false },
						steps: [{ down: [{ actionId: press.id, options: values }], up: [] }],
						feedbacks,
					}
				}
				return definitions
			}, Effect.orDie),
		}
	}),
}
