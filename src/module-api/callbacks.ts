import type {
	CompanionActionDefinition,
	CompanionActionContext,
	CompanionActionCallbackContext,
	CompanionBooleanFeedbackDefinition,
	CompanionValueFeedbackDefinition,
} from '@companion-module/base'
import { Context, Duration, Effect, type Scope } from 'effect'
import type { ModuleStatus } from './module-status.ts'
import type { ModuleApi, Run } from './module-api.ts'

// Only action execution and subscription hooks receive this capability.
export class ActionContext extends Context.Service<
	ActionContext,
	{
		readonly setCustomVariableValue: (
			...args: Parameters<CompanionActionContext['setCustomVariableValue']>
		) => Effect.Effect<void>
	}
>()('companion/ActionContext') {}

type Callback<A, R = never> = Effect.Effect<A, never, Scope.Scope | ModuleApi | ModuleStatus | R>
type Handler<T> = T extends (event: infer E, context: infer C) => infer A
	? (event: E) => Callback<Awaited<A>, C extends CompanionActionContext ? ActionContext : never>
	: T
type Lift<D> = { [K in keyof D]: K extends 'learnTimeout' ? Duration.Duration : Handler<D[K]> }
export type ActionDefinition = Lift<CompanionActionDefinition>
type SdkFeedback = CompanionBooleanFeedbackDefinition | CompanionValueFeedbackDefinition
export type FeedbackDefinition = Lift<CompanionBooleanFeedbackDefinition> | Lift<CompanionValueFeedbackDefinition>

function callback<E, A>(run: Run, program: (event: E) => Callback<A>) {
	return (event: E, context: { signal: AbortSignal }) =>
		run(
			Effect.suspend(() => program(event)),
			context.signal,
		)
}

function withAction<E, A>(run: Run, program: (event: E) => Callback<A, ActionContext>) {
	return (event: E, context: CompanionActionContext | CompanionActionCallbackContext) =>
		run(
			Effect.suspend(() => program(event)).pipe(
				Effect.provideService(ActionContext, {
					setCustomVariableValue: (...args) => Effect.sync(() => context.setCustomVariableValue(...args)),
				}),
			),
			'signal' in context ? context.signal : undefined,
		)
}

export function actionCallback(run: Run, action: ActionDefinition): CompanionActionDefinition {
	const {
		learn,
		learnTimeout,
		subscribe,
		unsubscribe,
		optionsToMonitorForSubscribe,
		skipUnsubscribeOnOptionsChange,
		callback: _callback,
		hasResult: _hasResult,
		...meta
	} = action
	const base = {
		...meta,
		learnTimeout: learnTimeout && Duration.toMillis(learnTimeout),
		learn: learn && callback(run, learn),
	}
	const definition = subscribe
		? {
				...base,
				optionsToMonitorForSubscribe,
				skipUnsubscribeOnOptionsChange,
				subscribe: withAction(run, subscribe),
				unsubscribe: unsubscribe && withAction(run, unsubscribe),
			}
		: base
	return action.hasResult
		? { ...definition, hasResult: true, callback: withAction(run, action.callback) }
		: { ...definition, callback: withAction(run, action.callback) }
}

export function feedbackCallback(run: Run, feedback: FeedbackDefinition): SdkFeedback {
	const { learn, learnTimeout, unsubscribe } = feedback
	const hooks = {
		learnTimeout: learnTimeout && Duration.toMillis(learnTimeout),
		learn: learn && callback(run, learn),
		unsubscribe:
			unsubscribe &&
			((event: Parameters<typeof unsubscribe>[0]) => run(Effect.suspend(() => unsubscribe(event)))),
	}
	switch (feedback.type) {
		case 'boolean':
			return { ...feedback, ...hooks, callback: callback(run, feedback.callback) }
		case 'value':
			return { ...feedback, ...hooks, callback: callback(run, feedback.callback) }
	}
}
