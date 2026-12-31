import {
	InstanceStatus,
	type InstanceBase,
	type JsonObject,
	type CompanionVariableValues,
	type CompanionRecordedAction,
	type CompanionPresetSection,
	type CompanionPresetDefinitions,
} from '@companion-module/base'
import { Context, Duration, Effect, Layer, Option, Record, type Scope } from 'effect'
import { actionCallback, feedbackCallback, type ActionDefinition, type FeedbackDefinition } from './callbacks.ts'
import { configFields, type Form } from './fields.ts'
import { companionLogger } from './logger.ts'
import { Network } from './network.ts'
import { Color, Escape } from './utilities.ts'
import { variableCommands } from './variables.ts'
import { ModuleStatus, type StatusTracker } from './module-status.ts'
import { Json } from './json.ts'
import { sharedUdpSocket } from './udp.ts'

function saveConfig(host: InstanceBase) {
	return <S extends Form>(schema: S) => {
		const secretsOnly = new Set(
			configFields(schema)
				.filter((field) => field.type === 'secret-text')
				.map((field) => field.id),
		)
		const encode = Json.object(schema)
		return (value: S['Type'], part: 'all' | 'config' | 'secrets' = 'all') =>
			encode(value).pipe(
				Effect.map((encoded) => {
					const config: JsonObject = {}
					const secrets: JsonObject = {}
					for (const id of Object.keys(encoded)) {
						const target = secretsOnly.has(id) ? secrets : config
						target[id] = encoded[id]
					}
					host.saveConfig(
						part === 'secrets' ? undefined : config,
						part !== 'config' && secretsOnly.size > 0 ? secrets : undefined,
					)
				}),
			)
	}
}

const log = { debug: Effect.logDebug, info: Effect.logInfo, warn: Effect.logWarning, error: Effect.logError }

export { InstanceStatus as Status }

export type Run = <A>(
	effect: Effect.Effect<A, never, Scope.Scope | ModuleApi | ModuleStatus>,
	signal?: AbortSignal,
) => Promise<A>
type Host = InstanceBase
export type RecordedAction = Omit<CompanionRecordedAction, 'delay'> & { delay?: Duration.Duration }
export type ActionDefinitions = Record<string, ActionDefinition | false | undefined>
export type FeedbackDefinitions = Record<string, FeedbackDefinition | false | undefined>
type Command<K extends keyof Host> = Host[K] extends (...args: infer A) => void
	? (...args: A) => Effect.Effect<void>
	: never

type Lifecycle =
	| 'init'
	| 'destroy'
	| 'configUpdated'
	| 'getConfigFields'
	| 'handleHttpRequest'
	| 'handleStartStopRecordActions'
// A new public host command makes this adapter fail to compile until it is accounted for.
export interface ModuleCommands extends Record<Exclude<keyof Host, Lifecycle>, unknown> {
	readonly id: Effect.Effect<string>
	readonly label: Effect.Effect<string>
	readonly instanceOptions: Effect.Effect<Readonly<Host['instanceOptions']>>
	readonly setInstanceOptions: (options: Partial<Host['instanceOptions']>) => Effect.Effect<void>
	readonly json: typeof Json
	readonly network: typeof Network
	readonly color: typeof Color
	readonly escape: typeof Escape
	readonly log: Command<'log'>
	readonly updateStatus: Command<'updateStatus'>
	readonly saveConfig: ReturnType<typeof saveConfig>
	readonly setVariableDefinitions: Command<'setVariableDefinitions'>
	readonly setVariableValues: (values: CompanionVariableValues) => Effect.Effect<void>
	readonly getVariableValue: (id: string) => Effect.Effect<Option.Option<CompanionVariableValues[string]>>
	readonly setActionDefinitions: (actions: ActionDefinitions) => Effect.Effect<void>
	readonly setFeedbackDefinitions: (feedbacks: FeedbackDefinitions) => Effect.Effect<void>
	readonly setPresetDefinitions: (
		sections: CompanionPresetSection[],
		presets: CompanionPresetDefinitions,
	) => Effect.Effect<void>
	readonly setCompositeElementDefinitions: Command<'setCompositeElementDefinitions'>
	readonly checkAllFeedbacks: Command<'checkAllFeedbacks'>
	readonly checkFeedbacks: Command<'checkFeedbacks'>
	readonly checkFeedbacksById: Command<'checkFeedbacksById'>
	readonly subscribeActions: Command<'subscribeActions'>
	readonly unsubscribeActions: Command<'unsubscribeActions'>
	readonly unsubscribeFeedbacks: Command<'unsubscribeFeedbacks'>
	readonly recordAction: (action: RecordedAction, uniquenessId?: string) => Effect.Effect<void>
	readonly oscSend: Command<'oscSend'>
	readonly createSharedUdpSocket: ReturnType<typeof sharedUdpSocket>
}

export class ModuleApi extends Context.Service<ModuleApi, ModuleCommands>()('companion/ModuleApi') {
	static layer(host: Host, run: Run) {
		return Layer.effect(
			this,
			Effect.map(ModuleStatus.track, (status) => this.commands(host, run, status)),
		).pipe(
			Layer.provideMerge(ModuleStatus.layer((code, message) => host.updateStatus(code, message))),
			Layer.merge(companionLogger(host)),
		)
	}
	private static commands(host: Host, run: Run, status: StatusTracker): ModuleCommands {
		return {
			id: Effect.sync(() => host.id),
			label: Effect.sync(() => host.label),
			instanceOptions: Effect.sync(() => ({ ...host.instanceOptions })),
			setInstanceOptions: (options) =>
				Effect.sync(() => {
					Object.assign(host.instanceOptions, options)
				}),
			json: Json,
			network: Network,
			color: Color,
			escape: Escape,
			log: (level, message) => log[level](message),
			updateStatus: (code, message) => status.set(code, message ?? undefined),
			saveConfig: saveConfig(host),
			...variableCommands(host),
			getVariableValue: (id) => Effect.sync(() => Option.fromUndefinedOr(host.getVariableValue(id))),
			setActionDefinitions: (actions) =>
				Effect.sync(() =>
					host.setActionDefinitions(
						Record.map(actions, (definition) => definition && actionCallback(run, definition)),
					),
				),
			setFeedbackDefinitions: (feedbacks) =>
				Effect.sync(() =>
					host.setFeedbackDefinitions(
						Record.map(feedbacks, (definition) => definition && feedbackCallback(run, definition)),
					),
				),
			setPresetDefinitions: (sections, presets) =>
				Effect.sync(() => host.setPresetDefinitions(sections, presets)),
			setCompositeElementDefinitions: (definitions) =>
				Effect.sync(() => host.setCompositeElementDefinitions(definitions)),
			checkAllFeedbacks: () => Effect.sync(() => host.checkAllFeedbacks()),
			checkFeedbacks: (first, ...rest) => Effect.sync(() => host.checkFeedbacks(first, ...rest)),
			checkFeedbacksById: (...ids) => Effect.sync(() => host.checkFeedbacksById(...ids)),
			subscribeActions: (...ids) => Effect.sync(() => host.subscribeActions(...ids)),
			unsubscribeActions: (...ids) => Effect.sync(() => host.unsubscribeActions(...ids)),
			unsubscribeFeedbacks: (...ids) => Effect.sync(() => host.unsubscribeFeedbacks(...ids)),
			recordAction: ({ delay, ...action }, id) =>
				Effect.sync(() =>
					host.recordAction(delay ? { ...action, delay: Duration.toMillis(delay) } : action, id),
				),
			oscSend: (...args) => Effect.sync(() => host.oscSend(...args)),
			createSharedUdpSocket: sharedUdpSocket(host),
		}
	}
}
