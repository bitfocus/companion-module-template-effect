export { Module, toCompanion } from './instance.ts'
export { ModuleApi, Status } from './module-api.ts'
export { ModuleStatus, type StatusItem, type StatusTracker } from './module-status.ts'
export { Field } from './fields.ts'
export { Action, Feedback, Preset, Value } from './controls.ts'
export { Domain } from './domain.ts'
export { Variables } from './domain-variables.ts'
export { Variable } from './variable.ts'
export { Live } from './live.ts'
export { LiveMap } from './live-map.ts'
export { Send, type SendStrategy } from './send.ts'
export type { Definitions, Reaction } from './domain-registry.ts'
export { Upgrade, UpgradeInput } from './upgrades.ts'
export { Transport, type WebSocketTarget } from './connection.ts'
export { ConnectionError } from './connection-error.ts'
export type { TcpTarget } from './tcp.ts'
export { Session, type LiveSession, type LoginSession, type RemoteValue } from './session-service.ts'
export { ActionContext, type ActionDefinition, type FeedbackDefinition } from './callbacks.ts'
export type { ModuleCommands, RecordedAction, ActionDefinitions, FeedbackDefinitions } from './module-api.ts'
export { Network, NetworkError, NetworkEvent } from './network.ts'
export { UdpError } from './udp.ts'
// Plain values and functions of the SDK.
export {
	Regex,
	combineRgb,
	splitRgb,
	splitHex,
	splitHsl,
	splitHsv,
	parseEscapeCharacters,
	substituteEscapeCharacters,
	ButtonGraphicsDecorationType,
	ButtonGraphicsShowStatusIcons,
	INTERNAL_PRESET_MIN_API_VERSION,
} from '@companion-module/base'
export { actionFields, feedbackFields } from './fields.ts'
export type {
	CompanionActionEvent as ActionEvent,
	CompanionActionInfo as ActionInfo,
	CompanionFeedbackInfo as FeedbackInfo,
	CompanionButtonStyleProps as ButtonStyle,
	CompanionPresetDefinitions as PresetDefinitions,
	CompanionPresetSection as PresetSection,
	CompanionGraphicsCompositeElementDefinitions as CompositeElements,
	SomeButtonGraphicsElement as GraphicsElement,
	CompanionHTTPRequest as HttpRequest,
	CompanionHTTPResponse as HttpResponse,
	OSCSomeArguments as OscArguments,
	InstanceBaseOptions as InstanceOptions,
	CompanionMigrationAction as MigrationAction,
	CompanionMigrationFeedback as MigrationFeedback,
	ExpressionOrValue,
	JsonObject,
	JsonValue,
} from '@companion-module/base'
export type { Selection, Settings } from './settings.ts'
