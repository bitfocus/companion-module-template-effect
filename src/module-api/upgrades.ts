import {
	CreateConvertToBooleanFeedbackUpgradeScript,
	CreateUseActionResultStoreUpgradeScript,
	CreateUseBuiltinInvertForFeedbacksUpgradeScript,
	EmptyUpgradeScript,
	FixupBooleanOrVariablesValueToExpressions,
	FixupNumericOrVariablesValueToExpressions,
	type CompanionMigrationAction,
	type CompanionStaticUpgradeScript,
	type JsonObject,
} from '@companion-module/base'
import { Context, Effect } from 'effect'

type Script = CompanionStaticUpgradeScript<JsonObject, JsonObject | undefined>
export class UpgradeInput extends Context.Service<
	UpgradeInput,
	{
		readonly context: Parameters<Script>[0]
		readonly props: Parameters<Script>[1]
	}
>()('companion/UpgradeInput') {}

export type Upgrade = Effect.Effect<ReturnType<Script>, never, UpgradeInput>

// Built-in scripts modify their arguments. Give each run a fresh migration payload.
function fromScript(script: Script): Upgrade {
	return UpgradeInput.use(({ context, props }) => Effect.sync(() => script(context, structuredClone(props))))
}

export const Upgrade = {
	empty: fromScript(EmptyUpgradeScript),
	booleanFeedback: (map: Parameters<typeof CreateConvertToBooleanFeedbackUpgradeScript>[0]) =>
		fromScript(CreateConvertToBooleanFeedbackUpgradeScript(map)),
	builtinInvert: (map: Record<string, string>) =>
		fromScript(CreateUseBuiltinInvertForFeedbacksUpgradeScript<JsonObject, JsonObject | undefined>(map)),
	actionResultStore: (map: Record<string, string>) =>
		fromScript(CreateUseActionResultStoreUpgradeScript<JsonObject, JsonObject | undefined>(map)),
	booleanExpression: (value: Parameters<typeof FixupBooleanOrVariablesValueToExpressions>[0]) =>
		Effect.sync(() => FixupBooleanOrVariablesValueToExpressions(value)),
	numericExpression: (value: Parameters<typeof FixupNumericOrVariablesValueToExpressions>[0]) =>
		Effect.sync(() => FixupNumericOrVariablesValueToExpressions(value)),

	// Preserve expression options and metadata when adding a literal default.
	defaultOption(actionId: string, key: string, value: number | string | boolean): Upgrade {
		return UpgradeInput.use(({ props }) =>
			Effect.succeed({
				updatedConfig: null,
				updatedActions: props.actions
					.filter((action) => action.actionId === actionId && action.options[key] === undefined)
					.map<CompanionMigrationAction>((action) => ({
						...action,
						options: { ...action.options, [key]: { isExpression: false, value } },
					})),
				updatedFeedbacks: [],
			}),
		)
	},
}

export const toUpgradeScript =
	(upgrade: Upgrade): Script =>
	(context, props) =>
		upgrade.pipe(Effect.provideService(UpgradeInput, { context, props }), Effect.runSync)
