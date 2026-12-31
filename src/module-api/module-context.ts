import { Context, type Effect, type Scope, type Stream } from 'effect'

/** One running module instance. Its sessions belong to it, and so do changes to its settings. */
export class ModuleContext extends Context.Service<
	ModuleContext,
	{
		// False until the settings are valid, and again while they are not.
		readonly isConfigured: Effect.Effect<boolean>
		// Every save from the settings form, including invalid ones and repeats.
		readonly onConfigure: (listener: () => Effect.Effect<void>) => Effect.Effect<void, never, Scope.Scope>
		// Emits after the module saved settings itself.
		readonly updated: Stream.Stream<void>
	}
>()('companion/ModuleContext') {}
