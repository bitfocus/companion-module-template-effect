import type { CompanionHTTPRequest, CompanionHTTPResponse } from '@companion-module/base'
import { Context, Effect, Layer, Option, type Scope, Semaphore } from 'effect'
import { DomainRegistry } from './domain-registry.ts'
import type { Form } from './fields.ts'
import {
	makeSettings,
	makeSettingsState,
	resolveConfig,
	type ConfigSource,
	type ConfigDependency,
	type Settings,
	type SettingsState,
} from './settings.ts'
import { ModuleApi, Status } from './module-api.ts'
import { ModuleStatus } from './module-status.ts'

const configSource = Symbol('config')
type Program<A = void> = Effect.Effect<A, never, ModuleApi | ModuleStatus>
export interface Lifecycle<C> {
	readonly init?: (config: C, isFirstInit: boolean) => Program
	readonly configUpdated?: (config: C) => Program
	readonly configure?: (config: C) => Program
	readonly invalidConfig?: Program
	readonly destroy?: Program
	readonly http?: (
		request: CompanionHTTPRequest,
	) => Effect.Effect<CompanionHTTPResponse, never, ModuleApi | ModuleStatus | Scope.Scope>
	readonly recording?: (active: boolean) => Effect.Effect<void, never, ModuleApi | ModuleStatus | Scope.Scope>
}

type Setup<C, R> = Effect.Effect<Lifecycle<C> | void, never, R>
export type Make<C, R> = Setup<C, R> | ((settings: Settings<C>) => Setup<C, R>)

export class ModuleBase extends Context.Service<
	ModuleBase,
	{
		readonly configure: (input: unknown, firstInit?: boolean) => Program
		readonly http: Lifecycle<never>['http']
		readonly recording: Lifecycle<never>['recording']
	}
>()('companion/ModuleBase') {
	static layer<S extends Form, R>(
		config: ConfigSource<S>,
		make: Make<S['Type'], R | ConfigDependency<S>>,
		state?: SettingsState<S['Type']>,
	) {
		type C = S['Type']
		const ConfigValues = resolveConfig(config)
		return Layer.effect(
			this,
			Effect.gen(function* () {
				const status = yield* ModuleStatus
				const ref = state ?? (yield* makeSettingsState<C>())
				const { settings, accept, notify } = yield* makeSettings(ConfigValues.schema, ref)
				const domains = yield* DomainRegistry.make
				const setup = typeof make === 'function' ? make(settings) : make
				const hooks: Lifecycle<C> =
					(yield* setup.pipe(
						Effect.provideService(ConfigValues, settings),
						Effect.provideService(DomainRegistry, domains),
					)) ?? {}
				const cleanup = hooks.destroy
				if (cleanup) {
					yield* Effect.addFinalizer(() => cleanup)
				}
				const lock = yield* Semaphore.make(1)
				// Keep the original flag if the first valid configuration arrives after init.
				let pendingInit: boolean | undefined
				const apply = Effect.fn('ModuleBase.apply')(function* (next: C) {
					if (pendingInit !== undefined) {
						yield* hooks.init?.(next, pendingInit) ?? Effect.void
					} else {
						yield* hooks.configUpdated?.(next) ?? Effect.void
					}
					yield* hooks.configure?.(next) ?? Effect.void
					yield* notify(Option.some(next))
					yield* domains.refreshLabel
					yield* status.clear(configSource)
					pendingInit = undefined
				})
				const configure = Effect.fn('ModuleBase.configure')(function* (input: unknown, firstInit?: boolean) {
					if (firstInit !== undefined) {
						pendingInit = firstInit
					}
					yield* accept(input).pipe(
						Effect.matchEffect({
							onFailure: () =>
								status
									.set(configSource, Status.BadConfig, 'Check the connection settings.')
									.pipe(
										Effect.andThen(notify(Option.none())),
										Effect.andThen(hooks.invalidConfig ?? Effect.void),
									),
							onSuccess: apply,
						}),
					)
				}, Semaphore.withPermit(lock))
				return ModuleBase.of({ configure, http: hooks.http, recording: hooks.recording })
			}),
		)
	}
}
