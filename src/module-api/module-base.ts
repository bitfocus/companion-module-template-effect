import type { CompanionHTTPRequest, CompanionHTTPResponse } from '@companion-module/base'
import { Context, Effect, Layer, Option, type Scope, Semaphore } from 'effect'
import { DomainRegistry } from './domain-registry.ts'
import type { Form } from './fields.ts'
import {
	makeSettings,
	makeSettingsState,
	type ConfigSource,
	type ConfigDependency,
	type SettingsState,
} from './settings.ts'
import { ModuleApi, Status } from './module-api.ts'
import { ModuleContext } from './module-context.ts'
import { ModuleStatus } from './module-status.ts'

type Services = ModuleApi | ModuleStatus
type Http = (request: CompanionHTTPRequest) => Effect.Effect<CompanionHTTPResponse, never, Services | Scope.Scope>
type Recording = (active: boolean) => Effect.Effect<void, never, Services | Scope.Scope>

// The two host requests that have no other home. Settings, statuses and cleanup have their own services.
export class HostHooks extends Context.Service<HostHooks, { http?: Http; recording?: Recording }>()(
	'companion/HostHooks',
) {
	/** Answers HTTP requests to this connection. */
	static readonly http = <R = never>(handler: Http | Effect.Effect<Http, never, R>) =>
		Layer.effectDiscard(
			Effect.gen(function* () {
				const hooks = yield* HostHooks
				hooks.http = Effect.isEffect(handler) ? yield* handler : handler
			}),
		)
	/** Hears when somebody starts or stops recording actions. */
	static readonly recording = <R = never>(handler: Recording | Effect.Effect<Recording, never, R>) =>
		Layer.effectDiscard(
			Effect.gen(function* () {
				const hooks = yield* HostHooks
				hooks.recording = Effect.isEffect(handler) ? yield* handler : handler
			}),
		)
}

export class ModuleBase extends Context.Service<
	ModuleBase,
	{
		readonly configure: (input: unknown) => Effect.Effect<void, never, Services>
		readonly hooks: HostHooks['Service']
	}
>()('companion/ModuleBase') {
	static layer<S extends Form, R>(
		config: ConfigSource<S>,
		main: Layer.Layer<never, never, R | ConfigDependency<S>>,
		state?: SettingsState<S['Type']>,
	) {
		type C = S['Type']
		return Layer.effect(
			this,
			Effect.gen(function* () {
				const status = yield* ModuleStatus
				const badConfig = yield* status.create(Status.BadConfig)
				const ref = state ?? (yield* makeSettingsState<C>())
				const { settings, accept, notify, updated } = yield* makeSettings(config.schema, ref)
				const domains = yield* DomainRegistry.make
				const hooks: HostHooks['Service'] = {}
				yield* Layer.build(main).pipe(
					Effect.provideService(config, settings),
					Effect.provideService(DomainRegistry, domains),
					Effect.provideService(HostHooks, hooks),
					Effect.provideService(ModuleContext, {
						onConfigure: (listener) => settings.onConfigure(listener),
						isConfigured: Effect.map(settings.get, Option.isSome),
						updated,
					}),
				)
				const lock = yield* Semaphore.make(1)
				const configure = Effect.fn('ModuleBase.configure')(function* (input: unknown) {
					yield* accept(input).pipe(
						Effect.matchEffect({
							onFailure: Effect.fn('ModuleBase.reject')(function* ({ message, details }) {
								yield* badConfig.set(message)
								yield* Effect.logWarning(`Invalid settings. ${details}`)
								yield* notify(Option.none())
							}),
							onSuccess: Effect.fn('ModuleBase.apply')(function* (next: C) {
								yield* notify(Option.some(next))
								yield* domains.refreshLabel
								yield* badConfig.clear
								yield* status.ready
							}),
						}),
					)
				}, Semaphore.withPermit(lock))
				return ModuleBase.of({ configure, hooks })
			}),
		)
	}
}
