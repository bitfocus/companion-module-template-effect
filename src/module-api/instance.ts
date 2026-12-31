import type { Socket } from 'effect/socket'
import { InstanceBase, type InstanceBaseOptions, type JsonObject } from '@companion-module/base'
import { Effect, Layer, ManagedRuntime, Predicate, SubscriptionRef } from 'effect'
import { webSocketConstructor } from './connection.ts'
import type { DomainServices } from './domain.ts'
import type { DomainRegistry } from './domain-registry.ts'
import { configFields, type Form } from './fields.ts'
import type { ModuleStatus } from './module-status.ts'
import { ModuleApi, type Run } from './module-api.ts'
import {
	configValues,
	currentConfig,
	generateConfig,
	makeSettingsState,
	type ConfigSource,
	type ConfigDependency,
} from './settings.ts'
import { DefaultSend, type SendStrategy } from './send.ts'
import { ModuleBase, type Make } from './module-base.ts'
import { toUpgradeScript, type Upgrade } from './upgrades.ts'

export type Runtime = DomainServices | DomainRegistry | Socket.WebSocketConstructor
type Definition<S extends Form, R> = {
	readonly config: ConfigSource<S>
	readonly make: Make<R | ConfigDependency<S>>
	readonly upgrades?: readonly Upgrade[]
	readonly options?: Partial<InstanceBaseOptions>
	// When variables are sent, for domains that do not choose themselves. Defaults to at most every 50 ms.
	readonly send?: SendStrategy
}

export const Module = {
	configValues,
	currentConfig,
	define<S extends Form, R extends Runtime>(spec: Definition<S, R>): Definition<S, R> {
		return spec
	},
}

export function toCompanion<S extends Form>(spec: Definition<S, Runtime>) {
	const { config } = spec
	const make = spec.send ? spec.make.pipe(Effect.provideService(DefaultSend, spec.send)) : spec.make
	class Instance extends InstanceBase {
		constructor(internal: unknown) {
			super(internal)
			Object.assign(this.instanceOptions, spec.options)
		}
		readonly #settings = Effect.runSync(makeSettingsState<S['Type']>())
		readonly #run: Run = (program, signal) =>
			this.#runtime.runPromise(signal?.aborted ? Effect.interrupt : Effect.scoped(program), { signal })
		readonly #api = ModuleApi.layer(this, this.#run)
		readonly #runtime: ManagedRuntime.ManagedRuntime<ModuleApi | ModuleStatus | ModuleBase, never> =
			ManagedRuntime.make(
				ModuleBase.layer(config, make, this.#settings).pipe(
					Layer.provide(webSocketConstructor),
					Layer.provideMerge(this.#api),
				),
			)

		override handleHttpRequest: InstanceBase['handleHttpRequest']
		override handleStartStopRecordActions: InstanceBase['handleStartStopRecordActions']

		init(config: JsonObject, _isFirstInit = false, secrets?: JsonObject) {
			return this.#runtime.runPromise(
				ModuleBase.use(({ http, recording, configure }) => {
					this.handleHttpRequest = http && ((request) => this.#run(Effect.suspend(() => http(request))))
					this.handleStartStopRecordActions =
						recording &&
						((active) => {
							this.#runtime.runFork(
								Effect.suspend(() => recording(active)).pipe(
									Effect.scoped,
									Effect.catchCause((cause) => Effect.logError('The recording hook failed.', cause)),
								),
							)
						})
					return configure({ ...config, ...secrets })
				}),
			)
		}
		configUpdated(config: JsonObject, secrets?: JsonObject) {
			return this.#runtime.runPromise(ModuleBase.use((base) => base.configure({ ...config, ...secrets })))
		}
		getConfigFields() {
			return SubscriptionRef.get(this.#settings).pipe(
				Effect.flatMap(({ lastValid }) => generateConfig(config.schema, lastValid)),
				Effect.map(configFields),
				Effect.provide(this.#api),
				Effect.runSync,
			)
		}
		// Closing scopes clear their reports. A module that is shutting down must not look healthy.
		override updateStatus(...report: Parameters<InstanceBase['updateStatus']>) {
			if (!Predicate.isTagged(this.#runtime.scope.state, 'Closed')) {
				super.updateStatus(...report)
			}
		}
		destroy() {
			return this.#runtime.dispose()
		}
	}
	return { Instance, UpgradeScripts: (spec.upgrades ?? []).map(toUpgradeScript) }
}
