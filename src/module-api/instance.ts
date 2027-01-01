import type { Socket } from 'effect/socket'
import { InstanceBase, type InstanceBaseOptions, type JsonObject } from '@companion-module/base'
import { Effect, Layer, ManagedRuntime, Predicate, type Scope, SubscriptionRef } from 'effect'
import { webSocketConstructor } from './connection.ts'
import { type DomainServices, type Mountable, mount } from './domain.ts'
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
import { HostHooks, ModuleBase } from './module-base.ts'
import { toUpgradeScript, type Upgrade } from './upgrades.ts'

// What a module can use without providing it.
export type Runtime = Exclude<DomainServices, Scope.Scope> | DomainRegistry | HostHooks | Socket.WebSocketConstructor
type Base<S extends Form> = Runtime | ConfigDependency<S>

interface Options<S extends Form> {
	readonly config: ConfigSource<S>
	readonly upgrades?: readonly Upgrade[]
	readonly options?: Partial<InstanceBaseOptions>
	// When variables are sent, for domains that do not choose themselves. Defaults to at most every 50 ms.
	readonly send?: SendStrategy
}
/** A module that is ready to run. */
export interface ModuleDefinition<S extends Form> extends Options<S> {
	readonly main: Layer.Layer<never, never, Base<S>>
}

interface Parts<S extends Form, Services> {
	/** Live as long as the module. They are listed in this order. */
	readonly domains?: readonly Mountable<Base<S> | NoInfer<Services>>[]
	/** The services that the domains share. Tests can replace them. */
	readonly layer: Layer.Layer<Services, never, Base<S>>
}

/** Describes a module. */
function make<S extends Form, Services>(module: Options<S> & Parts<S, Services>): ModuleDefinition<S>
function make<S extends Form>(module: Options<S> & Omit<Parts<S, never>, 'layer'>): ModuleDefinition<S>
function make<S extends Form, Services>({
	domains = [],
	layer,
	...options
}: Options<S> & Partial<Parts<S, Services>>): Options<S> & {
	readonly main: Layer.Layer<never, never, Base<S> | Services>
} {
	const main = Layer.effectDiscard(mount<Base<S> | Services>(domains))
	return { ...options, main: layer ? Layer.provide(main, layer) : main }
}

export const Module = {
	configValues,
	currentConfig,
	make,
	http: HostHooks.http,
	recording: HostHooks.recording,
}

export function toCompanion<S extends Form>(spec: ModuleDefinition<S>) {
	const { config } = spec
	const main = spec.send ? spec.main.pipe(Layer.provide(Layer.succeed(DefaultSend, spec.send))) : spec.main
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
				ModuleBase.layer(config, main, this.#settings).pipe(
					Layer.provide(webSocketConstructor),
					Layer.provideMerge(this.#api),
				),
			)

		override handleHttpRequest: InstanceBase['handleHttpRequest']
		override handleStartStopRecordActions: InstanceBase['handleStartStopRecordActions']

		init(config: JsonObject, _isFirstInit = false, secrets?: JsonObject) {
			return this.#runtime.runPromise(
				ModuleBase.use(({ hooks: { http, recording }, configure }) => {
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
