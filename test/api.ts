import type { InstanceBase } from '@companion-module/base'
import { Effect, Layer, Schema, Stream } from 'effect'
import { type Mountable, mount } from '../src/module-api/domain.ts'
import { DomainRegistry } from '../src/module-api/domain-registry.ts'
import ModuleInstance from '../src/entrypoint.ts'
import { ModuleApi, ActionContext, type Selection, type Settings } from '../src/module-api/index.ts'
import { ModuleContext } from '../src/module-api/module-context.ts'
import type { RemoteSession } from '../src/remote-session.ts'

// Isolated domain tests run without ModuleBase. Match its instance scope.
export const withDomains = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
	effect.pipe(
		Effect.provideServiceEffect(DomainRegistry, DomainRegistry.make),
		Effect.provideService(ModuleContext, testModule()),
	)

// Keep the real schema codecs and override only the host operations under test.
export function testApi(
	overrides: Partial<ModuleApi['Service']> = {},
	host: Partial<
		Pick<InstanceBase, 'setVariableDefinitions' | 'setVariableValues' | 'saveConfig' | 'updateStatus'>
	> = {},
) {
	const live = Layer.unwrap(
		Effect.acquireRelease(
			Effect.sync(
				() =>
					new ModuleInstance({
						_isInstanceContext: true,
						id: 'test',
						label: 'demo',
						saveConfig() {},
						updateStatus() {},
						...host,
					}),
			),
			(instance) => Effect.promise(() => instance.destroy()),
		).pipe(
			Effect.map((instance) =>
				ModuleApi.layer(instance, () => Promise.reject(new Error('Unexpected host callback'))),
			),
		),
	)
	return Layer.effect(
		ModuleApi,
		ModuleApi.use((api) =>
			Effect.succeed(
				ModuleApi.of({
					...api,
					log: () => Effect.void,
					checkFeedbacks: () => Effect.void,
					checkFeedbacksById: () => Effect.void,
					...overrides,
				}),
			),
		),
	).pipe(
		Layer.provideMerge(live),
		Layer.merge(Layer.succeed(ActionContext, { setCustomVariableValue: () => Effect.void })),
	)
}

// Settings that never change, for testing a domain on its own.
export function testSettings<C>(config: C): Settings<C> {
	const view = <A>(value: A): Selection<A> => ({
		onConfigure: () => Effect.void,
		get: Effect.succeedSome(value),
		changes: Stream.make(value),
	})
	return { ...view(config), select: (selector) => view(selector(config)), update: () => Effect.void }
}

// Domains by themselves, for tests that put a module together in their own way.
export const mounted = <R = never>(...domains: readonly Mountable<R>[]) => Layer.effectDiscard(mount(domains))

// A module that never changes its settings, for domains that use a session only now and then.
export const testModule = (): ModuleContext['Service'] => ({
	isConfigured: Effect.succeed(true),
	onConfigure: () => Effect.void,
	updated: Stream.never,
})

// A session that has already received these messages.
export const testSession = (
	messages: readonly unknown[] = [],
	overrides: Partial<RemoteSession['Service']> = {},
): RemoteSession['Service'] => ({
	address: 'ws://test',
	login: undefined,
	receive: (schema) => Stream.fromIterable(messages).pipe(Stream.filter(Schema.is(schema))),
	send: () => Effect.void,
	request: () => Effect.never,
	...overrides,
})
