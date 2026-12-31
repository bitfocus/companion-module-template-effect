import type { InstanceBase } from '@companion-module/base'
import { Effect, Layer, Stream } from 'effect'
import { DomainRegistry } from '../src/module-api/domain-registry.ts'
import ModuleInstance from '../src/entrypoint.ts'
import { ModuleApi, ActionContext, type Selection, type Settings } from '../src/module-api/index.ts'
import type { Device } from '../src/device.ts'

// Isolated domain tests run without ModuleBase. Match its instance scope.
export const withDomains = Effect.provideServiceEffect(DomainRegistry, DomainRegistry.make)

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
		updated: Stream.never,
	})
	return { ...view(config), select: (selector) => view(selector(config)), update: () => Effect.void }
}

export const testDevice = (overrides: Partial<Device['Service']> = {}): Device['Service'] => ({
	receive: () => Stream.never,
	send: () => Effect.void,
	request: () => Effect.never,
	session: ({ key }) => ({ key, open: Effect.never }),
	...overrides,
})
