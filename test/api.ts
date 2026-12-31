import type { InstanceBase } from '@companion-module/base'
import { Effect, Layer } from 'effect'
import { DomainRegistry } from '../src/module-api/domain-registry.ts'
import ModuleInstance from '../src/module-api/entrypoint.ts'
import { ModuleApi, ActionContext } from '../src/module-api/index.ts'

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
