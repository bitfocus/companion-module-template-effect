import { Effect } from 'effect'
import { Connection, Domain, Module, type Settings } from './module-api/index.ts'
import { BaseConfig } from './config.ts'
import { counter } from './domains/counter.ts'
import { activity } from './domains/activity.ts'
import { discovery, sources } from './domains/sources.ts'
import { Device } from './device.ts'
import { upgrades } from './upgrades.ts'

export const make = Effect.fn('Example.make')(
	function* (settings: Settings<BaseConfig>) {
		const device = yield* Device
		yield* Domain.mount([sources, counter(settings)])
		const connection = yield* Connection.make({
			whileConnected: Domain.mount([discovery, activity]),
		})
		return {
			configure: (config: BaseConfig) => connection.replace(device.session(config)),
			invalidConfig: connection.stop,
		}
	},
	(setup, settings) => Effect.provideServiceEffect(setup, Device, Device.make(settings)),
)

export default Module.define({ config: BaseConfig, upgrades, make })
