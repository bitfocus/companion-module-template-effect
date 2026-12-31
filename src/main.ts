import { Effect } from 'effect'
import { Connection, Domain, Module } from './module-api/index.ts'
import { ConfigValues } from './config.ts'
import { counter } from './domains/counter.ts'
import { activity } from './domains/activity.ts'
import { discovery, sources } from './domains/sources.ts'
import { Device } from './device.ts'
import { upgrades } from './upgrades.ts'

export const make = Effect.gen(function* () {
	const settings = yield* ConfigValues
	const device = yield* Device

	yield* Domain.mount([sources, counter])

	yield* Connection.webSocket({
		client: device,
		url: settings.select(({ url }) => url),
		whileConnected: Domain.mount([discovery, activity]),
	})
}).pipe(Effect.provideServiceEffect(Device, Device.make))

export default Module.define({ config: ConfigValues, upgrades, make })
