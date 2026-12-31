import { Effect } from 'effect'
import { Connection, Domain, Module } from './module-api/index.ts'
import { ConfigValues } from './config.ts'
import { counter } from './domains/counter.ts'
import { activity } from './domains/activity.ts'
import { discovery, saveInventory, sources } from './domains/sources.ts'
import { Device } from './device.ts'
import { upgrades } from './upgrades.ts'

export const make = Effect.all(
	[
		// Always available, so buttons can be edited while the device is offline.
		Domain.mount([counter, sources, discovery]),
		Connection.webSocket({
			client: Device,
			connectTo: ConfigValues.select(({ url }) => url),
			// Belongs to one connection. Starts again on each reconnect.
			whileConnected: Effect.andThen(saveInventory, Domain.mount([activity])),
		}),
	],
	{ discard: true },
).pipe(Device.provide)

export default Module.define({ config: ConfigValues, upgrades, make })
