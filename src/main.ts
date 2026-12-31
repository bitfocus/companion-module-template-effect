import { Effect } from 'effect'
import { Domain, Module, Session } from './module-api/index.ts'
import { ConfigValues } from './config.ts'
import { counter } from './domains/counter.ts'
import { activity } from './domains/activity.ts'
import { discovery, saveInventory, sources } from './domains/sources.ts'
import { RemoteSession } from './remote-session.ts'
import { upgrades } from './upgrades.ts'

export const make = Effect.all(
	[
		// Always available, so buttons can be edited while the remote is offline.
		Domain.mount([counter, sources, discovery]),
		// Starts with each session, and stops when it ends.
		Session.supervise({ rpc: RemoteSession, domains: [saveInventory, activity] }),
	],
	{ discard: true },
)

export default Module.define({ config: ConfigValues, upgrades, make })
