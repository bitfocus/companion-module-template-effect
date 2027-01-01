import { Effect } from 'effect'
import { Domain, Module, Session } from '../../../src/module-api/index.ts'
import { ConfigValues } from './config.ts'
import { controls } from './domains/controls.ts'
import { Selection } from './domains/selection.ts'
import { sync } from './domains/sync.ts'
import { Hub } from './hub/state.ts'
import { Videohub } from './hub/session.ts'

export const make = Effect.all(
	[
		// Stays while the hub is offline, with the ports it had last time.
		Domain.mount([controls]),
		Session.supervise({ rpc: Videohub, domains: [sync] }),
	],
	{ discard: true },
).pipe(Effect.provideServiceEffect(Hub, Hub.make), Effect.provideServiceEffect(Selection, Selection.make))

export default Module.define({ config: ConfigValues, make })
