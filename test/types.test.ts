import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect } from 'effect'
import { ConfigValues } from '../src/config.ts'
import { Device } from '../src/device.ts'
import { counter } from '../src/domains/counter.ts'
import { saveInventory } from '../src/domains/sources.ts'
import { make } from '../src/main.ts'
import { Connection, Domain, type CurrentConnection } from '../src/module-api/index.ts'
import type { Runtime } from '../src/module-api/instance.ts'

type Missing<T> = Exclude<Effect.Services<T>, Runtime | (typeof ConfigValues)['Identifier']>
type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false

// `yarn check:types` fails here if a forgotten service or misplaced session work is no longer noticed.
await test('the types name every service a module forgot to provide', () => {
	const incomplete = Effect.all(
		[
			Domain.mount([counter]),
			saveInventory,
			Connection.webSocket({ client: Device, connectTo: ConfigValues.select(({ url }) => url) }),
		],
		{ discard: true },
	)
	const provided = incomplete.pipe(Device.provide)
	const checks: [
		Same<Missing<typeof incomplete>, Device | CurrentConnection>,
		Same<Missing<typeof provided>, CurrentConnection>,
		Same<Missing<typeof make>, never>,
	] = [true, true, true]
	assert.ok(checks.every(Boolean))
})
