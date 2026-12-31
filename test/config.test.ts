import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Effect, Option } from 'effect'
import { BaseConfig } from '../src/config.ts'
import { ModuleApi } from '../src/module-api/index.ts'
import { configFields } from '../src/module-api/fields.ts'
import { testApi } from './api.ts'

await test('the example WebSocket field retains its text editor and round-trips local and remote settings', async () => {
	const program = Effect.gen(function* () {
		const config = yield* BaseConfig
		const { json } = yield* ModuleApi
		const field = configFields(config).find(({ id }) => id === 'url')
		assert.ok(field?.type === 'textinput')
		assert.equal(field.default, '')
		assert.equal(field.width, 12)
		const decode = json.decode(config)
		const encode = json.object(config)
		assert.ok(Option.isNone((yield* decode({})).url))
		for (const url of ['', 'ws://host', 'wss://host:8443/path?input=2']) {
			const settings = yield* decode({ url })
			assert.deepEqual(settings.url, url === '' ? Option.none() : Option.some(url))
			assert.equal((yield* encode(settings)).url, url)
		}
		for (const url of ['http://host', 'ws://user:password@host', 'wss://host/#', 'bad']) {
			assert.ok(yield* Effect.isFailure(decode({ url })))
		}
	})
	await Effect.runPromise(program.pipe(Effect.provide(testApi())))
})
