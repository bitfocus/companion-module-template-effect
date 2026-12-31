import { strict } from '@effect/tsgo/oxlint-presets'
import base from './oxlint.config.mts'

const errors = (...names: string[]) => Object.fromEntries(names.map((name) => [`effecttsgo/${name}`, 'error']))

export default {
	extends: [base, strict],
	plugins: [...base.plugins, 'effecttsgo'],
	jsPlugins: base.jsPlugins,
	options: base.options,
	rules: {
		...errors(
			'crypto-random-uuid-in-effect',
			'global-date-in-effect',
			'global-random-in-effect',
			'global-timers',
			'global-timers-in-effect',
			'new-promise',
			'unsafe-effect-type-assertion',
		),
	},
	overrides: [
		{
			files: ['src/**/*.ts'],
			rules: {
				'module/prefer-effect-fn': 'error',
				'module/no-throw-in-effect': 'error',
				'module/validate-config': 'error',
				...errors(
					'any-unknown-in-error-context',
					'async-function',
					'crypto-random-uuid',
					'extends-native-error',
					'global-console',
					'global-console-in-effect',
					'global-date',
					'global-fetch',
					'global-fetch-in-effect',
					'global-random',
					'instance-of-schema',
					'missing-effect-service-dependency',
					'node-builtin-import',
					'prefer-schema-over-json',
					'prefer-schema-tagged-error',
					'process-env',
					'process-env-in-effect',
					'schema-sync',
					'service-not-as-class',
					'strict-effect-provide',
				),
				'no-restricted-properties': [
					'error',
					{ object: 'JSON', property: 'parse' },
					{ object: 'JSON', property: 'stringify' },
					{ object: 'Reflect', property: 'get' },
				],
			},
		},
		{
			// Effect 4 marks its platform sockets unstable. Keep that dependency inside the adapter.
			files: ['src/module-api/connection.ts', 'src/module-api/instance.ts', 'test/connection.test.ts'],
			rules: { 'effecttsgo/unstable-api-usage': 'off' },
		},
		{
			files: ['src/**/*.ts'],
			excludeFiles: ['src/module-api/**'],
			rules: {
				'no-restricted-imports': [
					'error',
					{
						patterns: [
							{
								group: [
									'./**/*.js',
									'../**/*.js',
									'lodash',
									'lodash/*',
									'lodash.*',
									'lodash-es',
									'lodash-es/*',
								],
							},
							{
								group: ['@companion-module/*', '**/module-api/*', '!**/module-api/index.ts'],
								message: 'Use the public Effect API in module-api/index.ts.',
							},
						],
					},
				],
				'no-restricted-properties': [
					'error',
					...['runSync', 'runPromise', 'runFork', 'runPromiseExit', 'runSyncExit', 'runCallback'].map(
						(property) => ({ object: 'Effect', property }),
					),
					{ object: 'JSON', property: 'parse' },
					{ object: 'JSON', property: 'stringify' },
					{ object: 'Reflect', property: 'get' },
				],
			},
		},
	],
}
