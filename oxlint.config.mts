import { fileURLToPath } from 'node:url'
import { defineConfig } from 'oxlint'

export default defineConfig({
	plugins: ['typescript', 'eslint', 'unicorn', 'oxc'],
	jsPlugins: [fileURLToPath(new URL('./tooling/effect-rules.mjs', import.meta.url))],
	options: { typeAware: true, typeCheck: true },
	ignorePatterns: ['dist/**', 'pkg/**'],
	rules: {
		'module/no-manual-tag': 'error',
		'module/prefer-match': 'error',
		'module/branded-id': 'error',
		'module/prefer-duration': 'error',
		'typescript/no-inferrable-types': 'error',
		'typescript/prefer-enum-initializers': 'error',
		'no-const-assign': 'error',
		'no-unreachable': 'error',
		'no-unsafe-optional-chaining': 'error',
		'no-restricted-globals': ['error', 'fetch'],
		'no-restricted-imports': [
			'error',
			{ patterns: ['./**/*.js', '../**/*.js', 'lodash', 'lodash/*', 'lodash.*', 'lodash-es', 'lodash-es/*'] },
		],
		curly: ['error', 'all'],
		'default-param-last': 'error',
		'typescript/no-explicit-any': 'error',
		'typescript/no-unsafe-type-assertion': 'error',
		'typescript/no-floating-promises': 'error',
		'typescript/switch-exhaustiveness-check': 'error',
	},
})
