// Project conventions that aren't covered by the Effect TypeScript diagnostics.
const key = (node) => node?.value ?? (node?.computed ? undefined : node?.name)
const property = (node) => key(node?.property)
const tagged = (node) => property(node?.expression ?? node) === '_tag'
const positive = (node) => node?.type === 'Literal' && typeof node.value === 'number' && node.value > 0
const timeName =
	/(?:[Tt]imeout|[Ii]nterval|[Dd]elay|[Dd]uration|[Bb]ackoff|[Tt]tl|[Ss]taleTime|_MS|Ms)(?:Ms|Seconds|Minutes)?$/i
const timeLiteral =
	/^\s*\d+(?:\.\d+)?\s+(?:nanos?|micros?|millis?|milliseconds?|seconds?|minutes?|hours?|days?|weeks?)\s*$/i
const functionNode = /^(?:FunctionExpression|FunctionDeclaration|ArrowFunctionExpression)$/

function rule(message, visitor) {
	return {
		meta: { type: 'problem', schema: [] },
		create(context) {
			return visitor(
				(node) => context.report({ node, message }),
				(node) => context.sourceCode.getText(node),
			)
		},
	}
}

export default {
	meta: { name: 'module' },
	rules: {
		'no-manual-tag': rule('Use a tagged schema or an Effect Data constructor.', (report) => ({
			'Property, PropertyDefinition, MethodDefinition'(node) {
				if (key(node.key) === '_tag' && node.parent.type !== 'ObjectPattern') report(node)
			},
			AssignmentExpression(node) {
				if (tagged(node.left)) report(node)
			},
			TSParameterProperty(node) {
				if (key(node.parameter) === '_tag') report(node)
			},
		})),
		'prefer-match': rule('Use Match.tag or a generated guard.', (report) => ({
			SwitchStatement(node) {
				if (tagged(node.discriminant)) report(node.discriminant)
			},
			BinaryExpression(node) {
				if (['===', '!==', '==', '!='].includes(node.operator) && (tagged(node.left) || tagged(node.right)))
					report(node)
			},
		})),
		'branded-id': rule('Declare a branded schema for IDs and decode values through it.', (report, text) => ({
			Property(node) {
				if (
					/^(?:id|.*Id)$/.test(key(node.key)) &&
					/^Schema\.(?:String|Number|Int)\b/.test(text(node.value)) &&
					!text(node.value).includes('brand(')
				)
					report(node)
			},
			'TSAsExpression, TSTypeAssertion'(node) {
				if (/(?:Id|ID)$/.test(text(node.typeAnnotation))) report(node)
			},
		})),
		'prefer-duration': rule(
			'Use Duration constructors and convert units at the platform boundary.',
			(report, text) => ({
				Literal(node) {
					if (typeof node.value === 'string' && timeLiteral.test(node.value)) report(node)
				},
				TemplateLiteral(node) {
					if (timeLiteral.test(node.quasis.map((part) => part.value.raw).join('1'))) report(node)
				},
				VariableDeclarator(node) {
					if (timeName.test(node.id.name) && positive(node.init)) report(node.init)
				},
				Property(node) {
					if (timeName.test(key(node.key)) && positive(node.value)) report(node.value)
				},
				CallExpression(node) {
					const name = text(node.callee)
					const args = node.arguments
					if (
						/^(?:(?:Effect|Schedule|TestClock|Stream|Cache)\.(?:sleep|delay|timeout\w*|exponential|spaced|fixed|adjust|debounce|cachedWithTTL)|setTimeout|setInterval)$/.test(
							name,
						) &&
						args.some(positive)
					)
						report(node)
					if (name === 'Duration.millis' && positive(args[0]) && args[0].value % 1000 === 0) report(node)
					if (/^Config\.(?:number|integer|int|Number|Int)$/.test(name) && timeName.test(args[0]?.value))
						report(node)
				},
			}),
		),
		'prefer-effect-fn': rule('Name reusable Effect generators with Effect.fn.', (report, text) => ({
			'FunctionDeclaration, FunctionExpression, ArrowFunctionExpression'(node) {
				if (node.parent.type === 'CallExpression' || !node.body) return
				const body = node.body.type === 'BlockStatement' ? node.body.body : undefined
				const expr = body
					? body.length === 1 && body[0].type === 'ReturnStatement' && body[0].argument
					: node.body
				if (expr && /^Effect\.gen\s*\(/.test(text(expr))) report(node)
			},
		})),
		'no-throw-in-effect': rule('Use a typed failure in an Effect program.', (report, text) => ({
			ThrowStatement(node) {
				for (let parent = node.parent; parent; parent = parent.parent) {
					if (
						parent.type === 'CallExpression' &&
						/^(?:Effect\.(?:gen|fn|sync|try)|Config\.map)/.test(text(parent.callee))
					) {
						report(node)
						return
					}
				}
			},
		})),
		'validate-config': rule(
			'Validate settings in the schema and handle failures. Use Config.Array for lists.',
			(report, text) => ({
				CallExpression(node) {
					if (!['split', 'die', 'orDie'].includes(property(node.callee))) return
					let owner = node
					while (owner.parent && !functionNode.test(owner.type)) owner = owner.parent
					if (/\bConfig\.|\blayerConfig\b/.test(text(owner))) report(node)
				},
				MemberExpression(node) {
					if (
						property(node) === 'orDie' &&
						node.parent.type === 'CallExpression' &&
						/\bConfig\.|\blayerConfig\b/.test(text(node.parent))
					)
						report(node)
				},
			}),
		),
	},
}
