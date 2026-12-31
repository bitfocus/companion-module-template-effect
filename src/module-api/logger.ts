import type { InstanceBase } from '@companion-module/base'
import { Inspectable, Layer, Logger, type LogLevel, References } from 'effect'

const levels = {
	All: 'debug',
	Trace: 'debug',
	Debug: 'debug',
	Info: 'info',
	Warn: 'warn',
	Error: 'error',
	Fatal: 'error',
	None: 'debug',
} satisfies Record<LogLevel.LogLevel, Parameters<InstanceBase['log']>[0]>

export function companionLogger(host: Pick<InstanceBase, 'log'>) {
	const logger = Logger.make<unknown, void>((options) => {
		if (options.logLevel === 'None') {
			return
		}
		const { message, annotations, spans, cause } = Logger.formatStructured.log(options)
		const parts = [Inspectable.toStringUnknown(message, 0)]
		for (const [key, value] of Object.entries(annotations)) {
			parts.push(`${key}=${Inspectable.toStringUnknown(value, 0)}`)
		}
		for (const [key, elapsed] of Object.entries(spans)) {
			parts.push(`${key}=${elapsed}ms`)
		}
		if (cause) {
			parts.push(cause)
		}
		host.log(levels[options.logLevel], parts.join(' '))
	})
	return Layer.merge(Logger.layer([logger]), Layer.succeed(References.MinimumLogLevel, 'Trace'))
}
