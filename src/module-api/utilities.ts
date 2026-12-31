import {
	combineRgb,
	splitRgb,
	splitHex,
	splitHsl,
	splitHsv,
	parseEscapeCharacters,
	substituteEscapeCharacters,
} from '@companion-module/base'
import { Effect } from 'effect'

function lift<A extends readonly unknown[], B>(fn: (...args: A) => B) {
	return (...args: A) => Effect.sync(() => fn(...args))
}

export const Color = {
	combineRgb: lift(combineRgb),
	splitRgb: lift(splitRgb),
	splitHex: lift(splitHex),
	splitHsl: lift(splitHsl),
	splitHsv: lift(splitHsv),
}

export const Escape = {
	parse: lift(parseEscapeCharacters),
	substitute: lift(substituteEscapeCharacters),
}
