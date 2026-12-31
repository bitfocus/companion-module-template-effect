import definition from '../main.ts'
import { toCompanion } from './instance.ts'

const app = toCompanion(definition)
export const UpgradeScripts = app.UpgradeScripts
export default app.Instance
