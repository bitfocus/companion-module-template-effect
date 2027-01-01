import { toCompanion } from '../../../src/module-api/index.ts'
import definition from './main.ts'

const app = toCompanion(definition)
export const UpgradeScripts = app.UpgradeScripts
export default app.Instance
