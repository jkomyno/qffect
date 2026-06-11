import { defineConfig } from 'tsdown'
import { baseConfig } from '../../tsdown.config.base.ts'

export default defineConfig({
  ...baseConfig,
  entry: ['src/index.ts', 'src/memory.ts', 'src/postgres.ts'],
  tsconfig: 'tsconfig.build.json',
  attw: {
    ...baseConfig.attw,
    entrypoints: ['.', './memory', './postgres'],
  },
})
