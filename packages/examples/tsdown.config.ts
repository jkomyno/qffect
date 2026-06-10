import { defineConfig } from 'tsdown'
import { baseConfig } from '../../tsdown.config.base.ts'

export default defineConfig({
  ...baseConfig,
  tsconfig: 'tsconfig.build.json',
  // Preserve the `src/` module structure in `build/` so that `import.meta.url`-relative
  // paths (e.g. the default PDF output directory) resolve identically in source and build.
  unbundle: true,
  attw: {
    enabled: false,
  },
  publint: {
    enabled: false,
  },
})
