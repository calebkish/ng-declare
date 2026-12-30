import { defineConfig } from 'vitest/config';

export default defineConfig({
  // Angular decorators such as @Component use the legacy TypeScript semantics.
  oxc: { decorator: { legacy: true } },
  test: {
    environment: 'jsdom',
    include: ['src/**/*.spec.ts'],
    setupFiles: ['./vitest.setup.ts'],
    restoreMocks: true,
  },
});
