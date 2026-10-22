import eslint from '@eslint/js';
import reactHooks from 'eslint-plugin-react-hooks';
import globals from 'globals';
import tseslint from 'typescript-eslint';

export default tseslint.config(
  {
    ignores: [
      '**/dist/**',
      '**/dist-server/**',
      '**/node_modules/**',
      'encoder/rust/target/**',
      'targeter-ui/wasm/**/pkg/**',
      'targeter-ui/wasm/**/pkg-node/**',
    ],
  },
  eslint.configs.recommended,
  ...tseslint.configs.recommended,
  {
    files: ['targeter-ui/src/client/**/*.{ts,tsx}'],
    languageOptions: { globals: globals.browser },
    plugins: {
      'react-hooks': reactHooks,
    },
    rules: {
      ...reactHooks.configs.recommended.rules,
    },
  },
  {
    files: [
      'api/**/*.ts',
      'encoder/node/**/*.ts',
      'targeter-ui/src/server/**/*.ts',
      'targeter-ui/test/**/*.ts',
      'targeter-ui/vite.config.ts',
      'targeter-ui/research-serve.ts',
      'targeter-ui/e2e/**/*.ts',
      'targeter-ui/scripts/**/*.mjs',
    ],
    languageOptions: { globals: globals.node },
  },
  {
    files: ['**/*.{ts,tsx}'],
    rules: {
      '@typescript-eslint/no-explicit-any': 'off',
    },
  },
);
