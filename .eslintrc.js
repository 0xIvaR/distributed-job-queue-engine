module.exports = {
  env: { node: true, es2022: true, jest: true, browser: true },
  extends: 'eslint:recommended',
  parserOptions: { ecmaVersion: 2022 },
  rules: {
    semi: ['error', 'always'],
    quotes: ['error', 'single']
  }
};