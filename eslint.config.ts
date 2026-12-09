import neostandard from 'neostandard'

export default neostandard({
  ts: true,
  // The sandbox of a mutation test run, and the build
  ignores: ['.stryker-tmp', 'dist']
})
