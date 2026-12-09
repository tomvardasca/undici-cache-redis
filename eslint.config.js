'use strict'

module.exports = require('neostandard')({
  files: ['**.js'],
  // The sandbox of a mutation test run
  ignores: ['.stryker-tmp']
})
