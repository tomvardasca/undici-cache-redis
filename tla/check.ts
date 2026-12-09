// Checks every model in this directory with tla-checker (`tla`).
//
// A model must pass with no mistake switched on. With a mistake switched on
// it must break the property named here, which shows that the property can
// fail and that the model reaches the states where it matters.
import { execFile } from 'node:child_process'
import { availableParallelism } from 'node:os'

const tla = process.env.TLA ?? 'tla'

// The spec, the options, and the property that must be violated (none: the model must pass)
type Check = [spec: string, options: string, violated?: string]

const bug = (name: string) => `-c Bug="${name}"`
const twoLookups = '-c Lookups={1,2} -c Requests={1} -c MaxKnown=2'
const liveness = '--config Tracking.live.cfg --check-liveness'

const checks: Check[] = [
  ['Versions', ''],
  ['Versions', bug('resetKeepsVersions'), 'VersionChanges'],
  ['Versions', bug('mapKeepsGrowing'), 'MapIsBounded'],

  ['Tags', ''],
  ['Tags', '-c Cluster=TRUE -c Writers={"w1"} -c MaxTime=2'],
  ['Tags', '-c Cluster=TRUE -c Tags={"t1"} -c MaxTime=2'],
  ['Tags', `-c Cluster=TRUE ${bug('entryBeforeTags')}`, 'TagCoversEntry'],
  ['Tags', `-c Cluster=TRUE ${bug('tagExpiryShrinks')}`, 'TagCoversEntry'],
  ['Tags', `-c Cluster=TRUE ${bug('purgeRemovesTagFields')}`, 'TagCoversEntry'],
  ['Tags', '-c AllKeysEviction=TRUE', 'TagCoversEntry'],
  ['Tags', '--config Tags.purge.cfg', 'PurgeComplete'],

  ['Tracking', '-c MaxWrites=3 -c MaxKills=2 -c MaxCmds=3'],
  ['Tracking', liveness],
  ['Tracking', bug('keepsOwnWrite'), 'ReadYourWrites'],
  ['Tracking', bug('remembersStaleLookup'), 'Coherent'],
  ['Tracking', bug('trustsCancelledSetup'), 'ReadyMeansTracking'],
  ['Tracking', bug('disableKeepsMemory'), 'CacheOnlyWhenReady'],
  ['Tracking', bug('keepsCacheOnMainClose'), 'ReadyMeansTracking'],
  ['Tracking', bug('keepsCacheOnSubClose'), 'ReadyMeansTracking'],
  ['Tracking', bug('resendsSubscribe'), 'ReadyMeansTracking'],
  ['Tracking', bug('sendsAfterQuit'), 'NothingAfterQuit'],
  ['Tracking', `${liveness} ${bug('forgetsRedirectOnReconnect')}`, 'Recovers'],

  ['Lookup', ''],
  ['Lookup', '-c MaxKnown=2'],
  ['Lookup', twoLookups],
  ['Lookup', '-c Lookups={1,2} -c Requests={1}'],
  ['Lookup', bug('expiredWriteResetsNames'), 'NamesComplete'],
  ['Lookup', bug('remembersLessSpecific'), 'MemoryIsRight'],
  ['Lookup', bug('neverForgetsNames'), 'KnownIsBounded'],
  ['Lookup', `${twoLookups} ${bug('sharesKnownNames')}`, 'LookupsAreRight']
]

// The last line of the output is the result. A run that stopped at a limit
// reports the limit as its status, so it never counts as a pass.
function run ([spec, options, violated]: Check): Promise<boolean> {
  const args = [`${spec}.tla`, '--json', ...options.split(' ').filter(Boolean)]
  return new Promise(resolve => {
    execFile(tla, args, { cwd: import.meta.dirname, maxBuffer: 2 ** 28 }, (error, stdout, stderr) => {
      let result
      try {
        result = JSON.parse(stdout.trimEnd().split('\n').pop()!)
      } catch {
        result = { status: (error?.message ?? stderr).trim() }
      }
      const found = result.invariant_name ?? result.property ?? result.status
      const wanted = violated ?? 'ok'
      const states = result.stats ? `, ${result.stats.states_explored} states` : ''
      console.log(`${found === wanted ? 'ok  ' : 'FAIL'} ${spec} ${options}: ${found}${states}`)
      if (found !== wanted) console.log(`     expected ${wanted}`)
      resolve(found === wanted)
    })
  })
}

const queue = checks.values()
const results: boolean[] = []
await Promise.all(Array.from({ length: availableParallelism() }, async () => {
  for (const check of queue) results.push(await run(check))
}))

const failed = results.filter(ok => !ok).length
console.log(`${results.length - failed} of ${results.length} checks are as expected`)
process.exitCode = failed ? 1 : 0
