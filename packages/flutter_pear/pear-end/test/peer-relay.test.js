// Generic third-peer relay RPC surface. The relay itself is payload-agnostic:
// it hosts a blind relay on reachable topic peers and never inspects app bytes.
//
// RUNBOOK -- from packages/flutter_pear/pear-end/:
//   node --test test/peer-relay.test.js
'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const NodeModule = require('node:module')
const fs = require('node:fs')
const fsPromises = require('node:fs/promises')
const os = require('node:os')
const path = require('node:path')
const { EventEmitter } = require('node:events')

const Hyperswarm = require('hyperswarm')
const DHT = require('hyperdht')
const createTestnet = require('hyperdht/testnet')
const { randomBytes } = require('node:crypto')
const { Method, EventName, FrameType } = require('../schema')

const INDEX_PATH = require.resolve('../index.js')
const OWNER_SERVER_KEY = '7d040c713b507b86738ce0968f56e879d1d40407976148ae1877fd2f16cfedd5'

let currentBootstrap = null
const swarmInstances = []
class TestnetHyperswarm extends Hyperswarm {
  constructor (opts = {}) {
    super({ ...opts, bootstrap: currentBootstrap })
    swarmInstances.push(this)
  }
}
require.cache[require.resolve('hyperswarm')].exports = TestnetHyperswarm

function stubBareRuntimeDepsForNode () {
  const fromDir = path.dirname(INDEX_PATH)
  const fsStub = { ...fs, ...fsPromises }
  for (const [specifier, stub] of [['bare-fs', fsStub], ['bare-path', path]]) {
    const resolved = require.resolve(specifier, { paths: [fromDir] })
    if (require.cache[resolved]) continue
    const fakeModule = new NodeModule(resolved, null)
    fakeModule.exports = stub
    fakeModule.loaded = true
    require.cache[resolved] = fakeModule
  }
}
stubBareRuntimeDepsForNode()

const tmpDirs = []
let testnet
test.before(async () => {
  testnet = await createTestnet(3)
  currentBootstrap = testnet.bootstrap
})
test.after(async () => {
  await Promise.all(swarmInstances.map((s) => s.destroy().catch(() => {})))
  await testnet.destroy()
  for (const dir of tmpDirs) fs.rmSync(dir, { recursive: true, force: true })
})

function bootWorklet () {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pear-end-peer-relay-test-'))
  tmpDirs.push(dir)
  const ipc = new EventEmitter()
  const writeListeners = new Set()
  ipc.write = (buf) => { for (const listener of writeListeners) listener(buf) }
  global.BareKit = { IPC: ipc }
  global.Bare = {
    argv: [dir],
    on: () => {},
    exit: (code) => { throw new Error('Bare.exit(' + code + ') called during test') }
  }
  const before = swarmInstances.length
  delete require.cache[INDEX_PATH]
  require(INDEX_PATH)
  const swarm = swarmInstances[before]

  const events = []
  function parse (buf) {
    if (buf.length < 5 || buf[4] !== FrameType.JSON) return null
    const len = buf.readUInt32BE(0)
    try {
      return JSON.parse(buf.subarray(5, 4 + len).toString())
    } catch {
      return null
    }
  }
  writeListeners.add((buf) => {
    const msg = parse(buf)
    if (msg && msg.ev) events.push(msg)
  })

  let nextId = 1
  function call (method, params) {
    const id = nextId++
    const response = new Promise((resolve) => {
      const onWrite = (buf) => {
        const msg = parse(buf)
        if (!msg || msg.id !== id) return
        writeListeners.delete(onWrite)
        resolve(msg)
      }
      writeListeners.add(onWrite)
    })
    const frame = Buffer.concat([
      Buffer.from([FrameType.JSON]),
      Buffer.from(JSON.stringify({ id, m: method, p: params }))
    ])
    const prefix = Buffer.alloc(4)
    prefix.writeUInt32BE(frame.length, 0)
    ipc.emit('data', Buffer.concat([prefix, frame]))
    return response
  }
  return { swarm, call, events }
}

function pinFirewalled (swarm, value) {
  let pinned = value
  // dht-rpc keeps the same flag on its io object; pin both so the network
  // check cannot quietly flip it back while the test is running.
  Object.defineProperty(swarm.dht, 'firewalled', {
    get: () => pinned,
    set: () => {},
    configurable: true
  })
  if (swarm.dht.io) swarm.dht.io.firewalled = value
}

async function waitForRelayStatus (worklet, predicate, label) {
  const deadline = Date.now() + 15000
  let last = null
  while (Date.now() < deadline) {
    const res = await worklet.call(Method.PEER_RELAY_STATUS)
    last = res.ok
    if (last && predicate(last)) return last
    await new Promise((resolve) => setTimeout(resolve, 100))
  }
  assert.fail('timed out waiting for relay status (' + label + '): ' + JSON.stringify(last))
}

// The same shape as relay-key.test.js's relayedEcho: the server refuses hole
// punching and local shortcuts and forces its relay policy, so the connection
// can only complete if the policy names a reachable blind relay.
async function relayedEcho (a, b) {
  const server = a.swarm.dht.createServer(
    { holepunch: false, shareLocalAddress: false, relayThrough: () => a.swarm.relayThrough(true, a.swarm) },
    (socket) => socket.on('error', () => {}).on('data', (data) => socket.write(data))
  )
  await server.listen(DHT.keyPair())
  const socket = b.swarm.dht.connect(server.publicKey, {
    localConnection: false,
    fastOpen: false
  })
  try {
    return await new Promise((resolve) => {
      socket.once('open', () => socket.write(Buffer.from('ping')))
      socket.once('data', (data) => resolve(data.toString()))
      socket.once('error', (err) => resolve('error ' + (err.code || err.message)))
    })
  } finally {
    socket.destroy()
    await server.close()
  }
}

test('peerRelay.set follows the generic relay contract and emits status', async () => {
  const { swarm, call, events } = bootWorklet()
  pinFirewalled(swarm, true)

  const res = await call(Method.PEER_RELAY_SET, { enabled: true, hostWhenReachable: true })
  assert.equal(res.err, undefined)
  assert.equal(res.ok.enabled, true)
  assert.equal(res.ok.firewalled, true)
  assert.equal(res.ok.hosting, false, 'a firewalled peer never hosts')
  assert.equal(res.ok.knownRelays, 0)
  assert.equal(res.ok.activeSessions, 0)
  assert.equal(typeof res.ok.lastError, 'undefined')
  assert.ok(events.some((e) => e.ev === EventName.PEER_RELAY_STATUS))
  assert.equal(typeof swarm.relayThrough, 'function')

  const once = await call(Method.PEER_RELAY_STATUS)
  assert.equal(once.ok.enabled, true)

  const off = await call(Method.PEER_RELAY_SET, { enabled: false })
  assert.equal(off.ok.enabled, false)
  assert.equal(swarm.relayThrough, null)
})

test('a forced relay falls back to the owner relay until a peer relay is discovered', async () => {
  const { swarm, call } = bootWorklet()
  pinFirewalled(swarm, true)
  await call(Method.PEER_RELAY_SET, { enabled: true })
  assert.equal(swarm.relayThrough(true, swarm), null, 'no discovered relay yet')

  await call(Method.PEER_RELAY_SET, { enabled: false })
  await call(Method.RELAY_SET, { key: '482109375562' })
  assert.equal(swarm.relayThrough(true, swarm).toString('hex'), OWNER_SERVER_KEY)
})

test('a reachable topic peer hosts a relay discovered by firewalled peers', async () => {
  const topic = randomBytes(32).toString('hex')
  const relayHost = bootWorklet()
  const a = bootWorklet()
  const b = bootWorklet()

  pinFirewalled(relayHost.swarm, false)
  pinFirewalled(a.swarm, true)
  pinFirewalled(b.swarm, true)

  for (const w of [relayHost, a, b]) {
    assert.equal((await w.call(Method.PEER_RELAY_SET, { enabled: true })).err, undefined)
  }
  // As in relay-key.test.js's swarmPair: simultaneous local-testnet joins
  // never converge, so stagger them and give the first joiner one extra
  // discovery pass.
  for (const w of [relayHost, a, b]) {
    assert.equal((await w.call(Method.SWARM_JOIN, { topic })).err, undefined)
    await w.swarm.flush()
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
  await relayHost.swarm.join(Buffer.from(topic, 'hex'), { server: true, client: true }).flushed()

  await waitForRelayStatus(relayHost, (s) => s.hosting === true, 'relay host')
  await waitForRelayStatus(a, (s) => s.knownRelays > 0, 'peer a')
  await waitForRelayStatus(b, (s) => s.knownRelays > 0, 'peer b')

  // Direct connections are never relayed: only a forced retry uses the
  // discovered relay public key.
  assert.equal(a.swarm.relayThrough(false, a.swarm), null)
  const relayForA = a.swarm.relayThrough(true, a.swarm)
  const relayForB = b.swarm.relayThrough(true, b.swarm)
  assert.ok(Buffer.isBuffer(relayForA), 'peer a learned a relay public key')
  assert.equal(relayForA.toString('hex'), relayForB.toString('hex'), 'both peers picked the same topic relay')

  assert.equal(await relayedEcho(a, b), 'ping', 'opaque bytes cross the third-peer relay')

  for (const w of [a, b, relayHost]) {
    await w.call(Method.PEER_RELAY_SET, { enabled: false })
  }
})
