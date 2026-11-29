'use strict'

// Generic third-peer relay for flutter_pear.
//
// This module knows nothing about photos, files, or app payloads. It hosts a
// blind-relay server on a reachable peer and discovers other reachable peers'
// relay public keys over a topic-derived internal swarm. HyperDHT carries the
// Noise-encrypted peer stream through the relay, so the relay sees only opaque
// UDX frames.

const BlindRelay = require('blind-relay')
const Protomux = require('protomux')
const c = require('compact-encoding')

const DISCOVERY_LABEL = 'peer-relay-discovery-v1'
const RELAY_PROTOCOL = 'pear-peer-relay'
const ADVERTISEMENT_TYPE = 'peer-relay-advertisement'
const RELAY_TTL_MS = 2 * 60 * 1000
const MAX_RELAY_SESSIONS = 64
const HEX_32 = /^[0-9a-f]{64}$/

module.exports = function createPeerRelay ({ swarm, crypto, sodium, send, EventName }) {
  let enabled = false
  let hostWhenReachable = true
  let hosting = false
  let starting = null
  let lastError = null
  let activeSessions = 0

  let relayKeyPair = null
  let relayServer = null
  let blindRelay = null

  const parentToDiscovery = new Map() // parent topic hex -> discovery topic hex
  const discoveryToParent = new Map() // discovery topic hex -> parent topic hex
  const joinedParents = new Set()
  const directory = new Map() // parent topic hex -> Map(relay public key hex -> { publicKey, lastSeen })
  const adChannels = new Map() // Protomux message -> topics array

  function emitStatus () {
    send({ ev: EventName.PEER_RELAY_STATUS, p: status() })
  }

  function status () {
    pruneDirectory()
    return {
      enabled,
      hosting,
      firewalled: swarm.dht.firewalled === true,
      knownRelays: knownRelayKeys().length,
      activeSessions,
      ...(lastError === null ? {} : { lastError })
    }
  }

  function isEnabled () {
    return enabled
  }

  function discoveryTopicFor (parentTopicHex) {
    const out = Buffer.alloc(32)
    sodium.crypto_generichash(
      out,
      Buffer.concat([Buffer.from(DISCOVERY_LABEL), Buffer.from(parentTopicHex, 'hex')])
    )
    return out
  }

  function ensureRelayKeyPair () {
    if (relayKeyPair === null) relayKeyPair = crypto.keyPair()
    return relayKeyPair
  }

  function pruneDirectory () {
    const now = Date.now()
    for (const [parent, entries] of directory) {
      for (const [key, entry] of entries) {
        if (now - entry.lastSeen > RELAY_TTL_MS) entries.delete(key)
      }
      if (entries.size === 0) directory.delete(parent)
    }
  }

  function knownRelayKeys () {
    pruneDirectory()
    const keys = new Set()
    for (const entries of directory.values()) {
      for (const [key] of entries) keys.add(key)
    }
    return [...keys]
  }

  function pickRelayPublicKey () {
    if (!enabled) return null
    pruneDirectory()
    const own = relayKeyPair && relayKeyPair.publicKey.toString('hex')
    const candidates = knownRelayKeys().filter((key) => key !== own)
    if (candidates.length === 0) return null
    return Buffer.from(candidates[Math.floor(Math.random() * candidates.length)], 'hex')
  }

  function parentsForConnection (info) {
    const parents = []
    const seen = new Set()
    for (const topicBuf of info.topics) {
      const topicHex = topicBuf.toString('hex')
      // A connection can be tagged with the app topic, the internal discovery
      // topic, or both. Hyperswarm picks whichever discovery query found the
      // peer first, so the relay host commonly sees only the app topic while
      // the dialing peers see both. Treat either tag as authorization for the
      // same app topic.
      const parent = joinedParents.has(topicHex) ? topicHex : discoveryToParent.get(topicHex)
      if (parent && !seen.has(parent)) {
        seen.add(parent)
        parents.push(parent)
      }
    }
    return parents
  }

  function sendAdvertisement (message, topics) {
    if (!hosting || relayKeyPair === null || topics.length === 0) return
    const payload = {
      type: ADVERTISEMENT_TYPE,
      publicKey: relayKeyPair.publicKey.toString('hex'),
      topics
    }
    try {
      message.send(Buffer.from(JSON.stringify(payload)))
    } catch (err) {
      lastError = String((err && err.message) || err)
    }
  }

  function onAdvertisement (data, allowedParents) {
    let payload
    try {
      payload = JSON.parse(data.toString())
    } catch {
      return
    }
    if (!payload || payload.type !== ADVERTISEMENT_TYPE) return
    if (typeof payload.publicKey !== 'string' || !HEX_32.test(payload.publicKey)) return
    if (!Array.isArray(payload.topics)) return
    const key = payload.publicKey.toLowerCase()
    const own = relayKeyPair && relayKeyPair.publicKey.toString('hex')
    if (key === own) return
    let changed = false
    for (const parent of payload.topics) {
      if (typeof parent !== 'string' || !allowedParents.includes(parent)) continue
      let entries = directory.get(parent)
      if (!entries) {
        entries = new Map()
        directory.set(parent, entries)
      }
      entries.set(key, { publicKey: Buffer.from(key, 'hex'), lastSeen: Date.now() })
      changed = true
    }
    if (changed) emitStatus()
  }

  function handleConnection (conn, info) {
    // Hyperswarm can emit `connection` before it has tagged the peer with a
    // topic (the topic arrives via `info.on('topic')` shortly afterwards).
    // Always install the listener first; open the advertisement channel as
    // soon as we can map the connection to a parent topic.
    const mux = Protomux.from(conn)
    let message = null

    const ensureChannel = () => {
      const parents = parentsForConnection(info)
      if (parents.length === 0 || message !== null) return
      const channel = mux.createChannel({ protocol: RELAY_PROTOCOL })
      message = channel.addMessage({
        encoding: c.buffer,
        onmessage (data) {
          onAdvertisement(data, parentsForConnection(info))
        }
      })
      adChannels.set(message, parents)
      channel.open()
      sendAdvertisement(message, parents)
    }

    ensureChannel()
    info.on('topic', ensureChannel)
    conn.once('close', () => {
      info.off('topic', ensureChannel)
      if (message !== null) adChannels.delete(message)
    })
  }

  function joinDiscovery (parentTopicHex) {
    if (!enabled || parentToDiscovery.has(parentTopicHex)) return
    const discovery = discoveryTopicFor(parentTopicHex)
    const discoveryHex = discovery.toString('hex')
    parentToDiscovery.set(parentTopicHex, discoveryHex)
    discoveryToParent.set(discoveryHex, parentTopicHex)
    swarm.join(discovery, { server: true, client: true })
  }

  function leaveDiscovery (parentTopicHex) {
    const discoveryHex = parentToDiscovery.get(parentTopicHex)
    if (!discoveryHex) return
    parentToDiscovery.delete(parentTopicHex)
    discoveryToParent.delete(discoveryHex)
    swarm.leave(Buffer.from(discoveryHex, 'hex'))
  }

  function leaveAllDiscovery () {
    for (const discoveryHex of parentToDiscovery.values()) {
      swarm.leave(Buffer.from(discoveryHex, 'hex'))
    }
    parentToDiscovery.clear()
    discoveryToParent.clear()
    adChannels.clear()
  }

  function onTopicJoined (parentTopicHex) {
    joinedParents.add(parentTopicHex)
    joinDiscovery(parentTopicHex)
    refreshHosting()
  }

  function onTopicLeft (parentTopicHex) {
    joinedParents.delete(parentTopicHex)
    leaveDiscovery(parentTopicHex)
    directory.delete(parentTopicHex)
    refreshHosting()
  }

  async function startHosting () {
    if (hosting || !enabled || !hostWhenReachable || swarm.dht.firewalled !== false) return
    const keyPair = ensureRelayKeyPair()
    const blind = new BlindRelay.Server({
      createStream (opts) {
        return swarm.dht.createRawStream({ ...opts, framed: true })
      }
    })
    const server = swarm.dht.createServer({
      firewall: () => activeSessions >= MAX_RELAY_SESSIONS
    })
    server.on('connection', (socket) => {
      activeSessions++
      socket.on('error', () => {})
      socket.once('close', () => {
        activeSessions = Math.max(0, activeSessions - 1)
      })
      const session = blind.accept(socket, { id: socket.remotePublicKey })
      session.on('error', () => {})
    })
    try {
      await server.listen(keyPair)
      relayServer = server
      blindRelay = blind
      hosting = true
      lastError = null
      for (const [message, topics] of adChannels) sendAdvertisement(message, topics)
    } catch (err) {
      try { await blind.close() } catch {}
      try { await server.close() } catch {}
      lastError = String((err && err.message) || err)
      throw err
    }
  }

  async function stopHosting () {
    if (!hosting) return
    hosting = false
    const server = relayServer
    const blind = blindRelay
    relayServer = null
    blindRelay = null
    activeSessions = 0
    // blind.close() waits for sessions still carrying a pair, so end them
    // first (same cleanup order as the owner-relay reference tests).
    for (const session of blind.sessions) session.destroy()
    try { await blind.close() } catch {}
    try { await server.close() } catch {}
  }

  function refreshHosting () {
    if (starting !== null) return starting
    starting = (async () => {
      const canHost = enabled && hostWhenReachable && joinedParents.size > 0 && swarm.dht.firewalled === false
      if (canHost && !hosting) await startHosting()
      else if (!canHost && hosting) await stopHosting()
      emitStatus()
    })().catch((err) => {
      lastError = String((err && err.message) || err)
      emitStatus()
    }).finally(() => {
      starting = null
    })
    return starting
  }

  async function setOptions (options) {
    enabled = options.enabled === true
    hostWhenReachable = options.hostWhenReachable !== false
    lastError = null
    if (!enabled) {
      leaveAllDiscovery()
      await stopHosting()
      directory.clear()
      emitStatus()
      return status()
    }
    for (const parent of joinedParents) joinDiscovery(parent)
    await refreshHosting()
    return status()
  }

  swarm.on('connection', handleConnection)

  // HyperDHT determines firewall status asynchronously. Rechecking on a timer
  // keeps hosting honest when a device moves between networks, without any
  // central service or configuration.
  const timer = setInterval(() => {
    if (enabled) refreshHosting()
  }, 10000)
  if (typeof timer.unref === 'function') timer.unref()

  return {
    isEnabled,
    status,
    pickRelayPublicKey,
    onTopicJoined,
    onTopicLeft,
    refreshHosting,
    setOptions
  }
}
