// Loopback-only client for the disposable Paper/FUSE integration test.
const fs = require('node:fs')
const path = require('node:path')
const mc = require(path.join(process.env.FIESTA_TEST_NODE_MODULES, 'minecraft-protocol'))

const base = process.argv[2]
const received = path.join(base, 'client-received')
const release = path.join(base, 'client-release')
const targetX = Number(process.env.FIESTA_TEST_TARGET_CHUNK_X ?? 320)
const targetZ = Number(process.env.FIESTA_TEST_TARGET_CHUNK_Z ?? 320)
const client = mc.createClient({
  host: '127.0.0.1',
  port: Number(process.env.FIESTA_TEST_PORT),
  username: 'TierColdProbe',
  auth: 'offline',
  version: '1.21.11'
})
const started = performance.now()
let loginAt
let receivedTarget = false
let stopping = false
const poll = setInterval(() => {
  if (fs.existsSync(release)) {
    stopping = true
    clearInterval(poll)
    client.end()
  }
}, 50)
const timeout = setTimeout(() => {
  clearInterval(poll)
  process.exitCode = 1
  client.end()
}, Number(process.env.FIESTA_TEST_CLIENT_TIMEOUT_MS ?? 90000))
client.on('packet', (packet, meta) => {
  if (meta.name === 'position') client.write('teleport_confirm', { teleportId: packet.teleportId })
  if (meta.name === 'map_chunk' && packet.x === targetX && packet.z === targetZ && !receivedTarget) {
    receivedTarget = true
    const timing = JSON.stringify({
      clientElapsedMs: Math.round(performance.now() - started),
      loginToChunkMs: loginAt === undefined ? null : Math.round(performance.now() - loginAt),
      receivedAtMs: Date.now()
    })
    fs.writeFileSync(`${received}.tmp`, timing)
    fs.renameSync(`${received}.tmp`, received)
  }
})
client.on('login', () => { loginAt = performance.now() })
client.on('error', error => {
  console.error(error.message)
  process.exitCode = 1
})
client.on('end', () => {
  clearInterval(poll)
  clearTimeout(timeout)
  if (!stopping || !receivedTarget) process.exitCode = 1
})
