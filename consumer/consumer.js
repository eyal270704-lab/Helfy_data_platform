const { Kafka, logLevel } = require('kafkajs')

const kafka = new Kafka({
  logLevel: logLevel.INFO,
  brokers: [`kafka:9092`],
  clientId: 'cdc-consumer'
})

const consumer = kafka.consumer({ groupId: 'test-group' })

let msgNumber = 0
const run = async () => {
  await consumer.connect()
  await consumer.subscribe({ topics: ['cdc.cdc_db.users', 'cdc.cdc_db.orders'], fromBeginning: true })
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
        if (!message.value) return // for DELETE

        const event = JSON.parse(message.value.toString())
        const operations = { c: 'insert', u: 'update', d: 'delete', r: 'snapshot' }

        console.log(JSON.stringify({
            timestamp: new Date(event.ts_ms).toISOString(),
            table: event.source.table,
            operation: operations[event.op],
            before: event.before,
            after: event.after,
            topic,
            partition,
            offset: message.offset,
        }))
    },
  })
}

run().catch(e => kafka.logger().error(`[example/consumer] ${e.message}`, { stack: e.stack }))

const errorTypes = ['unhandledRejection', 'uncaughtException']
const signalTraps = ['SIGTERM', 'SIGINT', 'SIGUSR2']

errorTypes.map(type => {
  process.on(type, async e => {
    try {
      kafka.logger().info(`process.on ${type}`)
      kafka.logger().error(e.message, { stack: e.stack })
      await consumer.disconnect()
      process.exit(0)
    } catch (_) {
      process.exit(1)
    }
  })
})

signalTraps.map(type => {
  process.once(type, async () => {
    console.log('')
    kafka.logger().info('[example/consumer] disconnecting')
    await consumer.disconnect()
  })
})