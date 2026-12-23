const { Kafka, logLevel } = require('kafkajs')
const http = require('http')
const client = require('prom-client')

const counter = new client.Counter({
  name: 'cdc_events_total',
  help: 'Number of CDC events consumed',
  labelNames: ['table', 'operation'],
})

for (const table of ['users', 'orders']) {
  for (const operation of ['insert', 'update', 'delete', 'snapshot']) {
    counter.inc({ table, operation }, 0)
  }
}


const kafka = new Kafka({
  logLevel: logLevel.WARN,
  brokers: [`kafka:9092`],
  clientId: 'cdc-consumer'
})

const consumer = kafka.consumer({ groupId: 'test-group' })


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

        counter.inc({ table: event.source.table, operation: operations[event.op] })
    },
  })
}

//running the web server 
http.createServer(async (req, res) => {
  res.setHeader('Content-Type', client.register.contentType)
  res.end(await client.register.metrics())
}).listen(3000)


run().catch(e => {
  console.error(e)
  process.exit(1)
})

const shutdown = async () => {
  await consumer.disconnect()
  process.exit(0)
}
process.once('SIGTERM', shutdown) // docker compose stop
process.once('SIGINT', shutdown) // if i prees ctrl+c