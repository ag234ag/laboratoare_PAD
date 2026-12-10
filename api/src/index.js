import amqp from 'amqplib';
import { MongoClient } from 'mongodb';
import { createClient } from 'redis';
import { createApp } from './app.js';

const port = Number(process.env.PORT || 3000);
const houseId = process.env.HOUSE_ID || 'house-1';
const mongoHost = process.env.MONGO_HOST || 'localhost';
const mongoUser = process.env.MONGO_USER || 'root';
const mongoPassword = process.env.MONGO_PASSWORD || 'labpassword';
const mongoUri = `mongodb://${encodeURIComponent(mongoUser)}:${encodeURIComponent(mongoPassword)}@${mongoHost}:27017/books?authSource=admin`;
const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';
const rabbitUrl = process.env.RABBITMQ_URL || 'amqp://guest:guest@localhost:5672';
const queueName = process.env.SYNC_QUEUE || 'sync.events';

const mongo = new MongoClient(mongoUri, { serverSelectionTimeoutMS: 3000 });
const redis = createClient({ url: redisUrl });
redis.on('error', (error) => console.error('Redis error:', error.message));

async function connectWithRetry(label, connect) {
  for (;;) {
    try {
      return await connect();
    } catch (error) {
      console.error(`${label} is not ready: ${error.message}`);
      await new Promise((resolve) => setTimeout(resolve, 2000));
    }
  }
}

async function start() {
  let books;
  let channel;
  await connectWithRetry('MongoDB', async () => { await mongo.connect(); books = mongo.db('books').collection('books'); });
  await connectWithRetry('Redis', async () => { if (!redis.isOpen) await redis.connect(); });
  await connectWithRetry('RabbitMQ', async () => {
    const connection = await amqp.connect(rabbitUrl);
    channel = await connection.createConfirmChannel();
    await channel.assertQueue(queueName, { durable: true, arguments: { 'x-max-priority': 10 } });
  });

  const publish = (event, priority) => new Promise((resolve, reject) => {
    channel.sendToQueue(queueName, Buffer.from(JSON.stringify(event)), {
      persistent: true,
      priority,
      contentType: 'application/json',
    }, (error) => error ? reject(error) : resolve());
  });

  const app = createApp({ books, redis, publish, houseId, podName: process.env.HOSTNAME || 'local' });
  app.listen(port, '0.0.0.0', () => console.log(`API ${houseId} listening on ${port}`));
}

start().catch((error) => { console.error(error); process.exit(1); });
