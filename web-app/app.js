import express from 'express';
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { uuidv7 } from 'uuidv7';

const app = express();
app.set('trust proxy', true); 
const port = 3000;

const kafka = new KafkaJS.Kafka({
  'bootstrap.servers': 'localhost:9092', // Point to your cluster or Confluent Cloud
});
const producer = kafka.producer({
    "allow.auto.create.topics": false
});

app.use(express.json());

app.get('/', async (req, res) => {
  res.send('Hello World from Express ????!');
  const value = {
    ip: req.ip,
    url: req.path,
    host: req.get('host'),
    referrer: req.get('referrer'),
    user_agent: req.get('User-Agent'),
    event_time: new Date().toISOString(),
  };
  try {
      let result = await producer.send({
        topic: 'web_events',
        messages: [
          { key: uuidv7(), value: JSON.stringify(value) }
        ],
      })
      console.log('Delivered', result)
  } catch (error) {
    console.error('Error sending message:', error);
  }
});


app.listen(port, async () => {
    await producer.connect();
    console.log(`Server is running at http://localhost:${port}`);
});