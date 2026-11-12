import { KafkaJS } from '@confluentinc/kafka-javascript';
import config from '../config.json' with { type: 'json' };
const { KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC } = config;

const kafka = new KafkaJS.Kafka({
  'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
});

const producer = kafka.producer({
  'allow.auto.create.topics': false,
});

export const connectProducer = async () => {
  try {
    await producer.connect();
    console.log('[kafka] producer connected');
  } catch (error) {
    // Not swallowed: the app still serves pages, but every track() call will
    // fail until Kafka is reachable — visible in the delivery-FAILED logs.
    console.error('[kafka] producer connect failed — serving HTTP anyway:', error.message);
  }
};

const buildEvent = (req) => {
  return {
    user_id: req.get('X-User-ID') || 'browser', // injected by the requests generator
    ip: req.ip,
    url: req.path,
    host: req.get('Host'),
    referer: req.get('Referer'),
    user_agent: req.get('User-Agent'),
    event_time: new Date().toISOString(),
  };
};

const sendMessage = async (msg) => {
  try {
    const result = await producer.send({
      topic: KAFKA_TOPIC,
      messages: [
        { key: msg.user_id, value: JSON.stringify(msg) },
      ],
    });
    console.log('Delivered', result);
  } catch (error) {
    console.error('Error sending message:', error);
  }
};

export const track = (req) => {
  const event = buildEvent(req);
  sendMessage(event);
};

export const onlyHost = (host) => (req, _res, next) => {
  if (req.hostname === host) next();
  else next('route');
};
