// ============================================================================
// config.js — single source of truth for all configuration constants
// (section 1 extracted from app.js; import it with named imports, e.g.
//  `import { PORT, HOSTS, ARTICLES } from './config.js';`)
// ============================================================================

// Port the site listens on.
export const PORT = 3000;

// Single source of truth for the hostnames this app serves.
export const HOSTS = ['techcreator.io', 'devblog.com', 'datacatalog.com'];

// Catalogs: fixed, readable values so detail routes can validate params and
// generated traffic stays repeatable.
export const ARTICLES = [
  'flink-watermarks-explained',
  'kafka-partitioning-101',
  'exactly-once-semantics-in-kafka',
  'cdc-pipelines-with-debezium',
  'schema-registry-avro-vs-protobuf',
  'streaming-joins-in-flink-sql',
  'backpressure-and-flow-control',
  'event-time-vs-processing-time',
  'compacted-topics-deep-dive',
  'running-flink-on-kubernetes',
];

export const POSTS = [
  'a-practical-guide-to-uuidv7',
  'writing-a-kafka-consumer-in-node',
  'understanding-backpressure-in-node-streams',
  'postmortem-of-a-rebalance-storm',
  'esm-vs-cjs-two-years-later',
  'zero-downtime-deploys-with-rolling-restarts',
  'benchmarking-express-middlewares',
  'the-case-for-boring-technology',
  'docker-networking-pitfalls',
  'our-kafka-lag-runbook',
  'logging-with-context-in-node',
  'grpc-vs-rest-for-internal-apis',
];

export const TAGS = ['kafka', 'flink', 'node', 'streaming'];

export const DATASETS = [
  'ds-1001', 'ds-1002', 'ds-1003', 'ds-1004', 'ds-1005', 'ds-1006',
  'ds-1007', 'ds-1008', 'ds-1009', 'ds-1010', 'ds-1011', 'ds-1012',
];

// Identity rules for the user id supplied by the traffic generator.
export const USER_ID_MAX_LEN = 128;
export const USER_ID_PATTERN = /^[A-Za-z0-9._:-]+$/;

// Kafka settings (kept here so everything configurable lives in one file).
export const KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092';
export const KAFKA_TOPIC = 'web_events';