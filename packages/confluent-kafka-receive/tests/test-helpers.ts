import { Client } from 'pg';
import { Admin, ITopicConfig, Kafka, KafkaJSNumberOfRetriesExceeded, KafkaJSProtocolError } from 'kafkajs';

export async function ensureDB(client: Client, name: string) {
  const results = await client.query('SELECT 1 FROM pg_database WHERE datname = $1', [name]);
  if (results.rows.length === 0) {
    await client.query(`CREATE DATABASE ${name}`);
  }
}

export async function dropDB(client: Client, name: string, force: boolean = false) {
  const withForce = force ? ' WITH (FORCE)' : '';
  await client.query(`DROP DATABASE IF EXISTS ${name} ${withForce}`);
}

export function withTimeout<T>(promise: Promise<T>, ms: number, message = 'Timeout'): Promise<T> {
  let timeoutId: ReturnType<typeof setTimeout>;

  const timeout = new Promise<never>((_, reject) => {
    timeoutId = setTimeout(() => reject(new Error(message)), ms);
  });

  return Promise.race([promise, timeout]).finally(() => clearTimeout(timeoutId));
}

// Polls `check` until it returns true, failing after `timeoutMs`.
async function waitFor(check: () => Promise<boolean>, what: string, timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 100));
  }
}

// Waits until every partition of the topics has a leader. kafkajs's own wait gives up when a
// new topic still reads as unknown, which the broker reports for a moment while it is busy.
export async function waitForLeaders(admin: Admin, names: string[]) {
  await waitFor(
    async () => {
      try {
        const metadata = await admin.fetchTopicMetadata({ topics: names });
        return metadata.topics.every((t) => t.partitions.length > 0 && t.partitions.every((p) => p.leader >= 0));
      } catch (e) {
        // kafkajs retries LEADER_NOT_AVAILABLE itself, then gives up with KafkaJSNumberOfRetriesExceeded.
        if ((e instanceof KafkaJSProtocolError && e.retriable) || e instanceof KafkaJSNumberOfRetriesExceeded)
          return false;
        throw e;
      }
    },
    `leaders for topics ${names.join(', ')}`,
  );
}

// Creates the topics and waits until every partition has a leader.
export async function createTopics(kafka: Kafka, topics: ITopicConfig[]) {
  const admin = kafka.admin();
  try {
    await admin.connect();
    await admin.createTopics({ topics, waitForLeaders: false, timeout: 10000 });
    await waitForLeaders(
      admin,
      topics.map((t) => t.topic),
    );
  } finally {
    await admin.disconnect();
  }
}
