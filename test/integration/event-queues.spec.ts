import { Controller, INestApplication, Type } from '@nestjs/common';
import { ClientProxy, EventPattern, Payload } from '@nestjs/microservices';
import { TestingModule } from '@nestjs/testing';

import { jetstreamManager, type ConsumerInfo, type JetStreamManager } from '@nats-io/jetstream';
import type { NatsConnection } from '@nats-io/transport-node';

import { firstValueFrom } from 'rxjs';
import type { StartedTestContainer } from 'testcontainers';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import {
  buildSubject,
  getClientToken,
  JetstreamDlq,
  JetstreamHealthIndicator,
  StreamKind,
  streamName,
  type DeadLetterInfo,
  type JetstreamModuleOptions,
} from '../../src';
import {
  cleanupStreams,
  createNatsConnection,
  createTestApp,
  uniqueServiceName,
  waitForCondition,
} from './helpers';
import { startNatsContainer } from './nats-container';

let handled: string[] = [];
let attempts = 0;
let running = 0;
let mostRunning = 0;
let gate = Promise.withResolvers<void>();

@Controller()
class QueuesController {
  @EventPattern('order.placed')
  placed(@Payload() _data: unknown): void {
    handled.push('order');
  }

  @EventPattern('email.*', { queue: 'email' })
  email(@Payload() data: { id: number }): void {
    handled.push(`email-${data.id}`);
  }

  @EventPattern('sms.send', { queue: 'sms' })
  async sms(@Payload() _data: unknown): Promise<void> {
    running += 1;
    mostRunning = Math.max(mostRunning, running);
    await gate.promise;
    running -= 1;
    handled.push('sms');
  }

  @EventPattern('sms.broken', { queue: 'broken' })
  broken(@Payload() _data: unknown): void {
    attempts += 1;
    throw new Error('no signal');
  }
}

@Controller()
class SharedController {
  @EventPattern('sms.send')
  sms(@Payload() _data: unknown): void {
    handled.push('shared-sms');
  }

  @EventPattern('email.*')
  email(@Payload() _data: unknown): void {
    handled.push('shared-email');
  }
}

/** Swaps which queue reads what, so neither filter can grow before the other shrinks. */
@Controller()
class SwappedController {
  @EventPattern('sms.send', { queue: 'email' })
  sms(@Payload() _data: unknown): void {
    handled.push('swapped-sms');
  }

  @EventPattern('email.*', { queue: 'sms' })
  email(@Payload() _data: unknown): void {
    handled.push('swapped-email');
  }
}

describe('Event queues', () => {
  let nc: NatsConnection;
  let jsm: JetStreamManager;
  let container: StartedTestContainer;
  let port: number;
  let serviceName: string;
  let app: INestApplication | null;
  let module: TestingModule;
  let client: ClientProxy;

  const boot = async (
    controller: Type,
    options: Partial<JetstreamModuleOptions> = {},
  ): Promise<void> => {
    ({ app, module } = await createTestApp(
      { name: serviceName, port, ...options },
      [controller],
      [serviceName],
    ));
    client = module.get<ClientProxy>(getClientToken(serviceName));
  };

  const stop = async (): Promise<void> => {
    gate.resolve();
    await app?.close();
    app = null;
  };

  const emit = async (pattern: string, data: unknown = {}): Promise<void> => {
    await firstValueFrom(client.emit(pattern, data), { defaultValue: undefined });
  };

  const consumers = async (): Promise<Record<string, ConsumerInfo['config']>> => {
    const found: Record<string, ConsumerInfo['config']> = {};

    for await (const info of jsm.consumers.list(streamName(serviceName, StreamKind.Event))) {
      found[info.name.replace(`${serviceName}__microservice_`, '')] = info.config;
    }

    return found;
  };

  const subject = (pattern: string): string => buildSubject(serviceName, StreamKind.Event, pattern);

  beforeAll(async () => {
    ({ container, port } = await startNatsContainer());
    nc = await createNatsConnection(port);
    jsm = await jetstreamManager(nc);
  });

  afterAll(async () => {
    try {
      await nc.drain();
    } finally {
      await container.stop();
    }
  });

  beforeEach(() => {
    handled = [];
    attempts = 0;
    running = 0;
    mostRunning = 0;
    gate = Promise.withResolvers<void>();
    serviceName = uniqueServiceName();
    app = null;
  });

  afterEach(async () => {
    await stop();
    await cleanupStreams(nc, serviceName);
  });

  it('should give each queue a consumer with its own settings', async () => {
    // Given events settings, and one queue that changes some of them
    await boot(QueuesController, {
      events: {
        consumer: { max_deliver: 5, max_ack_pending: 50 },
        queues: { sms: { consumer: { max_ack_pending: 2 } } },
      },
    });

    // Then every queue reads its own subjects, and the rest stay with the shared consumer
    expect(await consumers()).toMatchObject({
      'ev-consumer': { filter_subject: subject('order.placed'), max_ack_pending: 50 },
      'ev-email-consumer': { filter_subject: subject('email.*'), max_ack_pending: 50 },
      'ev-sms-consumer': {
        filter_subject: subject('sms.send'),
        max_ack_pending: 2,
        max_deliver: 5,
      },
      'ev-broken-consumer': { filter_subject: subject('sms.broken') },
    });
  });

  it('should keep other queues moving while one is full', async () => {
    // Given a queue that handles one message at a time and is stuck on it
    await boot(QueuesController, {
      events: { queues: { sms: { concurrency: 1, consumer: { max_ack_pending: 1 } } } },
    });

    await emit('sms.send');
    await emit('sms.send');
    await waitForCondition(() => running === 1, 5_000);

    // When messages arrive for the others
    await emit('email.welcome', { id: 1 });
    await emit('order.placed');

    // Then they are handled all the same
    await waitForCondition(() => handled.length === 2, 5_000);
    expect(handled.toSorted()).toEqual(['email-1', 'order']);

    // And the stuck queue catches up one by one
    gate.resolve();
    await waitForCondition(() => handled.length === 4, 5_000);
    expect(mostRunning).toBe(1);
  });

  it('should apply the delivery limit of the queue, not of the shared consumer', async () => {
    // Given a queue that gives up sooner than the rest
    const dead: DeadLetterInfo[] = [];

    await boot(QueuesController, {
      events: {
        consumer: { max_deliver: 4 },
        retry: [10],
        queues: { broken: { consumer: { max_deliver: 2 } } },
      },
      onDeadLetter: async (info) => {
        dead.push(info);
      },
    });

    // When its handler keeps failing
    await emit('sms.broken');
    await waitForCondition(() => dead.length === 1, 5_000);

    // Then the message is dead-lettered after the queue's own limit
    expect(attempts).toBe(2);
    expect(dead[0]).toMatchObject({ subject: subject('sms.broken'), deliveryCount: 2 });
  });

  it('should send dead letters back to the queue they came from', async () => {
    // Given a dead letter from a queue
    await boot(QueuesController, {
      dlq: true,
      events: { retry: [10], queues: { broken: { consumer: { max_deliver: 1 } } } },
    });
    await emit('sms.broken');

    const dlq = module.get(JetstreamDlq);

    await waitForCondition(
      async () => (await dlq.redrive({}, { dryRun: true })).matched === 1,
      5_000,
    );

    // When it is redriven
    const report = await dlq.redrive();

    // Then the queue's handler sees it again
    expect(report).toMatchObject({ matched: 1, skipped: [] });
    await waitForCondition(() => attempts === 2, 5_000);
  });

  it('should report the health of each queue', async () => {
    // Given running queues
    await boot(QueuesController);

    // When health is checked
    const { consumers: flows } = await module.get(JetstreamHealthIndicator).check();

    // Then each has an entry of its own
    expect(Object.keys(flows ?? {}).toSorted()).toEqual([
      'event',
      'event:broken',
      'event:email',
      'event:sms',
    ]);
  });

  it('should recreate a queue consumer that disappears', async () => {
    // Given a queue whose consumer is deleted
    await boot(QueuesController);
    await jsm.consumers.delete(
      streamName(serviceName, StreamKind.Event),
      `${serviceName}__microservice_ev-email-consumer`,
    );

    // When a message arrives, Then the consumer is back and handles it
    await emit('email.welcome', { id: 2 });
    await waitForCondition(() => handled.length === 1, 20_000);
    expect(handled).toEqual(['email-2']);
  });

  it.each([
    ['splitting the shared consumer', SharedController, QueuesController, ['email-3', 'sms']],
    ['removing every queue', QueuesController, SharedController, ['shared-email', 'shared-sms']],
    ['moving every handler', QueuesController, SwappedController, ['swapped-email', 'swapped-sms']],
    [
      'queueing every handler',
      SharedController,
      SwappedController,
      ['swapped-email', 'swapped-sms'],
    ],
  ])('should keep waiting messages when %s', async (_change, before, after, expected) => {
    // Given messages that arrive between two versions of a service
    await boot(before);
    await stop();
    await nc.request(subject('email.welcome'), JSON.stringify({ id: 3 }));
    await nc.request(subject('sms.send'), '{}');

    // When the new version starts
    await boot(after);

    // Then its handlers get them, once each
    await waitForCondition(() => handled.length === 2, 5_000);
    expect(handled.toSorted()).toEqual(expected);
  });
});
