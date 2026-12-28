import { Controller, INestApplication } from '@nestjs/common';
import { ClientProxy, MessagePattern, Payload, RpcException } from '@nestjs/microservices';
import { TestingModule } from '@nestjs/testing';

import { Svcm, type ServiceInfo, type ServiceStats } from '@nats-io/services';
import type { NatsConnection } from '@nats-io/transport-node';

import { firstValueFrom } from 'rxjs';
import type { StartedTestContainer } from 'testcontainers';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { getClientToken, internalName, type RpcServiceOptions } from '../../src';
import { cleanupStreams, createNatsConnection, createTestApp, uniqueServiceName } from './helpers';
import { startNatsContainer } from './nats-container';

let served = 0;
let release: (() => void) | null = null;

@Controller()
class ServiceController {
  @MessagePattern('user.get')
  getUser(@Payload() data: { id: number }): { id: number } {
    served += 1;

    return { id: data.id };
  }

  @MessagePattern('user.missing')
  missing(): never {
    throw new RpcException({ code: 404, message: 'User not found' });
  }

  @MessagePattern('user.slow')
  async slow(): Promise<string> {
    await new Promise<void>((resolve) => {
      release = resolve;
    });

    return 'done';
  }

  @MessagePattern('report.*')
  report(): string {
    return 'any';
  }

  @MessagePattern('report.daily')
  daily(): string {
    return 'daily';
  }
}

const collect = async <T>(source: Promise<AsyncIterable<T>>): Promise<T[]> => {
  const items: T[] = [];

  for await (const item of await source) items.push(item);

  return items;
};

describe('Core RPC as a NATS service', () => {
  const service: RpcServiceOptions = {
    version: '1.4.0',
    description: 'Looks after users',
    metadata: { team: 'accounts' },
  };

  let nc: NatsConnection;
  let container: StartedTestContainer;
  let port: number;
  let serviceName: string;
  let apps: INestApplication[];
  let module: TestingModule;
  let client: ClientProxy;

  const startReplica = async (options?: RpcServiceOptions): Promise<TestingModule> => {
    const replica = await createTestApp(
      { name: serviceName, port, rpc: { mode: 'core', ...(options ? { service: options } : {}) } },
      [ServiceController],
      [serviceName],
    );

    apps.push(replica.app);

    return replica.module;
  };

  const info = async (name = serviceName): Promise<ServiceInfo[]> =>
    collect(new Svcm(nc).client().info(name));

  const stats = async (): Promise<ServiceStats[]> =>
    collect(new Svcm(nc).client().stats(serviceName));

  beforeAll(async () => {
    ({ container, port } = await startNatsContainer());
    nc = await createNatsConnection(port);
  });

  afterAll(async () => {
    try {
      await nc.drain();
    } finally {
      await container.stop();
    }
  });

  beforeEach(async () => {
    apps = [];
    served = 0;
    release = null;
    serviceName = uniqueServiceName();
    module = await startReplica(service);
    client = module.get<ClientProxy>(getClientToken(serviceName));
  });

  afterEach(async () => {
    release?.();
    await Promise.all(apps.map(async (app) => app.close()));
    await cleanupStreams(nc, serviceName);
  });

  it('should be discoverable with an endpoint per handler', async () => {
    // When discovery asks for the service
    const [found, ...others] = await info();

    // Then it lists the handlers on their usual subjects
    expect(others).toHaveLength(0);
    expect(found).toMatchObject({ name: serviceName, ...service });
    expect(found!.endpoints).toHaveLength(5);
    expect(found!.endpoints).toContainEqual(
      expect.objectContaining({
        name: 'user-get',
        subject: `${internalName(serviceName)}.cmd.user.get`,
        metadata: { pattern: 'user.get' },
      }),
    );
    expect(found!.endpoints.map(({ name }) => name)).toContain('report-any');
  });

  it('should answer an unchanged client and count the request', async () => {
    // When a client sends a request
    await expect(firstValueFrom(client.send('user.get', { id: 7 }))).resolves.toEqual({ id: 7 });

    // Then the endpoint counted it
    const [replica] = await stats();

    expect(replica!.endpoints!.find(({ name }) => name === 'user-get')).toMatchObject({
      num_requests: 1,
      num_errors: 0,
    });
  });

  it('should report errors to this client, to any NATS client and in the statistics', async () => {
    // When a handler fails for a client of this library
    await expect(firstValueFrom(client.send('user.missing', {}))).rejects.toMatchObject({
      code: 404,
      message: 'User not found',
    });

    // Then a plain NATS client sees a service error
    const reply = await nc.request(`${internalName(serviceName)}.cmd.user.missing`, '{}');

    expect(reply.headers?.get('Nats-Service-Error-Code')).toBe('404');
    expect(reply.headers?.get('Nats-Service-Error')).toBe('User not found');

    // And both failures are counted
    const [replica] = await stats();

    expect(replica!.endpoints!.find(({ name }) => name === 'user-missing')).toMatchObject({
      num_requests: 2,
      num_errors: 2,
      last_error: '404:User not found',
    });
  });

  it('should answer once when an exact and a wildcard endpoint both match', async () => {
    // Given a caller that would see a second reply
    const replies: string[] = [];
    const inbox = `_INBOX.${serviceName}`;
    const sub = nc.subscribe(inbox, {
      callback: (_err, msg) => {
        replies.push(msg.string());
      },
    });

    // When ten requests match both endpoints
    for (let i = 0; i < 10; i += 1) {
      nc.publish(`${internalName(serviceName)}.cmd.report.daily`, '{}', { reply: inbox });
    }

    await new Promise((resolve) => setTimeout(resolve, 300));
    sub.unsubscribe();

    // Then the exact handler answered each of them once
    expect(replies).toEqual(Array.from({ length: 10 }, () => '"daily"'));
  });

  it('should share requests with a replica that is not a service yet', async () => {
    // Given a rollout with one replica on each side
    await startReplica();

    // When requests come in
    const ids = Array.from({ length: 40 }, (_, id) => id);
    const answers = await Promise.all(
      ids.map(async (id) => firstValueFrom(client.send<{ id: number }>('user.get', { id }))),
    );

    // Then each is handled exactly once, and not all by the service
    expect(answers).toEqual(ids.map((id) => ({ id })));
    expect(served).toBe(40);

    const [replica] = await stats();
    const counted = replica!.endpoints!.find(({ name }) => name === 'user-get')!.num_requests;

    expect(counted).toBeGreaterThan(0);
    expect(counted).toBeLessThan(40);
  });

  it('should finish a running request and leave discovery on shutdown', async () => {
    // Given a request in progress, sent from outside the app
    const answer = nc.request(`${internalName(serviceName)}.cmd.user.slow`, '{}', {
      timeout: 5_000,
    });

    await expect.poll(() => release).not.toBeNull();

    // When the app closes and the handler finishes afterwards
    const closing = apps[0]!.close();

    setTimeout(() => release?.(), 100);

    // Then the reply still goes out, and the service is gone
    expect((await answer).json()).toBe('done');
    await closing;
    await expect(info()).rejects.toThrow(/no responders/i);
  });

  it('should use the configured service name', async () => {
    // Given a service with a name of its own
    const name = `${serviceName}-api`;

    await startReplica({ version: '2.0.0', name });

    // When discovery asks for that name, Then it answers
    await expect(info(name)).resolves.toMatchObject([{ name, version: '2.0.0' }]);
  });
});
