import type { Service, ServiceMsg } from '@nats-io/services';

import { faker } from '@faker-js/faker';
import { createMock } from '@golevelup/ts-vitest';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { addRpcEndpoints, describeServiceError, endpointName } from '../rpc-service';

describe(endpointName, () => {
  it.each([
    ['ping', 'ping'],
    ['user.get-one', 'user-get-one'],
    ['orders.*', 'orders-any'],
    ['reports.>', 'reports-all'],
    ['{"cmd":"sum"}', 'cmd_sum'],
    ['::', 'endpoint'],
  ])('should name the pattern %s %s', (pattern, expected) => {
    expect(endpointName(pattern)).toBe(expected);
  });
});

describe(describeServiceError, () => {
  it.each([
    [
      { code: 404, message: 'Not found' },
      { code: 404, description: 'Not found' },
    ],
    [
      { statusCode: 422, message: 'Bad input' },
      { code: 422, description: 'Bad input' },
    ],
    [
      { status: 409, message: 'Taken' },
      { code: 409, description: 'Taken' },
    ],
    [
      { code: 'NOT_FOUND', message: 'Gone' },
      { code: 500, description: 'Gone' },
    ],
    ['User not found', { code: 500, description: 'User not found' }],
    [{ fields: ['email'] }, { code: 500, description: 'internal error' }],
    [null, { code: 500, description: 'internal error' }],
  ])('should describe %j', (payload, expected) => {
    expect(describeServiceError(payload)).toEqual(expected);
  });
});

describe(addRpcEndpoints, () => {
  afterEach(vi.resetAllMocks);

  it('should keep the pattern in the metadata and tell colliding names apart', () => {
    // Given two patterns that share an endpoint name
    const service = createMock<Service>();
    const subject = faker.lorem.word();

    // When both are added
    addRpcEndpoints(
      service,
      [
        { pattern: 'user.get', subject: `${subject}.user.get` },
        { pattern: 'user-get', subject: `${subject}.user-get` },
      ],
      vi.fn(),
    );

    // Then each has a name of its own
    expect(service.addEndpoint).toHaveBeenNthCalledWith(
      1,
      'user-get',
      expect.objectContaining({
        subject: `${subject}.user.get`,
        metadata: { pattern: 'user.get' },
      }),
    );
    expect(service.addEndpoint).toHaveBeenNthCalledWith(
      2,
      'user-get-2',
      expect.objectContaining({
        subject: `${subject}.user-get`,
        metadata: { pattern: 'user-get' },
      }),
    );
  });

  it('should hand each request to the handler', async () => {
    // Given an endpoint
    const service = createMock<Service>();
    const handler = vi.fn().mockResolvedValue(undefined);
    const msg = createMock<ServiceMsg>();

    addRpcEndpoints(service, [{ pattern: 'ping', subject: 'svc.cmd.ping' }], handler);

    // When a request arrives
    const options = service.addEndpoint.mock.calls[0]![1] as {
      handler(err: Error | null, request: ServiceMsg): Promise<void>;
    };

    await options.handler(null, msg);

    // Then the handler gets it
    expect(handler).toHaveBeenCalledExactlyOnceWith(msg);
  });
});
