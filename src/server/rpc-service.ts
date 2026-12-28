import { Svcm, type Service, type ServiceMsg } from '@nats-io/services';
import type { NatsConnection } from '@nats-io/transport-node';

import type { RpcServiceOptions } from '../interfaces';

const DEFAULT_ERROR_CODE = 500;

/** Payload fields read as the service error code, in order of precedence. */
const ERROR_CODE_FIELDS = ['code', 'statusCode', 'status'] as const;

/** What a NATS service is started from. */
export interface RpcServiceSetup {
  /** Name the service is discovered under. */
  readonly name: string;
  readonly config: RpcServiceOptions;
  readonly queue: string;
}

/** One `@MessagePattern` exposed as a service endpoint. */
export interface RpcServiceEndpoint {
  readonly pattern: string;
  readonly subject: string;
}

/** Start a service without endpoints; requests flow once {@link addRpcEndpoints} ran. */
export const startRpcService = async (
  nc: NatsConnection,
  { name, config, queue }: RpcServiceSetup,
): Promise<Service> =>
  new Svcm(nc).add({
    name: config.name ?? name,
    version: config.version,
    queue,
    ...(config.description === undefined ? {} : { description: config.description }),
    ...(config.metadata === undefined ? {} : { metadata: config.metadata }),
  });

/**
 * Add an endpoint per pattern. The original pattern goes into the endpoint's
 * metadata, since endpoint names allow neither dots nor wildcards.
 */
export const addRpcEndpoints = (
  service: Service,
  endpoints: readonly RpcServiceEndpoint[],
  handler: (msg: ServiceMsg) => Promise<void>,
): void => {
  const taken = new Set<string>();

  for (const { pattern, subject } of endpoints) {
    service.addEndpoint(uniqueEndpointName(pattern, taken), {
      subject,
      metadata: { pattern },
      handler: async (_err, msg) => handler(msg),
    });
  }
};

/** Turn a pattern into a valid endpoint name: `orders.*` becomes `orders-any`. */
export const endpointName = (pattern: string): string => {
  const name = pattern
    .split('.')
    .map((token) => {
      if (token === '*') return 'any';
      if (token === '>') return 'all';

      return token.replace(/[^\w-]+/gu, '_').replace(/^_+|_+$/gu, '');
    })
    .filter((token) => token !== '')
    .join('-');

  return name === '' ? 'endpoint' : name;
};

/** The code and description a serialized error carries in the NATS service error headers. */
export const describeServiceError = (
  payload: unknown,
): { readonly code: number; readonly description: string } => {
  if (typeof payload === 'string') return { code: DEFAULT_ERROR_CODE, description: payload };

  const fields = (typeof payload === 'object' && payload !== null ? payload : {}) as Record<
    string,
    unknown
  >;
  const code = ERROR_CODE_FIELDS.map((field) => fields[field]).find(Number.isInteger);

  return {
    code: (code as number | undefined) ?? DEFAULT_ERROR_CODE,
    description: typeof fields.message === 'string' ? fields.message : 'internal error',
  };
};

/** `a.b` and `a-b` share a name, and endpoint names must tell the statistics apart. */
const uniqueEndpointName = (pattern: string, taken: Set<string>): string => {
  const base = endpointName(pattern);
  let name = base;

  for (let suffix = 2; taken.has(name); suffix += 1) name = `${base}-${suffix}`;

  taken.add(name);

  return name;
};
