import type { ConsumerInfo, JsMsg } from '@nats-io/jetstream';

import type { ConsumerKey } from '../../interfaces';
import { queueOf } from '../infrastructure/consumer-key';

/** Neither name can hold a dot, so this never collides with a stream name. */
const queueEntry = (stream: string, consumer: string): string => `${stream}.${consumer}`;

/**
 * Record how often a consumer delivers a message. The limit goes under the
 * stream name, and for an event queue, which shares its stream, under both names.
 */
export const setMaxDeliver = (
  limits: Map<string, number>,
  key: ConsumerKey,
  info: ConsumerInfo,
): void => {
  const maxDeliver = info.config.max_deliver;
  const limited = maxDeliver !== undefined && maxDeliver > 0;

  if (queueOf(key) !== null) {
    // Unlimited is recorded too, or the shared consumer's limit would apply.
    limits.set(queueEntry(info.stream_name, info.name), limited ? maxDeliver : 0);
  } else if (limited) {
    limits.set(info.stream_name, maxDeliver);
  } else {
    limits.delete(info.stream_name);
  }
};

/** The delivery limit of the consumer a message came from. */
export const maxDeliverOf = (
  limits: ReadonlyMap<string, number>,
  { info }: JsMsg,
): number | undefined =>
  limits.get(queueEntry(info.stream, info.consumer)) ?? limits.get(info.stream);
