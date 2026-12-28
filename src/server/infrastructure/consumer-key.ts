import { StreamKind } from '../../interfaces';
import type { ConsumerKey, EventQueueKey } from '../../interfaces';

const EVENT_QUEUE_PREFIX = `${StreamKind.Event}:` as const;

/** The key of the durable consumer behind one named event queue. */
export const eventQueueKey = (queue: string): EventQueueKey => `${EVENT_QUEUE_PREFIX}${queue}`;

/** The queue a key names, or `null` for the consumer of a whole kind. */
export const queueOf = (key: ConsumerKey): string | null =>
  key.startsWith(EVENT_QUEUE_PREFIX) ? key.slice(EVENT_QUEUE_PREFIX.length) : null;

/** The stream kind a consumer reads from. */
export const kindOf = (key: ConsumerKey): StreamKind =>
  queueOf(key) === null ? (key as StreamKind) : StreamKind.Event;
