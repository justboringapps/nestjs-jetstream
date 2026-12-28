import type { ConsumerInfo, JsMsg } from '@nats-io/jetstream';

import { createMock } from '@golevelup/ts-vitest';
import { beforeEach, describe, expect, it } from 'vitest';

import { StreamKind } from '../../../interfaces';
import { eventQueueKey } from '../../infrastructure/consumer-key';
import { maxDeliverOf, setMaxDeliver } from '../max-deliver';

const consumer = (name: string, maxDeliver: number): ConsumerInfo =>
  createMock<ConsumerInfo>({
    name,
    stream_name: 'events',
    config: { max_deliver: maxDeliver },
  });

const messageFrom = (name: string): JsMsg =>
  createMock<JsMsg>({ info: { stream: 'events', consumer: name } });

describe('delivery limits', () => {
  let sut: Map<string, number>;

  beforeEach(() => {
    sut = new Map();
  });

  it('should keep the limit of each event queue apart from the shared one', () => {
    // Given two consumers on one stream
    setMaxDeliver(sut, StreamKind.Event, consumer('shared', 3));
    setMaxDeliver(sut, eventQueueKey('sms'), consumer('sms', 10));

    // Then
    expect(maxDeliverOf(sut, messageFrom('shared'))).toBe(3);
    expect(maxDeliverOf(sut, messageFrom('sms'))).toBe(10);
  });

  it('should not apply the shared limit to an unlimited queue', () => {
    setMaxDeliver(sut, StreamKind.Event, consumer('shared', 3));
    setMaxDeliver(sut, eventQueueKey('sms'), consumer('sms', -1));

    expect(maxDeliverOf(sut, messageFrom('sms'))).toBe(0);
  });

  it('should forget the shared limit once it is lifted', () => {
    setMaxDeliver(sut, StreamKind.Event, consumer('shared', 3));
    setMaxDeliver(sut, StreamKind.Event, consumer('shared', -1));

    expect(maxDeliverOf(sut, messageFrom('shared'))).toBeUndefined();
  });
});
