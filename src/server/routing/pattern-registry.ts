import { Logger } from '@nestjs/common';
import { MessageHandler } from '@nestjs/microservices';

import { ConfigErrorReason, JetstreamConfigError } from '../../errors';
import { MessageKind, StreamKind } from '../../interfaces';
import type {
  ConsumerKey,
  DeclaredSchedule,
  JetstreamModuleOptions,
  PatternsByKind,
  RegisteredHandler,
  RecurringScheduleSpec,
  ScheduleSpec,
} from '../../interfaces';
import { metadataKey } from '../../jetstream.constants';
import {
  assertLiteralSubject,
  isAtSchedule,
  JetstreamScheduleError,
  ScheduleErrorReason,
  validateScheduleSpec,
} from '../../schedule';
import { eventQueueKey, queueOf } from '../infrastructure/consumer-key';
import { NameResolver } from '../infrastructure/name-resolver';
import { coversOrEquals, subjectsOverlap } from '../infrastructure/subject-utils';

/** What a durable consumer name can hold; a dot would split it across subject tokens. */
const QUEUE_NAME = /^[\w-]+$/u;

/** Maps StreamKind to a human-readable label for logging. */
const HANDLER_LABELS: Record<StreamKind, string> = {
  [StreamKind.Broadcast]: StreamKind.Broadcast,
  [StreamKind.Ordered]: StreamKind.Ordered,
  [StreamKind.Event]: MessageKind.Event,
  [StreamKind.Command]: MessageKind.Rpc,
  [StreamKind.Schedule]: 'schedule',
};

/** The stream a handler consumes from, given its delivery flags. */
const resolveHandlerKind = (
  isScheduled: boolean,
  isBroadcast: boolean,
  isOrdered: boolean,
  isEvent: boolean,
): StreamKind => {
  if (isScheduled) return StreamKind.Schedule;
  if (isBroadcast) return StreamKind.Broadcast;
  if (isOrdered) return StreamKind.Ordered;
  if (isEvent) return StreamKind.Event;

  return StreamKind.Command;
};

/**
 * Registry mapping NATS subjects to NestJS message handlers.
 *
 * Handles subject normalization and categorization:
 * - Detects broadcast handlers via `extras.broadcast` metadata
 * - Normalizes full NATS subjects back to user-facing patterns
 * - Provides lists of patterns by category for stream/consumer setup
 */
export class PatternRegistry {
  private readonly logger = new Logger('Jetstream:PatternRegistry');
  private readonly registry = new Map<string, RegisteredHandler>();

  private readonly wildcardRegistry = new Map<string, RegisteredHandler>();

  // Cached after registerHandlers(); the registry is immutable from that point
  private cachedPatterns: PatternsByKind | null = null;
  private _hasEvents = false;
  private _hasCommands = false;
  private _hasBroadcasts = false;
  private _hasOrdered = false;
  private _hasSchedules = false;
  private _hasMetadata = false;

  public constructor(
    private readonly options: JetstreamModuleOptions,
    private readonly names: NameResolver,
  ) {}

  /**
   * Register all handlers from the NestJS strategy.
   *
   * @param handlers Map of pattern -> MessageHandler from `Server.getHandlers()`.
   */
  public registerHandlers(handlers: Map<string, MessageHandler>): void {
    // Startup retries reuse this instance after provisioning failures.
    this.registry.clear();
    this.wildcardRegistry.clear();
    this.cachedPatterns = null;
    this._hasEvents = false;
    this._hasCommands = false;
    this._hasBroadcasts = false;
    this._hasOrdered = false;
    this._hasSchedules = false;
    this._hasMetadata = false;

    for (const [pattern, handler] of handlers) {
      const extras = handler.extras as Record<string, unknown> | undefined;
      const isEvent = handler.isEventHandler ?? false;
      const isBroadcast = !!extras?.broadcast;
      const isOrdered = !!extras?.ordered;
      const rawSchedule: unknown = extras?.schedule;
      // `schedule: false` from JavaScript reads as no schedule rather than a malformed one.
      const isScheduled = rawSchedule !== undefined && rawSchedule !== false;
      const meta = extras?.meta as Record<string, unknown> | undefined;

      if (isBroadcast && isOrdered) {
        throw new JetstreamConfigError(
          ConfigErrorReason.ConflictingHandlerKinds,
          `Handler "${pattern}" cannot be both broadcast and ordered. Use one or the other.`,
        );
      }

      const declared = isScheduled
        ? this.declaredSchedule(pattern, rawSchedule, isEvent, isBroadcast || isOrdered)
        : undefined;

      const kind = resolveHandlerKind(isScheduled, isBroadcast, isOrdered, isEvent);
      const queue = this.declaredQueue(pattern, extras, kind);

      const fullSubject = this.names.subject(kind, pattern);
      const wildcard = this.validatePattern(pattern, fullSubject, kind);

      const entry: RegisteredHandler = {
        handler,
        pattern,
        isEvent: isEvent && !isOrdered,
        isBroadcast,
        isOrdered,
        isScheduled,
        ...(declared ? { schedule: declared } : {}),
        queue,
        meta,
      };

      this.registry.set(fullSubject, entry);
      if (wildcard) this.wildcardRegistry.set(fullSubject, entry);

      this.logger.debug(`Registered ${HANDLER_LABELS[kind]}: ${pattern} -> ${fullSubject}`);
    }

    this.assertQueuesApart();
    this.cachedPatterns = this.buildPatternsByKind();
    this._hasEvents = this.cachedPatterns.events.length > 0;
    this._hasCommands = this.cachedPatterns.commands.length > 0;
    this._hasBroadcasts = this.cachedPatterns.broadcasts.length > 0;
    this._hasOrdered = this.cachedPatterns.ordered.length > 0;
    this._hasSchedules = this.cachedPatterns.schedules.length > 0;
    this._hasMetadata = [...this.registry.values()].some((entry) => entry.meta !== undefined);
    this.logSummary();
  }

  /** Find handler for a full NATS subject. */
  public getHandler(subject: string): MessageHandler | null {
    return this.resolveEntry(subject)?.handler ?? null;
  }

  /**
   * Resolve the declared pattern and {@link StreamKind} for a full NATS subject.
   *
   * Returns `null` when the subject is not registered. The declared pattern is
   * the value the user passed to `@EventPattern`/`@MessagePattern`: stable and
   * bounded, suitable for use as a Prometheus label without cardinality risk.
   */
  public resolveDeclared(subject: string): { pattern: string; kind: StreamKind } | null {
    const entry = this.resolveEntry(subject);

    if (!entry) return null;

    return { pattern: entry.pattern, kind: this.resolveStreamKind(entry) };
  }

  /** The declared pattern for a full NATS subject, or the subject itself when no handler matches. */
  public declaredPattern(subject: string): string {
    return this.resolveEntry(subject)?.pattern ?? subject;
  }

  private validatePattern(pattern: string, fullSubject: string, kind: StreamKind): boolean {
    const tokens = pattern.split('.');

    const isInvalid = tokens.some(
      (token, index) =>
        !token || /[\s\0]/u.test(token) || (token === '>' && index !== tokens.length - 1),
    );

    if (isInvalid) {
      throw new JetstreamConfigError(
        ConfigErrorReason.InvalidHandlerPattern,
        `Invalid NATS handler pattern "${pattern}": tokens must be non-empty without whitespace, and > may only be the last token.`,
      );
    }

    if (tokens.some((token) => token.length > 1 && /[*>]/u.test(token))) {
      this.logger.warn(
        `Handler pattern "${pattern}" has * or > inside a token, which NATS matches literally. ` +
          'Only a whole token is a wildcard, e.g. "orders.*".',
      );
    }

    const wildcard = tokens.includes('*') || tokens.includes('>');

    if (wildcard) {
      const overlapping = [...this.wildcardRegistry.keys()].find((existing) =>
        subjectsOverlap(existing, fullSubject),
      );

      if (overlapping) {
        throw new JetstreamConfigError(
          ConfigErrorReason.AmbiguousHandlerPattern,
          `Overlapping wildcard handlers "${overlapping}" and "${fullSubject}".`,
        );
      }

      // Holders are `<schedulePrefix><subject>.<nuid>`; a filter over them would deliver,
      // and on a workqueue ack away, pending schedules.
      const holders = `${this.names.schedulePrefix(kind)}*.>`;

      if (kind !== StreamKind.Command && subjectsOverlap(fullSubject, holders)) {
        throw new JetstreamConfigError(
          ConfigErrorReason.InvalidHandlerPattern,
          `Wildcard handler "${fullSubject}" overlaps the schedule holder subjects "${holders}".`,
        );
      }
    }

    return wildcard;
  }

  private resolveEntry(subject: string): RegisteredHandler | undefined {
    const exact = this.registry.get(subject);

    if (exact) return exact;
    for (const [pattern, entry] of this.wildcardRegistry) {
      if (coversOrEquals(pattern, subject)) return entry;
    }

    return undefined;
  }

  /** Get all registered broadcast patterns (for consumer filter_subject setup). */
  public getBroadcastPatterns(): string[] {
    return this.getPatternsByKind().broadcasts.map((p) =>
      this.names.subject(StreamKind.Broadcast, p),
    );
  }

  /** Get registered event patterns as raw user-declared patterns. */
  public getEventPatterns(): string[] {
    return this.getPatternsByKind().events;
  }

  /** The durable consumers event handlers need, the shared one first. */
  public getEventConsumers(): ConsumerKey[] {
    const queues = new Set(this.eventEntries().map(({ queue }) => queue));
    const named = [...queues].filter((queue) => queue !== undefined);

    return [
      ...(queues.has(undefined) ? [StreamKind.Event] : []),
      ...named.toSorted().map((queue) => eventQueueKey(queue)),
    ];
  }

  /** Fully-qualified subjects of the handlers one event consumer serves. */
  public getEventSubjects(key: ConsumerKey): string[] {
    const wanted = queueOf(key) ?? undefined;

    return this.eventEntries()
      .filter(({ queue }) => queue === wanted)
      .map(({ pattern }) => this.names.subject(StreamKind.Event, pattern));
  }

  /** Get registered command patterns as raw user-declared patterns. */
  public getCommandPatterns(): string[] {
    return this.getPatternsByKind().commands;
  }

  public hasBroadcastHandlers(): boolean {
    return this._hasBroadcasts;
  }

  public hasRpcHandlers(): boolean {
    return this._hasCommands;
  }

  public hasEventHandlers(): boolean {
    return this._hasEvents;
  }

  public hasOrderedHandlers(): boolean {
    return this._hasOrdered;
  }

  public hasScheduleHandlers(): boolean {
    return this._hasSchedules;
  }

  /** Fully-qualified tick subjects of the handlers that receive schedules. */
  public getScheduleSubjects(): string[] {
    return this.getPatternsByKind().schedules.map((p) =>
      this.names.subject(StreamKind.Schedule, p),
    );
  }

  /** The schedules handlers declare, reconciled at boot. Dynamic-only handlers declare none. */
  public getDeclaredSchedules(): DeclaredSchedule[] {
    return [...this.registry.values()].flatMap((entry) =>
      entry.schedule ? [{ pattern: entry.pattern, spec: entry.schedule }] : [],
    );
  }

  /** Get fully-qualified NATS subjects for ordered handlers. */
  public getOrderedSubjects(): string[] {
    return this.getPatternsByKind().ordered.map((p) => this.names.subject(StreamKind.Ordered, p));
  }

  /** Check if any registered handler has metadata. */
  public hasMetadata(): boolean {
    return this._hasMetadata;
  }

  /**
   * Get handler metadata entries for KV publishing.
   *
   * Returns a map of KV key -> metadata object for all handlers that have `meta`.
   * Key format: `{serviceName}.{kind}.{pattern}`.
   */
  public getMetadataEntries(): Map<string, Record<string, unknown>> {
    const entries = new Map<string, Record<string, unknown>>();

    for (const entry of this.registry.values()) {
      if (!entry.meta) continue;

      const kind = this.resolveStreamKind(entry);
      const key = metadataKey(this.options.name, kind, entry.pattern);

      entries.set(key, entry.meta);
    }

    return entries;
  }

  /** Get patterns grouped by kind (cached after registration). */
  public getPatternsByKind(): PatternsByKind {
    const patterns = this.cachedPatterns ?? this.buildPatternsByKind();

    return {
      events: [...patterns.events],
      commands: [...patterns.commands],
      broadcasts: [...patterns.broadcasts],
      ordered: [...patterns.ordered],
      schedules: [...patterns.schedules],
    };
  }

  private buildPatternsByKind(): PatternsByKind {
    const events: string[] = [];
    const commands: string[] = [];
    const broadcasts: string[] = [];
    const ordered: string[] = [];
    const schedules: string[] = [];

    for (const entry of this.registry.values()) {
      if (entry.isScheduled) schedules.push(entry.pattern);
      else if (entry.isBroadcast) broadcasts.push(entry.pattern);
      else if (entry.isOrdered) ordered.push(entry.pattern);
      else if (entry.isEvent) events.push(entry.pattern);
      else commands.push(entry.pattern);
    }

    return { events, commands, broadcasts, ordered, schedules };
  }

  private resolveStreamKind(entry: RegisteredHandler): StreamKind {
    if (entry.isScheduled) return StreamKind.Schedule;
    if (entry.isBroadcast) return StreamKind.Broadcast;
    if (entry.isOrdered) return StreamKind.Ordered;
    if (entry.isEvent) return StreamKind.Event;

    return StreamKind.Command;
  }

  private eventEntries(): RegisteredHandler[] {
    return [...this.registry.values()].filter(
      (entry) => this.resolveStreamKind(entry) === StreamKind.Event,
    );
  }

  /** Validate a handler's queue extra; only workqueue events have a consumer to split. */
  private declaredQueue(
    pattern: string,
    extras: Record<string, unknown> | undefined,
    kind: StreamKind,
  ): string | undefined {
    const queue = extras?.queue;

    if (queue === undefined) return undefined;

    if (kind !== StreamKind.Event) {
      throw new JetstreamConfigError(
        ConfigErrorReason.ConflictingHandlerKinds,
        `Handler "${pattern}" has a queue; queues belong on workqueue @EventPattern handlers only, ` +
          'not on broadcast, ordered, scheduled or @MessagePattern ones.',
      );
    }

    if (typeof queue !== 'string' || !QUEUE_NAME.test(queue)) {
      throw new JetstreamConfigError(
        ConfigErrorReason.InvalidQueueName,
        `Handler "${pattern}" has queue ${JSON.stringify(queue)}; a queue name may only hold letters, digits, - and _.`,
      );
    }

    return queue;
  }

  /** Two consumers of a workqueue stream cannot share a subject: the server refuses the second. */
  private assertQueuesApart(): void {
    const entries = this.eventEntries();

    for (const [index, left] of entries.entries()) {
      const right = entries
        .slice(index + 1)
        .find(
          (other) => other.queue !== left.queue && subjectsOverlap(left.pattern, other.pattern),
        );

      if (right) {
        throw new JetstreamConfigError(
          ConfigErrorReason.AmbiguousHandlerPattern,
          `Handlers "${left.pattern}" and "${right.pattern}" share subjects but consume from different queues ` +
            `("${left.queue ?? 'default'}" and "${right.queue ?? 'default'}"). Put both in the same queue.`,
        );
      }
    }

    const unused = Object.keys(this.options.events?.queues ?? {}).filter(
      (queue) => !entries.some((entry) => entry.queue === queue),
    );

    if (unused.length > 0 && entries.length > 0) {
      this.logger.warn(`Event queues configured but used by no handler: ${unused.join(', ')}`);
    }
  }

  /** Validate a handler's schedule extra and return the schedule it declares, if any. */
  private declaredSchedule(
    pattern: string,
    schedule: unknown,
    isEvent: boolean,
    hasOtherDelivery: boolean,
  ): RecurringScheduleSpec | undefined {
    if (!isEvent) {
      throw new JetstreamConfigError(
        ConfigErrorReason.ScheduleOnMessagePattern,
        `Handler "${pattern}" has a schedule; schedules belong on @EventPattern only.`,
      );
    }

    if (hasOtherDelivery) {
      throw new JetstreamConfigError(
        ConfigErrorReason.ConflictingHandlerKinds,
        `Handler "${pattern}" cannot be both scheduled and broadcast or ordered. Use one or the other.`,
      );
    }

    assertLiteralSubject(pattern, ScheduleErrorReason.InvalidPattern);
    if (schedule === true) return undefined;

    if (typeof schedule !== 'object' || schedule === null) {
      throw new JetstreamScheduleError(
        ScheduleErrorReason.InvalidSpec,
        `Handler "${pattern}" has schedule ${JSON.stringify(schedule)}; expected a schedule spec or true.`,
      );
    }

    const spec = schedule as ScheduleSpec;

    // Declared schedules are re-created on every boot, so a one-shot would fire again each time.
    if (isAtSchedule(spec)) {
      throw new JetstreamScheduleError(
        ScheduleErrorReason.InvalidAt,
        `Handler "${pattern}" declares a one-shot schedule; create one-shot schedules with JetstreamClient.schedule().`,
      );
    }

    validateScheduleSpec(spec);

    return spec;
  }

  private logSummary(): void {
    const { events, commands, broadcasts, ordered, schedules } = this.getPatternsByKind();

    const parts = [
      `${commands.length} RPC`,
      `${events.length} events`,
      `${broadcasts.length} broadcasts`,
    ];

    if (ordered.length > 0) {
      parts.push(`${ordered.length} ordered`);
    }

    if (schedules.length > 0) {
      parts.push(`${schedules.length} scheduled`);
    }

    this.logger.log(`Registered handlers: ${parts.join(', ')}`);
  }
}
