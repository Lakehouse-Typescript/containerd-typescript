import { status } from '@grpc/grpc-js';
import type { Envelope } from './api.js';
import { filter } from './filters.js';
import { pack, unpack } from './protocol.js';
import { check, identifier, now, RpcError, type Handlers } from './common.js';

export class Events {
  private readonly listeners = new Set<(event: Envelope) => void>();
  publish(namespace: string, topic: string, name: string, value: object) {
    const prefix = name.startsWith('Image') ? 'containerd.services.images.v1.' : 'containerd.events.';
    this.forward({ namespace, topic, timestamp: now(), event: pack(prefix + name, value) });
  }
  forward(envelope: Envelope | null) {
    check(envelope?.timestamp && envelope.event, 'Event and timestamp are required');
    identifier(envelope.namespace);
    check(/^\/[a-zA-Z0-9_.-]+(?:\/[a-zA-Z0-9_.-]+)*$/.test(envelope.topic), 'Invalid event topic');
    for (const listener of this.listeners) listener(envelope);
  }
  handlers(): Handlers {
    const events = this;
    return {
      'Events.Publish': ({ topic, event }, { ns }) => {
        events.forward({ topic, event, namespace: ns, timestamp: now() });
        return {};
      },
      'Events.Forward': ({ envelope }) => {
        events.forward(envelope);
        return {};
      },
      async *'Events.Subscribe'({ filters }, { signal }) {
        const match = filter(filters);
        const queue: Envelope[] = [];
        let wake: (() => void) | undefined;
        let overflow = false;
        const notify = () => wake?.();
        function receive(envelope: Envelope) {
          let event: object | null = envelope.event;
          if (event && filters.some(f => f.includes('event.'))) {
            try {
              event = unpack(envelope.event!);
            } catch {
              /* Opaque events still match envelope filters. */
            }
          }
          if (!match({ ...envelope, event })) return;
          if (queue.length >= 256) overflow = true;
          else queue.push(envelope);
          notify();
        }
        events.listeners.add(receive);
        signal.addEventListener('abort', notify);
        try {
          while (!signal.aborted) {
            if (overflow) throw new RpcError(status.RESOURCE_EXHAUSTED, 'Event subscriber fell behind');
            if (queue.length) yield queue.shift()!;
            else
              await new Promise<void>(resolve => {
                wake = resolve;
              });
          }
        } finally {
          events.listeners.delete(receive);
          signal.removeEventListener('abort', notify);
        }
      },
    };
  }
}
