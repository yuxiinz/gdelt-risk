import { useEffect } from "react";
import type { StreamAlert } from "./types.ts";

export type AlertStreamHandler = (alert: StreamAlert) => void;

/** Module-level EventSource so multiple subscribers share one connection (client-event-listeners). */
let sharedSource: EventSource | null = null;
const handlers = new Set<AlertStreamHandler>();

function dispatchAlert(raw: string): void {
  let parsed: StreamAlert;
  try {
    parsed = JSON.parse(raw) as StreamAlert;
  } catch {
    return;
  }
  for (const handler of handlers) {
    handler(parsed);
  }
}

function ensureSource(): void {
  if (sharedSource !== null) {
    return;
  }
  const source = new EventSource("/api/stream");
  sharedSource = source;
  source.addEventListener("alert", (event: Event) => {
    if (!(event instanceof MessageEvent) || typeof event.data !== "string") {
      return;
    }
    dispatchAlert(event.data);
  });
}

function maybeCloseSource(): void {
  if (handlers.size > 0 || sharedSource === null) {
    return;
  }
  sharedSource.close();
  sharedSource = null;
}

/**
 * Subscribe to `/api/stream` alert events. Returns an unsubscribe function.
 * The shared EventSource is created on first subscriber and closed when the last leaves.
 */
export function subscribeAlertStream(handler: AlertStreamHandler): () => void {
  handlers.add(handler);
  ensureSource();
  return () => {
    handlers.delete(handler);
    maybeCloseSource();
  };
}

/**
 * React hook: keep one SSE subscription for the lifetime of the component.
 * Handler identity should be stable (ref / useEffectEvent) if you mutate often.
 */
export function useAlertStream(handler: AlertStreamHandler): void {
  useEffect(() => subscribeAlertStream(handler), [handler]);
}
