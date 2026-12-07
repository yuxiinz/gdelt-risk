import {
  startTransition,
  useEffect,
  useEffectEvent,
  useRef,
  type PointerEvent as ReactPointerEvent,
  type ReactElement,
} from "react";
import type { Alert, TimeRange } from "../api/types.ts";
import {
  clampRange,
  DAY_MS,
  isAtLatest,
  toUtcDay,
  type DashboardFilters,
} from "../state/dashboard.ts";

export type TimelineProps = {
  fullRange: TimeRange | null;
  viewRange: TimeRange | null;
  /** Overview (or window) alerts used for tick marks on the full history bar. */
  alerts: ReadonlyArray<Alert>;
  resolutionLabel: string;
  filters: Pick<DashboardFilters, "to">;
  /**
   * Apply a new view window. `debounceFetch` matches index.html `panTo`:
   * true schedules a debounced series refetch; false only redraws until mouseup.
   */
  onPan: (next: TimeRange, debounceFetch: boolean) => void;
};

type ThumbDrag = {
  pointerId: number;
  x0: number;
  trackWidth: number;
  v0: number;
  v1: number;
};

/**
 * History scrubber: pan thumb, click-jump, zoom, jump-to-latest.
 * Parity with `#timeline` / `renderTimeline` / `initTimeline` in index.html.
 */
export function Timeline({
  fullRange,
  viewRange,
  alerts,
  resolutionLabel,
  filters,
  onPan,
}: TimelineProps): ReactElement | null {
  const trackRef = useRef<HTMLDivElement | null>(null);
  const dragRef = useRef<ThumbDrag | null>(null);
  const lastRangeRef = useRef<TimeRange | null>(viewRange);
  lastRangeRef.current = viewRange;

  const hidden = !fullRange || !viewRange || !(fullRange[1] > fullRange[0]);

  /** Stable pan callback for window listeners (advanced-effect-event-deps). */
  const panDuringDrag = useEffectEvent((next: TimeRange, debounceFetch: boolean) => {
    onPan(next, debounceFetch);
  });

  /**
   * Global pointermove / pointerup while dragging the thumb.
   */
  useEffect(() => {
    function onMove(event: PointerEvent): void {
      const drag = dragRef.current;
      if (!drag || !fullRange || event.pointerId !== drag.pointerId) {
        return;
      }
      const [f0, f1] = fullRange;
      const dt = ((event.clientX - drag.x0) / Math.max(drag.trackWidth, 1)) * (f1 - f0);
      const next = clampRange(fullRange, drag.v0 + dt, drag.v1 + dt);
      lastRangeRef.current = next;
      startTransition(() => {
        panDuringDrag(next, false);
      });
    }

    function onUp(event: PointerEvent): void {
      const drag = dragRef.current;
      if (!drag || event.pointerId !== drag.pointerId) {
        return;
      }
      dragRef.current = null;
      const latest = lastRangeRef.current;
      if (latest) {
        panDuringDrag(latest, true);
      }
    }

    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    window.addEventListener("pointercancel", onUp);
    return () => {
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      window.removeEventListener("pointercancel", onUp);
    };
  }, [fullRange]);

  if (hidden || !fullRange || !viewRange) {
    return null;
  }

  // Local copies so nested handlers see narrowed TimeRange (not TimeRange | null).
  const full: TimeRange = fullRange;
  const visible: TimeRange = viewRange;
  const [f0, f1] = full;
  const [v0, v1] = visible;
  const span = f1 - f0;
  const leftPct = Math.max(0, ((v0 - f0) / span) * 100);
  const widthPct = Math.max(2, Math.min(100 - leftPct, ((v1 - v0) / span) * 100));
  const spanDays = Math.max(1, Math.round((v1 - v0) / DAY_MS));
  const info = `${toUtcDay(v0)} .. ${toUtcDay(Math.max(v0, v1 - 9e5))} (${spanDays}d · ${resolutionLabel})`;

  const atStart = v0 <= f0 + 9e5;
  const atEnd = v1 >= f1 - 9e5;
  const fullyZoomedOut = v1 - v0 >= f1 - f0 - 9e5;
  const fullyZoomedIn = v1 - v0 <= DAY_MS + 9e5;
  const liveEdge = isAtLatest(filters, full, visible);

  /**
   * Pan by a delta while optionally scheduling a fetch.
   */
  function panDelta(deltaStart: number, deltaEnd: number, debounceFetch: boolean): void {
    onPan(clampRange(full, v0 + deltaStart, v1 + deltaEnd), debounceFetch);
  }

  /**
   * Zoom around live edge (or mid-window) by a multiplicative span factor.
   */
  function zoomBy(factor: number): void {
    const mid = liveEdge ? v1 : (v0 + v1) / 2;
    const nextSpan = Math.max(DAY_MS, Math.min(f1 - f0, (v1 - v0) * factor));
    const nextA = liveEdge ? v1 - nextSpan : mid - nextSpan / 2;
    onPan(clampRange(full, nextA, nextA + nextSpan), true);
  }

  /**
   * Begin thumb drag; track width captured once for fractional mapping.
   */
  function handleThumbDown(event: ReactPointerEvent<HTMLDivElement>): void {
    event.stopPropagation();
    const track = trackRef.current;
    if (!track) {
      return;
    }
    dragRef.current = {
      pointerId: event.pointerId,
      x0: event.clientX,
      trackWidth: track.clientWidth,
      v0,
      v1,
    };
    event.currentTarget.setPointerCapture(event.pointerId);
  }

  /**
   * Click on the track (not the thumb) jumps the window so its center is under the pointer.
   * Tick marks use `pointer-events: none`, so they never become the event target.
   */
  function handleTrackDown(event: ReactPointerEvent<HTMLDivElement>): void {
    if (event.target !== event.currentTarget) {
      return;
    }
    const track = trackRef.current;
    if (!track) {
      return;
    }
    const box = track.getBoundingClientRect();
    const frac = Math.max(0, Math.min(1, (event.clientX - box.left) / box.width));
    const center = f0 + frac * (f1 - f0);
    const half = (v1 - v0) / 2;
    onPan(clampRange(full, center - half, center + half), true);
  }

  return (
    <div className="timeline" id="timeline">
      <button
        type="button"
        id="tl-prev"
        title="Scroll earlier"
        disabled={atStart}
        onClick={() => {
          const step = (v1 - v0) * 0.5;
          panDelta(-step, -step, true);
        }}
      >
        ‹
      </button>
      <div
        className="tl-track"
        id="tl-track"
        ref={trackRef}
        title="Drag window or click to jump in history"
        onPointerDown={handleTrackDown}
      >
        {alerts.map((alert) => {
          const t = Date.parse(alert.time);
          if (t < f0 || t > f1) {
            return null;
          }
          const left = ((t - f0) / span) * 100;
          return (
            <div
              key={`${alert.time}|${alert.location_id}|${alert.loc_variant}|${alert.signal}`}
              className="tl-tick"
              style={{ left: `${left.toFixed(2)}%` }}
            />
          );
        })}
        <div
          className="tl-thumb"
          id="tl-thumb"
          style={{ left: `${leftPct.toFixed(2)}%`, width: `${widthPct.toFixed(2)}%` }}
          onPointerDown={handleThumbDown}
        />
      </div>
      <button
        type="button"
        id="tl-next"
        title="Scroll later"
        disabled={atEnd}
        onClick={() => {
          const step = (v1 - v0) * 0.5;
          panDelta(step, step, true);
        }}
      >
        ›
      </button>
      <button
        type="button"
        id="tl-zin"
        title="Zoom in"
        disabled={fullyZoomedIn}
        onClick={() => {
          zoomBy(0.5);
        }}
      >
        +
      </button>
      <button
        type="button"
        id="tl-zout"
        title="Zoom out"
        disabled={fullyZoomedOut}
        onClick={() => {
          zoomBy(2.0);
        }}
      >
        −
      </button>
      <span className="tl-info" id="tl-info">
        {info}
      </span>
      <button
        type="button"
        id="tl-latest"
        title="Jump to latest"
        disabled={atEnd}
        onClick={() => {
          const windowSpan = v1 - v0;
          onPan(clampRange(full, f1 - windowSpan, f1), true);
        }}
      >
        Latest
      </button>
    </div>
  );
}
