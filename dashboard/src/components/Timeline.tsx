import {
  useEffect,
  useEffectEvent,
  useRef,
  useState,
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
 * Thumb drag keeps a local preview and commits to the parent only on pointerup
 * so AmCharts/React are not updated every pointermove (that blanked the page).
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
  /** Local thumb position while dragging — avoids parent re-renders mid-drag. */
  const [dragPreview, setDragPreview] = useState<TimeRange | null>(null);

  const hidden = !fullRange || !viewRange || !(fullRange[1] > fullRange[0]);
  const visibleRange = dragPreview ?? viewRange;

  /** Stable pan callback for window listeners (advanced-effect-event-deps). */
  const panCommit = useEffectEvent((next: TimeRange) => {
    onPan(next, true);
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
      const rounded: TimeRange = [Math.round(next[0]), Math.round(next[1])];
      lastRangeRef.current = rounded;
      setDragPreview(rounded);
    }

    function onUp(event: PointerEvent): void {
      const drag = dragRef.current;
      if (!drag || event.pointerId !== drag.pointerId) {
        return;
      }
      dragRef.current = null;
      const latest = lastRangeRef.current;
      setDragPreview(null);
      if (latest) {
        panCommit(latest);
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

  if (hidden || !fullRange || !visibleRange) {
    return null;
  }

  const full: TimeRange = fullRange;
  const visible: TimeRange = visibleRange;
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

  function panDelta(deltaStart: number, deltaEnd: number): void {
    onPan(clampRange(full, v0 + deltaStart, v1 + deltaEnd), true);
  }

  function zoomBy(factor: number): void {
    const mid = liveEdge ? v1 : (v0 + v1) / 2;
    const nextSpan = Math.max(DAY_MS, Math.min(f1 - f0, (v1 - v0) * factor));
    const nextA = liveEdge ? v1 - nextSpan : mid - nextSpan / 2;
    onPan(clampRange(full, nextA, nextA + nextSpan), true);
  }

  function handleThumbDown(event: ReactPointerEvent<HTMLDivElement>): void {
    event.stopPropagation();
    const track = trackRef.current;
    if (!track || !viewRange) {
      return;
    }
    dragRef.current = {
      pointerId: event.pointerId,
      x0: event.clientX,
      trackWidth: track.clientWidth,
      v0: viewRange[0],
      v1: viewRange[1],
    };
    lastRangeRef.current = viewRange;
    event.currentTarget.setPointerCapture(event.pointerId);
  }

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
          panDelta(-step, -step);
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
          panDelta(step, step);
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
