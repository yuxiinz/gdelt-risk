import type { ReactElement } from "react";
import type { StatusResponse } from "../api/types.ts";
import { fmt, fmtTime } from "../state/dashboard.ts";

export type StatusBarProps = {
  status: StatusResponse | undefined;
  /** True while the first status payload has not arrived. */
  loading: boolean;
  errorMessage: string | null;
};

/**
 * Format a lag / age duration in seconds for the status strip.
 */
function formatAge(seconds: number): string {
  if (seconds >= 86400) {
    return `${Math.round(seconds / 86400)} d`;
  }
  if (seconds >= 3600) {
    return `${Math.round(seconds / 3600)} h`;
  }
  return `${Math.round(seconds / 60)} min`;
}

/**
 * Header status strip: latest batch, freshness, lag, scoring latency.
 * Parity with `renderStatus` in serving/static/index.html.
 */
export function StatusBar({ status, loading, errorMessage }: StatusBarProps): ReactElement {
  if (loading && !status) {
    return <div className="status">Loading…</div>;
  }
  if (errorMessage && !status) {
    return <div className="status">{errorMessage}</div>;
  }
  if (!status || !status.latest) {
    return <div className="status">No scored batches yet.</div>;
  }

  const stale = status.age_seconds != null && status.age_seconds > 2700;
  const ageText = status.age_seconds == null ? null : formatAge(status.age_seconds);
  const replay = status.lag_seconds != null && status.lag_seconds > 86400;
  const dotClass = stale || replay ? "dot stale" : "dot";

  return (
    <div className="status">
      <span>
        <span className={dotClass} />
        Latest batch <b>{fmtTime(status.latest)}</b>
      </span>
      {ageText != null ? (
        <span>
          {stale ? (
            <>
              Stale · updated <b>{ageText} ago</b>
            </>
          ) : (
            <>
              Updated <b>{ageText} ago</b>
            </>
          )}
        </span>
      ) : null}
      {status.lag_seconds != null ? (
        <span>
          {replay ? (
            "Replaying history"
          ) : (
            <>
              Batch lag <b>{Math.round(status.lag_seconds / 60)} min</b>
            </>
          )}
        </span>
      ) : null}
      {status.processing_ms_median != null ? (
        <span>
          Scoring <b>{fmt(status.processing_ms_median, 0)} ms</b> median per batch
        </span>
      ) : null}
      {status.batches_scored != null ? (
        <span>
          {status.batches_scored.toLocaleString()} batches live
          {status.bootstrap_until
            ? ` · history from batch up to ${status.bootstrap_until.slice(0, 8)}`
            : ""}
        </span>
      ) : (
        <span>Batch history (Atlas)</span>
      )}
    </div>
  );
}
