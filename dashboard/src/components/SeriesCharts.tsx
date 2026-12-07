import type { ReactElement } from "react";
import type {
  Alert,
  LocationMeta,
  SeriesPoint,
  TimeRange,
  TrafficPoint,
} from "../api/types.ts";

/**
 * Props reserved for the AmCharts XY agent (`amcharts-xy` todo).
 * Shell keeps the three chart slots mounted with stable ids.
 */
export type SeriesChartsProps = {
  points: ReadonlyArray<SeriesPoint & { t: number }>;
  trafficPoints: ReadonlyArray<TrafficPoint & { t: number }>;
  alertsInView: ReadonlyArray<Alert>;
  viewRange: TimeRange | null;
  resolution: string;
  alertZ: number;
  signal: string | null;
  location: LocationMeta | null;
  selectedAlertKey: string | null;
  hoverT: number | null;
  onHover: (t: number | null) => void;
  onSelectAlert: (key: string) => void;
  onViewRangeChange: (next: TimeRange, debounceFetch: boolean) => void;
};

/**
 * Placeholder for the three AmCharts XY charts (z / level / traffic).
 * Ids `#c-z`, `#c-level`, `#c-traffic` match the legacy layout.
 */
export function SeriesCharts(props: SeriesChartsProps): ReactElement {
  // Props are wired by App for the AmCharts XY agent; stub keeps layout slots only.
  void props;
  return (
    <>
      <div className="chart" id="c-z" />
      <div className="chart" id="c-level" />
      <div className="chart" id="c-traffic" />
    </>
  );
}
