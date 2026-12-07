import {
  startTransition,
  useEffect,
  useEffectEvent,
  useRef,
  useState,
  type ReactElement,
} from "react";
import * as am5 from "@amcharts/amcharts5";
import * as am5xy from "@amcharts/amcharts5/xy";
import { useAmChart } from "@amcharts/amcharts5-react";
import type {
  Alert,
  LocationMeta,
  SeriesPoint,
  TimeRange,
  TrafficPoint,
} from "../api/types.ts";
import {
  alertKey,
  clampRange,
  DAY_MS,
  fmt,
  signalLabel,
  SNAP_MS,
} from "../state/dashboard.ts";

/** Risk-z plot height (legacy `#c-z`); extra px for DateAxis label band. */
const Z_HEIGHT = 196;
/** Long-run level plot height (legacy `#c-level`). */
const LEVEL_HEIGHT = 136;
/** PortWatch plot height (legacy `#c-traffic`). */
const TRAFFIC_HEIGHT = 156;
/** Clip extreme z values for axis scaling (parity with index.html). */
const Z_CLIP = 30;

/**
 * Compact "?" control that reveals chart help text on hover/focus.
 */
function ChartHelp({ text }: { text: string }): ReactElement {
  return (
    <span className="chart-help">
      <button type="button" className="chart-help-btn" aria-label={text}>
        ?
      </button>
      <span className="chart-help-tip" role="tooltip">
        {text}
      </span>
    </span>
  );
}

/**
 * Props wired by App (`shell-ui`). Keep this surface stable for pan/select/hover.
 * `fullRange` is optional so pan can clamp like the timeline scrubber.
 */
export type SeriesChartsProps = {
  points: ReadonlyArray<SeriesPoint & { t: number }>;
  trafficPoints: ReadonlyArray<TrafficPoint & { t: number }>;
  alertsInView: ReadonlyArray<Alert>;
  viewRange: TimeRange | null;
  /** Overview full history window; used to clamp chart pan/zoom. */
  fullRange?: TimeRange | null;
  resolution: string;
  alertZ: number;
  signal: string | null;
  location: LocationMeta | null;
  selectedAlertKey: string | null;
  hoverT: number | null;
  onHover: (t: number | null) => void;
  onSelectAlert: (key: string) => void;
  onViewRangeChange: (next: TimeRange, debounceFetch: boolean) => void;
  /** True while overview/detail SWR is fetching (kept previous data may still show). */
  seriesLoading?: boolean;
};

/** CSS-variable theme snapshot for AmCharts InterfaceColors / series strokes. */
type ChartTheme = {
  ink: string;
  ink2: string;
  ink3: string;
  grid: string;
  surface: string;
  s1: string;
  critical: string;
  shade: string;
  key: string;
};

/** XY point used by LineSeries (`valueX` / `valueY`). */
type DateValuePoint = {
  date: number;
  value: number | null;
};

/** Alert marker point with stable key for click → news. */
type AlertMarkerPoint = DateValuePoint & {
  key: string;
  selected: boolean;
  label: string;
};

/**
 * Narrow unknown AmCharts `dataContext` values to alert marker points.
 */
function isAlertMarkerPoint(value: unknown): value is AlertMarkerPoint {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const key = Reflect.get(value, "key");
  const date = Reflect.get(value, "date");
  const selected = Reflect.get(value, "selected");
  return (
    typeof key === "string" &&
    typeof date === "number" &&
    typeof selected === "boolean"
  );
}

/** Disruption band `[startMs, endMs)` for DateAxis ranges. */
type DisruptionBand = readonly [number, number];

type ChartDrag = {
  pointerId: number;
  x0: number;
  width: number;
  startT: number;
  endT: number;
  moved: boolean;
  /** Latest window during drag; committed to React only on pointerup. */
  pending: TimeRange | null;
};

type LineChartHandles = {
  chart: am5xy.XYChart;
  xAxis: am5xy.DateAxis<am5xy.AxisRenderer>;
  yAxis: am5xy.ValueAxis<am5xy.AxisRenderer>;
  series: am5xy.LineSeries[];
  cursor: am5xy.XYCursor;
  setWindow: (range: TimeRange) => void;
  setSeriesData: (seriesIndex: number, data: ReadonlyArray<DateValuePoint>) => void;
  setYDomain: (min: number, max: number) => void;
  setBands: (bands: ReadonlyArray<DisruptionBand>, fill: am5.Color) => void;
  setThreshold: (value: number | null, label: string, color: am5.Color) => void;
  setAlertMarkers: (
    markers: ReadonlyArray<AlertMarkerPoint>,
    colors: { critical: am5.Color; surface: am5.Color },
    onSelect: (key: string) => void,
  ) => void;
  /** Update selected ▲ styling/guides without `data.setAll` (keeps bullets clickable). */
  setAlertSelection: (selectedKey: string | null) => void;
  setStrokeColors: (colors: ReadonlyArray<am5.Color>, dashes?: ReadonlyArray<boolean>) => void;
  setInterfaceColors: (theme: ChartTheme) => void;
};

/**
 * Read a CSS custom property from `el` (falls back to `document.documentElement`).
 */
function readCssVar(name: string, el: Element | null): string {
  const target = el ?? document.documentElement;
  return getComputedStyle(target).getPropertyValue(name).trim();
}

/**
 * Snapshot theme tokens used by the three XY charts.
 */
function readChartTheme(el: Element | null): ChartTheme {
  const ink = readCssVar("--ink", el) || "#0b0b0b";
  const ink2 = readCssVar("--ink-2", el) || "#52514e";
  const ink3 = readCssVar("--ink-3", el) || "#8a8984";
  const grid = readCssVar("--grid", el) || "#e7e6e2";
  const surface = readCssVar("--surface", el) || "#fcfcfb";
  const s1 = readCssVar("--s1", el) || "#2a78d6";
  const critical = readCssVar("--critical", el) || "#d03b3b";
  const shade = readCssVar("--shade", el) || "rgba(236, 131, 90, 0.16)";
  const dark =
    window.matchMedia("(prefers-color-scheme: dark)").matches &&
    document.documentElement.getAttribute("data-theme") !== "light";
  return {
    ink,
    ink2,
    ink3,
    grid,
    surface,
    s1,
    critical,
    shade,
    key: [ink, ink2, grid, surface, s1, critical, shade, dark ? "d" : "l"].join("|"),
  };
}

/**
 * Parse a CSS color string into an AmCharts Color (hex or rgb/rgba).
 */
function cssToColor(raw: string): am5.Color {
  const trimmed = raw.trim();
  if (trimmed.startsWith("#")) {
    return am5.Color.fromString(trimmed);
  }
  if (trimmed.startsWith("rgb")) {
    return am5.Color.fromCSS(trimmed);
  }
  return am5.Color.fromString("#888888");
}

/**
 * Map series resolution to a DateAxis `baseInterval`.
 */
function baseIntervalFor(resolution: string): { timeUnit: "minute" | "hour" | "day"; count: number } {
  switch (resolution) {
    case "1h":
      return { timeUnit: "hour", count: 1 };
    case "6h":
      return { timeUnit: "hour", count: 6 };
    case "1D":
      return { timeUnit: "day", count: 1 };
    case "15min":
    default:
      return { timeUnit: "minute", count: 15 };
  }
}

/**
 * Merge contiguous disrupted daily PortWatch points into axis bands.
 */
function buildDisruptionBands(
  points: ReadonlyArray<TrafficPoint & { t: number }>,
): DisruptionBand[] {
  const bands: Array<[number, number]> = [];
  for (const point of points) {
    if (!point.disrupted) {
      continue;
    }
    const last = bands[bands.length - 1];
    if (last && point.t - last[1] <= DAY_MS) {
      last[1] = point.t + DAY_MS;
    } else {
      bands.push([point.t, point.t + DAY_MS]);
    }
  }
  return bands;
}

/**
 * Y-domain for risk z (clip extremes, keep threshold visible).
 */
function computeZDomain(
  points: ReadonlyArray<SeriesPoint & { t: number }>,
  viewRange: TimeRange,
  alertZ: number,
): { min: number; max: number } {
  const vis = points.filter((point) => point.t >= viewRange[0] && point.t <= viewRange[1]);
  const source = vis.length > 0 ? vis : points;
  const zs = source.map((point) => point.z).filter((value): value is number => value != null);
  const zMax = Math.max(alertZ + 1, Math.min(Z_CLIP, Math.max(...zs, 0) * 1.1));
  const zMin = Math.min(-2, ...zs);
  return { min: Number.isFinite(zMin) ? zMin : -2, max: Number.isFinite(zMax) ? zMax : alertZ + 1 };
}

/**
 * Subscribe to light/dark (and optional `data-theme`) so charts re-theme.
 */
function useChartTheme(hostRef: React.RefObject<HTMLElement | null>): ChartTheme {
  const [theme, setTheme] = useState<ChartTheme>(() => readChartTheme(null));

  useEffect(() => {
    const refresh = (): void => {
      setTheme(readChartTheme(hostRef.current));
    };
    refresh();
    const mq = window.matchMedia("(prefers-color-scheme: dark)");
    mq.addEventListener("change", refresh);
    const observer = new MutationObserver(refresh);
    observer.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ["data-theme", "class", "style"],
    });
    return () => {
      mq.removeEventListener("change", refresh);
      observer.disconnect();
    };
  }, [hostRef]);

  return theme;
}

/**
 * Build a themed XY line chart inside an AmCharts root.
 * Pan/zoom of the date window is driven externally via `setWindow` (legacy parity).
 */
function createLineChart(
  root: am5.Root,
  opts: {
    heightHint: number;
    baseInterval: { timeUnit: "minute" | "hour" | "day"; count: number };
    yMin: number;
    yMax: number;
    yNumberFormat: string;
    tipDigits: number;
    theme: ChartTheme;
    seriesSpecs: ReadonlyArray<{ name: string; color: string; dash?: boolean; width?: number }>;
  },
): LineChartHandles {
  root.setThemes([]);
  root.numberFormatter.set("numberFormat", opts.yNumberFormat);
  root.dateFormatter.setAll({
    dateFields: ["valueX"],
    dateFormat: "yyyy-MM-dd HH:mm",
  });

  const interfaceColors = root.interfaceColors;
  interfaceColors.setAll({
    grid: cssToColor(opts.theme.grid),
    text: cssToColor(opts.theme.ink3),
    alternativeText: cssToColor(opts.theme.ink),
    background: cssToColor(opts.theme.surface),
    alternativeBackground: cssToColor(opts.theme.ink),
  });

  const chart = root.container.children.push(
    am5xy.XYChart.new(root, {
      panX: false,
      panY: false,
      wheelX: "none",
      wheelY: "none",
      paddingLeft: 0,
      paddingRight: 8,
      paddingTop: 4,
      // Small chart padding; DateAxis `height` owns the label band (not this).
      paddingBottom: 8,
      layout: root.verticalLayout,
    }),
  );

  const xRenderer = am5xy.AxisRendererX.new(root, {
    minGridDistance: 70,
    minorGridEnabled: false,
  });
  xRenderer.labels.template.setAll({
    fontSize: 10,
    fill: cssToColor(opts.theme.ink3),
    paddingTop: 2,
    paddingBottom: 4,
  });
  xRenderer.grid.template.setAll({
    stroke: cssToColor(opts.theme.grid),
    strokeOpacity: 1,
  });

  const xAxis = chart.xAxes.push(
    am5xy.DateAxis.new(root, {
      baseInterval: opts.baseInterval,
      renderer: xRenderer,
      tooltip: am5.Tooltip.new(root, {}),
      strictMinMax: true,
      maxDeviation: 0,
      // Fixed axis band so date labels fit inside the chart (paddingBottom alone
      // only added empty space below the axis; bottomAxesH stayed ~17px).
      height: 36,
    }),
  );

  const yRenderer = am5xy.AxisRendererY.new(root, {
    minGridDistance: 28,
  });
  yRenderer.labels.template.setAll({
    fontSize: 10,
    fill: cssToColor(opts.theme.ink3),
  });
  yRenderer.grid.template.setAll({
    stroke: cssToColor(opts.theme.grid),
    strokeOpacity: 1,
  });

  const yAxis = chart.yAxes.push(
    am5xy.ValueAxis.new(root, {
      renderer: yRenderer,
      min: opts.yMin,
      max: opts.yMax,
      strictMinMax: true,
      extraMax: 0,
      extraMin: 0,
    }),
  );

  const cursor = chart.set(
    "cursor",
    am5xy.XYCursor.new(root, {
      behavior: "none",
      xAxis,
    }),
  );
  cursor.lineY.set("visible", false);
  cursor.lineX.setAll({
    stroke: cssToColor(opts.theme.ink3),
    strokeOpacity: 0.85,
  });

  const seriesList: am5xy.LineSeries[] = [];
  for (const spec of opts.seriesSpecs) {
    const series = chart.series.push(
      am5xy.LineSeries.new(root, {
        name: spec.name,
        xAxis,
        yAxis,
        valueXField: "date",
        valueYField: "value",
        connect: false,
        tooltip: am5.Tooltip.new(root, {
          labelText: `${spec.name}: {valueY}`,
          pointerOrientation: "horizontal",
        }),
      }),
    );
    series.strokes.template.setAll({
      strokeWidth: spec.width ?? 2,
      stroke: cssToColor(spec.color),
      strokeDasharray: spec.dash ? [4, 3] : undefined,
    });
    series.fills.template.set("visible", false);
    series.set("snapTooltip", true);
    seriesList.push(series);
  }

  cursor.set("snapToSeries", seriesList);

  let thresholdRange: am5.DataItem<am5xy.IValueAxisDataItem> | null = null;
  let alertSeries: am5xy.LineSeries | null = null;
  const bandItems: Array<am5.DataItem<am5xy.IDateAxisDataItem>> = [];
  const alertGuideItems: Array<am5.DataItem<am5xy.IDateAxisDataItem>> = [];
  const alertSelectRef: { current: ((key: string) => void) | null } = { current: null };
  const alertColorsRef: {
    current: { critical: am5.Color; surface: am5.Color } | null;
  } = { current: null };
  const selectedAlertKeyRef: { current: string | null } = { current: null };
  const alertMarkerSigRef: { current: string } = { current: "" };
  let lastAlertMarkers: AlertMarkerPoint[] = [];

  /** Skip updates after useAmChart disposes the root (avoids "Template is disposed"). */
  function alive(): boolean {
    return !root.isDisposed();
  }

  /**
   * Stable fingerprint of marker identity (not selection) so selection-only
   * updates can skip `data.setAll` and avoid destroying clickable bullets.
   */
  function markerStructureSig(markers: ReadonlyArray<AlertMarkerPoint>): string {
    return markers.map((marker) => `${marker.key}@${marker.date}`).join("|");
  }

  /**
   * Draw/clear the dashed vertical guide for the selected alert.
   */
  function rebuildAlertGuides(selectedKey: string | null): void {
    if (!alive()) {
      return;
    }
    for (const item of alertGuideItems) {
      xAxis.axisRanges.removeValue(item);
    }
    alertGuideItems.length = 0;
    const colors = alertColorsRef.current;
    if (!selectedKey || !colors) {
      return;
    }
    const selected = lastAlertMarkers.find((marker) => marker.key === selectedKey);
    if (!selected) {
      return;
    }
    const guide = xAxis.makeDataItem({ value: selected.date });
    const range = xAxis.createAxisRange(guide);
    const grid = range.get("grid");
    if (grid) {
      grid.setAll({
        stroke: colors.critical,
        strokeWidth: 1.2,
        strokeDasharray: [3, 2],
        strokeOpacity: 1,
      });
    }
    const axisFill = range.get("axisFill");
    if (axisFill) {
      axisFill.set("visible", false);
    }
    alertGuideItems.push(guide);
  }

  const handles: LineChartHandles = {
    chart,
    xAxis,
    yAxis,
    series: seriesList,
    cursor,
    setWindow(range: TimeRange): void {
      if (!alive()) {
        return;
      }
      // Only set absolute min/max. Calling zoom() every pan frame can hang/crash AmCharts.
      xAxis.setAll({
        min: range[0],
        max: range[1],
        strictMinMax: true,
      });
    },
    setSeriesData(seriesIndex: number, data: ReadonlyArray<DateValuePoint>): void {
      if (!alive()) {
        return;
      }
      const series = seriesList[seriesIndex];
      if (!series || series.isDisposed()) {
        return;
      }
      series.data.setAll([...data]);
    },
    setYDomain(min: number, max: number): void {
      if (!alive()) {
        return;
      }
      yAxis.setAll({ min, max });
    },
    setBands(bands: ReadonlyArray<DisruptionBand>, fill: am5.Color): void {
      if (!alive()) {
        return;
      }
      for (const item of bandItems) {
        xAxis.axisRanges.removeValue(item);
      }
      bandItems.length = 0;
      for (const band of bands) {
        const item = xAxis.makeDataItem({
          value: band[0],
          endValue: band[1],
        });
        const range = xAxis.createAxisRange(item);
        const axisFill = range.get("axisFill");
        if (axisFill) {
          axisFill.setAll({
            visible: true,
            fill,
            fillOpacity: 0.35,
          });
        }
        const grid = range.get("grid");
        if (grid) {
          grid.set("visible", false);
        }
        bandItems.push(item);
      }
    },
    setThreshold(value: number | null, label: string, color: am5.Color): void {
      if (!alive()) {
        return;
      }
      if (thresholdRange) {
        yAxis.axisRanges.removeValue(thresholdRange);
        thresholdRange = null;
      }
      if (value == null) {
        return;
      }
      const item = yAxis.makeDataItem({ value });
      const range = yAxis.createAxisRange(item);
      const grid = range.get("grid");
      if (grid) {
        grid.setAll({
          stroke: color,
          strokeOpacity: 0.9,
          strokeDasharray: [4, 3],
          strokeWidth: 1,
        });
      }
      const rangeLabel = range.get("label");
      if (rangeLabel) {
        rangeLabel.setAll({
          text: label,
          fill: color,
          fontSize: 10,
          centerX: am5.p0,
          x: 4,
          dy: -4,
          background: am5.RoundedRectangle.new(root, {
            fill: cssToColor(opts.theme.surface),
            fillOpacity: 0.85,
          }),
        });
      }
      thresholdRange = item;
    },
    setAlertMarkers(markers, colors, onSelect): void {
      if (!alive()) {
        return;
      }
      const structureSig = markerStructureSig(markers);
      const structureChanged = structureSig !== alertMarkerSigRef.current;
      const recreatingSeries = !alertSeries || alertSeries.isDisposed();
      alertSelectRef.current = onSelect;
      alertColorsRef.current = colors;
      lastAlertMarkers = markers.map((marker) => ({ ...marker }));
      selectedAlertKeyRef.current =
        markers.find((marker) => marker.selected)?.key ?? selectedAlertKeyRef.current;

      if (recreatingSeries) {
        alertSeries = chart.series.push(
          am5xy.LineSeries.new(root, {
            name: "alerts",
            xAxis,
            yAxis,
            valueXField: "date",
            valueYField: "value",
            connect: false,
          }),
        );
        alertSeries.strokes.template.set("visible", false);
        alertSeries.fills.template.set("visible", false);
        alertSeries.bullets.push((_root, _series, dataItem) => {
          if (!alive()) {
            return am5.Bullet.new(root, { sprite: am5.Container.new(root, {}) });
          }
          const context = dataItem.dataContext;
          const activeColors = alertColorsRef.current;
          const markerKey = isAlertMarkerPoint(context) ? context.key : null;
          const markerLabel = isAlertMarkerPoint(context) ? context.label : "Alert";
          const alertTooltip = am5.Tooltip.new(root, {
            getFillFromSprite: false,
            getStrokeFromSprite: false,
            autoTextColor: false,
            keepTargetHover: true,
            pointerOrientation: "vertical",
            labelText: markerLabel,
          });
          alertTooltip.get("background")?.setAll({
            fill: activeColors?.critical ?? cssToColor("#d03b3b"),
            fillOpacity: 0.95,
            strokeOpacity: 0,
          });
          alertTooltip.label.setAll({
            fill: am5.color(0xffffff),
            fontSize: 11,
            interactive: true,
          });
          const triangle = am5.Triangle.new(root, {
            width: 10,
            height: 8,
            fill: activeColors?.critical ?? cssToColor("#d03b3b"),
            stroke: activeColors?.surface ?? cssToColor("#fcfcfb"),
            strokeWidth: 2,
            centerX: am5.p50,
            centerY: am5.p50,
            cursorOverStyle: "pointer",
            tooltip: alertTooltip,
          });
          // Selection size via adapters — survives without data.setAll remounts.
          triangle.adapters.add("width", () =>
            markerKey != null && selectedAlertKeyRef.current === markerKey ? 12 : 10,
          );
          triangle.adapters.add("height", () =>
            markerKey != null && selectedAlertKeyRef.current === markerKey ? 10 : 8,
          );
          /**
           * Select the alert for this bullet (triangle or interactive tooltip).
           */
          function selectFromMarker(): void {
            if (markerKey) {
              alertSelectRef.current?.(markerKey);
            }
          }
          triangle.events.on("pointerdown", (ev) => {
            // Keep React chart-pan from treating this as a pan start.
            const nativeEvent = ev.originalEvent;
            if (
              nativeEvent !== null &&
              typeof nativeEvent === "object" &&
              "stopPropagation" in nativeEvent &&
              typeof nativeEvent.stopPropagation === "function"
            ) {
              nativeEvent.stopPropagation();
            }
          });
          triangle.events.on("click", () => {
            selectFromMarker();
          });
          alertTooltip.events.on("click", () => {
            selectFromMarker();
          });
          alertTooltip.label.events.on("click", () => {
            selectFromMarker();
          });
          return am5.Bullet.new(root, {
            locationY: 0,
            sprite: triangle,
          });
        });
      }

      if ((structureChanged || recreatingSeries) && alertSeries) {
        alertMarkerSigRef.current = structureSig;
        alertSeries.data.setAll(markers.map((marker) => ({ ...marker })));
      }
      rebuildAlertGuides(selectedAlertKeyRef.current);
    },
    setAlertSelection(selectedKey): void {
      if (!alive()) {
        return;
      }
      selectedAlertKeyRef.current = selectedKey;
      rebuildAlertGuides(selectedKey);
      if (alertSeries && !alertSeries.isDisposed()) {
        alertSeries.markDirty();
        alertSeries.bulletsContainer.children.each((child) => {
          child.markDirty();
        });
      }
    },
    setStrokeColors(colors, dashes): void {
      if (!alive()) {
        return;
      }
      seriesList.forEach((series, index) => {
        const color = colors[index];
        if (!color || series.isDisposed()) {
          return;
        }
        series.strokes.template.setAll({
          stroke: color,
          strokeDasharray: dashes?.[index] ? [4, 3] : undefined,
        });
      });
      if (!cursor.isDisposed()) {
        cursor.lineX.set("stroke", cssToColor(opts.theme.ink3));
      }
    },
    setInterfaceColors(nextTheme: ChartTheme): void {
      if (!alive()) {
        return;
      }
      interfaceColors.setAll({
        grid: cssToColor(nextTheme.grid),
        text: cssToColor(nextTheme.ink3),
        alternativeText: cssToColor(nextTheme.ink),
        background: cssToColor(nextTheme.surface),
        alternativeBackground: cssToColor(nextTheme.ink),
      });
      xRenderer.labels.template.set("fill", cssToColor(nextTheme.ink3));
      yRenderer.labels.template.set("fill", cssToColor(nextTheme.ink3));
      xRenderer.grid.template.set("stroke", cssToColor(nextTheme.grid));
      yRenderer.grid.template.set("stroke", cssToColor(nextTheme.grid));
      if (!cursor.isDisposed()) {
        cursor.lineX.set("stroke", cssToColor(nextTheme.ink3));
      }
    },
  };

  void opts.heightHint;
  void opts.tipDigits;

  return handles;
}

/**
 * Attach cursor → hover time reporting for a chart.
 */
function wireCursorHover(
  handles: LineChartHandles,
  onHover: (t: number | null) => void,
): void {
  const { cursor, xAxis, chart } = handles;
  cursor.events.on("cursormoved", () => {
    if (cursor.isDisposed() || xAxis.isDisposed()) {
      return;
    }
    const position = cursor.getPrivate("positionX");
    if (position == null) {
      onHover(null);
      return;
    }
    const axisPos = xAxis.toAxisPosition(position);
    const value = xAxis.positionToValue(axisPos);
    if (!Number.isFinite(value)) {
      onHover(null);
      return;
    }
    onHover(value);
  });
  chart.plotContainer.events.on("pointerout", () => {
    if (chart.isDisposed()) {
      return;
    }
    onHover(null);
  });
}

/**
 * Three stacked AmCharts XY charts: risk z, long-run level %, PortWatch traffic.
 * Shared cursor via `syncWith`; pan/wheel updates `viewRange` through callbacks.
 */
export function SeriesCharts({
  points,
  trafficPoints,
  alertsInView,
  viewRange,
  fullRange = null,
  resolution,
  alertZ,
  signal,
  location,
  selectedAlertKey,
  hoverT,
  onHover,
  onSelectAlert,
  onViewRangeChange,
  seriesLoading = false,
}: SeriesChartsProps): ReactElement {
  const hostRef = useRef<HTMLDivElement | null>(null);
  const theme = useChartTheme(hostRef);
  const selectedAlertKeyLiveRef = useRef(selectedAlertKey);
  selectedAlertKeyLiveRef.current = selectedAlertKey;
  const dragRef = useRef<ChartDrag | null>(null);
  const viewRangeRef = useRef<TimeRange | null>(viewRange);
  const fullRangeRef = useRef<TimeRange | null>(fullRange);
  const callbacksRef = useRef({
    onHover,
    onSelectAlert,
    onViewRangeChange,
  });

  // hoverT is owned by App for parity; charts drive it via onHover (AmCharts cursor).
  void hoverT;

  const signalName = signal ? signalLabel(signal) : "signal";
  const trafficNoun = location?.kind === "port" ? "port calls" : "transits";
  const smoothDays = location?.smooth_days ?? 3;
  const hasTraffic = trafficPoints.length > 0;
  const snapMs = SNAP_MS[resolution] ?? 9e5;

  useEffect(() => {
    viewRangeRef.current = viewRange;
    fullRangeRef.current = fullRange;
    callbacksRef.current = { onHover, onSelectAlert, onViewRangeChange };
  }, [viewRange, fullRange, onHover, onSelectAlert, onViewRangeChange]);

  /**
   * Apply a shifted/zoomed window, clamping to `fullRange` when available.
   */
  function applyPan(nextA: number, nextB: number, debounceFetch: boolean): void {
    const full = fullRangeRef.current;
    const next: TimeRange = full ? clampRange(full, nextA, nextB) : [nextA, nextB];
    startTransition(() => {
      callbacksRef.current.onViewRangeChange(next, debounceFetch);
    });
  }

  // Remount only when series shape changes — not on theme.key (that disposed templates mid-drag).
  const zSetup = useAmChart(
    (root) => {
      const handles = createLineChart(root, {
        heightHint: Z_HEIGHT,
        baseInterval: baseIntervalFor(resolution),
        yMin: -2,
        yMax: alertZ + 1,
        yNumberFormat: "#.##",
        tipDigits: 2,
        theme,
        seriesSpecs: [{ name: "z", color: theme.s1 }],
      });
      wireCursorHover(handles, (t) => {
        callbacksRef.current.onHover(t);
      });
      return handles;
    },
    [resolution],
  );

  const levelSetup = useAmChart(
    (root) => {
      const handles = createLineChart(root, {
        heightHint: LEVEL_HEIGHT,
        baseInterval: baseIntervalFor(resolution),
        yMin: 0,
        yMax: 100,
        yNumberFormat: "#'%'",
        tipDigits: 0,
        theme,
        seriesSpecs: [{ name: "level", color: theme.ink }],
      });
      wireCursorHover(handles, (t) => {
        callbacksRef.current.onHover(t);
      });
      return handles;
    },
    [resolution],
  );

  const trafficSetup = useAmChart(
    (root) => {
      const handles = createLineChart(root, {
        heightHint: TRAFFIC_HEIGHT,
        baseInterval: { timeUnit: "day", count: 1 },
        yMin: 0,
        yMax: 1,
        yNumberFormat: "#.",
        tipDigits: 0,
        theme,
        seriesSpecs: [
          { name: `${smoothDays}-day mean`, color: theme.ink },
          { name: "baseline", color: theme.ink2, dash: true, width: 1.5 },
        ],
      });
      wireCursorHover(handles, (t) => {
        callbacksRef.current.onHover(t);
      });
      return handles;
    },
    [smoothDays, hasTraffic],
  );

  /** Sync vertical cursors across mounted charts. */
  useEffect(() => {
    const cursors: am5xy.XYCursor[] = [];
    if (zSetup.result) {
      cursors.push(zSetup.result.cursor);
    }
    if (levelSetup.result) {
      cursors.push(levelSetup.result.cursor);
    }
    if (hasTraffic && trafficSetup.result) {
      cursors.push(trafficSetup.result.cursor);
    }
    for (const cursor of cursors) {
      const others = cursors.filter((item) => item !== cursor);
      cursor.set("syncWith", others);
    }
  }, [zSetup.result, levelSetup.result, trafficSetup.result, hasTraffic]);

  /** Date-window only — no marker rebuilds (those crashed AmCharts mid-drag). */
  useEffect(() => {
    if (!viewRange) {
      return;
    }
    zSetup.result?.setWindow(viewRange);
    levelSetup.result?.setWindow(viewRange);
    if (hasTraffic) {
      trafficSetup.result?.setWindow(viewRange);
    }
  }, [zSetup.result, levelSetup.result, trafficSetup.result, viewRange, hasTraffic]);

  /**
   * Push series + alert marker *data* when points/alerts/theme change.
   * Selection is handled separately so clicks are not killed by data.setAll.
   */
  useEffect(() => {
    const z = zSetup.result;
    const level = levelSetup.result;
    if (!z || !level) {
      return;
    }

    const domainRange: TimeRange =
      viewRangeRef.current ??
      (points.length > 0
        ? [points[0]?.t ?? 0, points[points.length - 1]?.t ?? 0]
        : [0, 1]);
    const zDomain = computeZDomain(points, domainRange, alertZ);
    z.setYDomain(zDomain.min, zDomain.max);
    z.setSeriesData(
      0,
      points.map((point) => ({ date: point.t, value: point.z })),
    );
    z.setThreshold(alertZ, `alert threshold z = ${alertZ}`, cssToColor(theme.ink2));
    z.setInterfaceColors(theme);
    z.setStrokeColors([cssToColor(theme.s1)]);

    const window = viewRangeRef.current;
    const markers: AlertMarkerPoint[] = alertsInView
      .filter((alert) => {
        if (!window) {
          return true;
        }
        const t = Date.parse(alert.time);
        return t >= window[0] && t < window[1];
      })
      .map((alert) => {
        const key = alertKey(alert);
        return {
          date: Date.parse(alert.time),
          value: alert.z ?? alertZ,
          key,
          // Selection visuals come from setAlertSelection / selectedAlertKeyRef.
          selected: false,
          label: `Alert, z ${fmt(alert.z)} · click for news`,
        };
      });
    z.setAlertMarkers(
      markers,
      { critical: cssToColor(theme.critical), surface: cssToColor(theme.surface) },
      (key) => {
        callbacksRef.current.onSelectAlert(key);
      },
    );
    // Re-apply selection after marker structure refresh (ref avoids dep churn).
    z.setAlertSelection(selectedAlertKeyLiveRef.current);

    level.setYDomain(0, 100);
    level.setSeriesData(
      0,
      points.map((point) => ({ date: point.t, value: point.level_pct })),
    );
    level.setInterfaceColors(theme);
    level.setStrokeColors([cssToColor(theme.ink)]);
  }, [zSetup.result, levelSetup.result, points, alertZ, alertsInView, theme]);

  /** Selection-only path — no series data.setAll. */
  useEffect(() => {
    zSetup.result?.setAlertSelection(selectedAlertKey);
  }, [zSetup.result, selectedAlertKey]);

  /** PortWatch series + disruption bands (data/theme; window is separate). */
  useEffect(() => {
    const traffic = trafficSetup.result;
    if (!traffic || !hasTraffic) {
      return;
    }
    const tMax = Math.max(
      1,
      ...trafficPoints.map((point) => Math.max(point.transits ?? 0, point.baseline ?? 0)),
    );
    traffic.setYDomain(0, tMax * 1.1);
    traffic.setSeriesData(
      0,
      trafficPoints.map((point) => ({ date: point.t, value: point.smooth })),
    );
    traffic.setSeriesData(
      1,
      trafficPoints.map((point) => ({ date: point.t, value: point.baseline })),
    );
    traffic.setBands(buildDisruptionBands(trafficPoints), cssToColor(theme.shade));
    traffic.setInterfaceColors(theme);
    traffic.setStrokeColors([cssToColor(theme.ink), cssToColor(theme.ink2)], [false, true]);
  }, [trafficSetup.result, trafficPoints, hasTraffic, theme]);

  const showCharts = Boolean(viewRange && points.length > 0);
  const showSeriesLoading = seriesLoading || (!showCharts && Boolean(location));

  /**
   * Live DateAxis window during drag (React state commits only on pointerup).
   */
  function applyLiveWindow(next: TimeRange): void {
    viewRangeRef.current = next;
    zSetup.result?.setWindow(next);
    levelSetup.result?.setWindow(next);
    if (hasTraffic) {
      trafficSetup.result?.setWindow(next);
    }
  }

  /**
   * Drag-pan on chart plots. Uses window move/up (no setPointerCapture) so
   * AmCharts canvas hits still pan, while clicks without movement keep ▲ selectable.
   */
  const onChartPointerDown = useEffectEvent((event: PointerEvent) => {
    if (event.button !== 0) {
      return;
    }
    const range = viewRangeRef.current;
    const target = event.currentTarget;
    if (!range || !(target instanceof HTMLElement)) {
      return;
    }
    dragRef.current = {
      pointerId: event.pointerId,
      x0: event.clientX,
      width: target.clientWidth || 600,
      startT: range[0],
      endT: range[1],
      moved: false,
      pending: null,
    };
  });

  const onChartPointerMove = useEffectEvent((event: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || event.pointerId !== drag.pointerId) {
      return;
    }
    const dx = event.clientX - drag.x0;
    if (!drag.moved && Math.abs(dx) < 5) {
      return;
    }
    drag.moved = true;
    const shift = -(dx / Math.max(drag.width, 1)) * (drag.endT - drag.startT);
    const full = fullRangeRef.current;
    const raw: TimeRange = [drag.startT + shift, drag.endT + shift];
    const next: TimeRange = full
      ? clampRange(full, Math.round(raw[0]), Math.round(raw[1]))
      : [Math.round(raw[0]), Math.round(raw[1])];
    drag.pending = next;
    applyLiveWindow(next);
  });

  const onChartPointerUp = useEffectEvent((event: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || event.pointerId !== drag.pointerId) {
      return;
    }
    const pending = drag.pending;
    dragRef.current = null;
    if (drag.moved && pending) {
      callbacksRef.current.onViewRangeChange(pending, true);
    }
  });

  /**
   * Wheel: horizontal / shift+wheel pans; vertical wheel zooms the date window.
   * Non-passive native listener — React's onWheel is passive.
   */
  const onChartWheel = useEffectEvent((event: WheelEvent) => {
    const range = viewRangeRef.current;
    if (!range) {
      return;
    }
    const target = event.currentTarget;
    if (!(target instanceof HTMLElement)) {
      return;
    }
    event.preventDefault();
    const width = Math.max(target.clientWidth, 200);
    const span = range[1] - range[0];
    const horiz = Math.abs(event.deltaX) > Math.abs(event.deltaY);
    if (horiz || event.shiftKey) {
      const delta = horiz ? event.deltaX : event.deltaY;
      const shift = (delta / width) * span;
      applyPan(range[0] + shift, range[1] + shift, true);
      return;
    }
    // Vertical wheel zooms around the pointer (timeline +/- alternative).
    const full = fullRangeRef.current;
    const rect = target.getBoundingClientRect();
    const frac = Math.max(0, Math.min(1, (event.clientX - rect.left) / width));
    const zoomIn = event.deltaY < 0;
    const factor = zoomIn ? 0.85 : 1 / 0.85;
    let nextSpan = Math.max(DAY_MS, span * factor);
    if (full) {
      nextSpan = Math.min(full[1] - full[0], nextSpan);
    }
    if (nextSpan === span) {
      return;
    }
    const center = range[0] + frac * span;
    const nextA = center - nextSpan * frac;
    applyPan(nextA, nextA + nextSpan, true);
  });

  useEffect(() => {
    if (!showCharts) {
      return;
    }
    const host = hostRef.current;
    if (!host) {
      return;
    }
    const pans = host.querySelectorAll<HTMLDivElement>(
      ".chart-pan:not(.chart-pan-placeholder)",
    );
    const wheelOpts: AddEventListenerOptions = { passive: false };
    const downOpts: AddEventListenerOptions = { capture: true };
    const onDown = (event: Event): void => {
      onChartPointerDown(event as PointerEvent);
    };
    const onWheel = (event: Event): void => {
      onChartWheel(event as WheelEvent);
    };
    pans.forEach((el) => {
      el.addEventListener("pointerdown", onDown, downOpts);
      el.addEventListener("wheel", onWheel, wheelOpts);
    });
    window.addEventListener("pointermove", onChartPointerMove);
    window.addEventListener("pointerup", onChartPointerUp);
    window.addEventListener("pointercancel", onChartPointerUp);
    return () => {
      pans.forEach((el) => {
        el.removeEventListener("pointerdown", onDown, downOpts);
        el.removeEventListener("wheel", onWheel, wheelOpts);
      });
      window.removeEventListener("pointermove", onChartPointerMove);
      window.removeEventListener("pointerup", onChartPointerUp);
      window.removeEventListener("pointercancel", onChartPointerUp);
    };
  }, [showCharts, hasTraffic]);

  return (
    <div ref={hostRef} className="series-charts" data-snap-ms={snapMs}>
      {showSeriesLoading ? (
        <p className="series-loading" role="status" aria-live="polite">
          {showCharts
            ? "Updating series…"
            : "Loading series for this location…"}
        </p>
      ) : null}
      <div className="chart" id="c-z">
        <div className="title">
          <span className="chart-title-label">
            <b>Risk z</b>
            <ChartHelp
              text={`clipped at ${Z_CLIP} · drag to pan · scroll to zoom · shift+scroll to pan · click ▲ for news`}
            />
          </span>
          <span className="key" style={{ color: "var(--s1)" }}>
            <i />
            {signalName}
          </span>
          <span className="key" style={{ color: "var(--critical)" }}>
            ▲ alert
          </span>
        </div>
        {showCharts ? (
          <div
            ref={zSetup.ref}
            className={`chart-pan${seriesLoading ? " is-loading" : ""}`}
            style={{ height: Z_HEIGHT, width: "100%" }}
          />
        ) : (
          <div className="chart-pan chart-pan-placeholder" style={{ height: Z_HEIGHT }} />
        )}
      </div>

      <div className="chart" id="c-level">
        <div className="title">
          <span className="chart-title-label">
            <b>Long-run risk level</b>
            <ChartHelp text="percentile of the current score among all earlier scores; stays high while risk persists" />
          </span>
        </div>
        {showCharts ? (
          <div
            ref={levelSetup.ref}
            className={`chart-pan${seriesLoading ? " is-loading" : ""}`}
            style={{ height: LEVEL_HEIGHT, width: "100%" }}
          />
        ) : (
          <div
            className="chart-pan chart-pan-placeholder"
            style={{ height: LEVEL_HEIGHT }}
          />
        )}
      </div>

      <div className="chart" id="c-traffic">
        <div className="title">
          <span className="chart-title-label">
            <b>{`PortWatch daily ${trafficNoun}`}</b>
            <ChartHelp text="ground truth, published weekly" />
          </span>
          {hasTraffic ? (
            <>
              <span className="key" style={{ color: "var(--ink)" }}>
                <i />
                {`${smoothDays}-day mean`}
              </span>
              <span className="key" style={{ color: "var(--ink-2)" }}>
                <i className="dash" />
                baseline
              </span>
              <span className="key" style={{ color: "var(--serious)" }}>
                <i className="box" style={{ background: "var(--shade)" }} />
                disruption
              </span>
            </>
          ) : null}
        </div>
        {showCharts && hasTraffic ? (
          <div
            ref={trafficSetup.ref}
            className="chart-pan"
            style={{ height: TRAFFIC_HEIGHT, width: "100%" }}
          />
        ) : null}
        {showCharts && !hasTraffic ? (
          <p className="empty">
            No PortWatch data in this window yet: PortWatch publishes weekly, about a week
            behind. Pick a longer range or scroll earlier to compare with traffic.
          </p>
        ) : null}
      </div>

      <p className="note" id="charts-resolution-note">
        {`Series resolution: ${resolution}${showCharts ? ". Pan/zoom updates the window" : ""
          }`}
      </p>
    </div>
  );
}
