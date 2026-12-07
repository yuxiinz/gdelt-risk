import type { Alert, EvidenceItem, MapMetric, MetaResponse, TimeRange } from "../api/types.ts";

/** Snap windows used when judging whether detail series covers the view. */
export const SNAP_MS: Readonly<Record<string, number>> = {
  "15min": 9e5,
  "1h": 36e5,
  "6h": 216e5,
  "1D": 864e5,
};

export const DAY_MS = 864e5;

/** Preset trailing-day buttons on the filter bar. */
export const RANGE_PRESETS = [3, 14, 30, 120] as const;

export const CAMEO: Readonly<Record<string, string>> = {
  "13": "Threaten",
  "14": "Protest",
  "15": "Military posture",
  "17": "Coerce",
  "18": "Assault",
  "19": "Fight",
  "20": "Mass violence",
};

export const VARIANT_LABEL: Readonly<Record<string, string>> = {
  gazetteer: "Gazetteer (radius + named sea areas)",
  circle: "Radius only",
  region: "Region box",
  "region+country": "Region box + country",
};

export const SIGNAL_LABEL: Readonly<Record<string, string>> = {
  incident: "Incident-weighted",
  event: "Event-weighted",
  count: "Article count",
};

/**
 * Filter / window selection that drives detail fetches.
 * Mirrors the mutable `state` fields in serving/static/index.html.
 */
export type DashboardFilters = {
  loc: string | null;
  variant: string | null;
  signal: string | null;
  /** Trailing days; `0` means all history when from/to are empty. */
  days: number;
  from: string;
  to: string;
};

export type DashboardView = {
  fullRange: TimeRange | null;
  viewRange: TimeRange | null;
  selectedAlertKey: string | null;
  showAllAlerts: boolean;
  mapMetric: MapMetric;
  hoverT: number | null;
  latest: string | null;
};

export type DashboardState = DashboardFilters & DashboardView;

export const INITIAL_FILTERS: DashboardFilters = {
  loc: null,
  variant: null,
  signal: null,
  days: 30,
  from: "",
  to: "",
};

export const INITIAL_VIEW: DashboardView = {
  fullRange: null,
  viewRange: null,
  selectedAlertKey: null,
  showAllAlerts: false,
  mapMetric: "z",
  hoverT: null,
  latest: null,
};

/** UTC calendar day `YYYY-MM-DD` from a millisecond timestamp. */
export function toUtcDay(ts: number): string {
  return new Date(ts).toISOString().slice(0, 10);
}

/**
 * Query fragment for series/alerts/traffic.
 * Explicit from/to → `days=0&start=&end=`; else trailing `days=N` (0 = all history).
 */
export function rangeQuery(filters: Pick<DashboardFilters, "days" | "from" | "to">): string {
  if (filters.from || filters.to) {
    const start = filters.from ? `&start=${filters.from}` : "";
    const end = filters.to ? `&end=${filters.to}` : "";
    return `days=0${start}${end}`;
  }
  return `days=${filters.days}`;
}

/**
 * After the windowed series returns, traffic/alerts use an anchored end date when
 * trailing-days mode is active (parity with index.html `windowQuery`).
 */
export function windowedDetailQuery(
  filters: Pick<DashboardFilters, "days" | "from" | "to">,
  seriesEndDay: string,
): { days: number; start?: string; end?: string } {
  if (filters.from || filters.to) {
    return {
      days: 0,
      start: filters.from || undefined,
      end: filters.to || undefined,
    };
  }
  if (filters.days && seriesEndDay) {
    return { days: filters.days, end: seriesEndDay };
  }
  return { days: filters.days };
}

/** Stable key for an alert row / marker. */
export function alertKey(alert: Pick<Alert, "time" | "location_id" | "loc_variant" | "signal">): string {
  return `${alert.time}|${alert.location_id}|${alert.loc_variant}|${alert.signal}`;
}

/** Overview cache key: full history per location × variant × signal. */
export function overviewKey(loc: string, variant: string, signal: string): string {
  return `${loc}|${variant}|${signal}`;
}

/**
 * True when the user is watching live data: no explicit `to`, and the view end
 * is within one 15-minute slot of the full-range end (or ranges unset).
 */
export function isAtLatest(
  filters: Pick<DashboardFilters, "to">,
  fullRange: TimeRange | null,
  viewRange: TimeRange | null,
): boolean {
  if (filters.to) {
    return false;
  }
  if (!fullRange || !viewRange) {
    return true;
  }
  return viewRange[1] >= fullRange[1] - 9e5;
}

/**
 * Clamp `[a, b]` inside `fullRange`, preserving span (min 1 day or full span).
 */
export function clampRange(fullRange: TimeRange, a: number, b: number): TimeRange {
  const [f0, f1] = fullRange;
  const minSpan = Math.min(DAY_MS, f1 - f0);
  const span = Math.max(minSpan, Math.min(f1 - f0, b - a));
  const start = Math.max(f0, Math.min(a, f1 - span));
  return [start, Math.min(f1, start + span)];
}

export type SyncedDateInputs = {
  days: number;
  from: string;
  to: string;
  /** Which preset button should appear selected; `null` means none (custom from/to). */
  activePreset: number | null;
};

/**
 * Derive filter date fields from the current view window (timeline / pan sync).
 * Pure counterpart of index.html `syncDateInputsFromView`.
 */
export function syncFiltersFromView(
  fullRange: TimeRange,
  viewRange: TimeRange,
): SyncedDateInputs {
  const [v0, v1] = viewRange;
  const atLive = v1 >= fullRange[1] - 9e5;
  const spanDays = Math.round((v1 - v0) / DAY_MS);

  if (v0 <= fullRange[0] + 9e5 && atLive) {
    return { days: 0, from: "", to: "", activePreset: 0 };
  }
  if (atLive && (RANGE_PRESETS as readonly number[]).includes(spanDays)) {
    return { days: spanDays, from: "", to: "", activePreset: spanDays };
  }
  return {
    days: 0,
    from: toUtcDay(v0),
    to: toUtcDay(Math.max(v0, v1 - 9e5)),
    activePreset: null,
  };
}

/**
 * Initial `viewRange` after a filter change, matching index.html renderDetail.
 */
export function initialViewRange(
  filters: Pick<DashboardFilters, "days" | "from" | "to">,
  fullRange: TimeRange | null,
  seriesFirstMs: number | null,
  seriesLastMs: number | null,
): TimeRange | null {
  if (filters.from || filters.to) {
    const f0 = fullRange ? fullRange[0] : (seriesFirstMs ?? 0);
    const f1 = fullRange ? fullRange[1] : (seriesLastMs !== null ? seriesLastMs + 9e5 : 0);
    if (!(f1 > f0)) {
      return null;
    }
    const v0 = filters.from ? Date.parse(`${filters.from}T00:00:00Z`) : f0;
    const v1 = filters.to ? Date.parse(`${filters.to}T00:00:00Z`) + DAY_MS : f1;
    return clampRange([f0, f1], v0, v1);
  }
  if (!fullRange) {
    return null;
  }
  const [f0, f1] = fullRange;
  if (filters.days) {
    return clampRange(fullRange, f1 - filters.days * DAY_MS, f1);
  }
  return [f0, f1];
}

/**
 * Compute overview full-range `[firstPoint, lastPoint + 15min]` from days=0 series.
 */
export function computeOverviewRange(
  points: ReadonlyArray<{ time: string }>,
  latest: { time: string } | null,
): TimeRange | null {
  if (points.length === 0) {
    return null;
  }
  const first = points[0];
  const lastPt = points[points.length - 1];
  if (!first || !lastPt) {
    return null;
  }
  const last = latest ?? lastPt;
  const max = Math.max(Date.parse(lastPt.time), Date.parse(last.time)) + 9e5;
  return [Date.parse(first.time), max];
}

/**
 * Signals stored for a given location-match variant (only configured pairs exist).
 */
export function signalsForVariant(meta: MetaResponse, variant: string): string[] {
  return meta.series.filter((pair) => pair[0] === variant).map((pair) => pair[1]);
}

/**
 * Evidence URLs come from GDELT: only http(s) becomes a link, never javascript:/data:.
 */
export function safeUrl(url: unknown): url is string {
  return typeof url === "string" && /^https?:\/\//i.test(url.trim());
}

export function hasEvidenceUrls(alert: { evidence?: EvidenceItem[] } | null | undefined): boolean {
  if (!alert?.evidence) {
    return false;
  }
  return alert.evidence.some((item) => (item.sample_urls ?? []).some(safeUrl));
}

/**
 * Human label for an evidence unit id (incident key, GDELT event id, or count sentinel).
 */
export function describeUnit(unit: string): string {
  if (unit === "_") {
    return "All matching articles in 24 h";
  }
  if (/^\d+$/.test(unit)) {
    return `GDELT event ${unit}`;
  }
  const [key] = unit.split("#");
  const parts = (key ?? "").split("|");
  const root = parts[2];
  const actors = (parts[3] ?? "").split("~").filter(Boolean).join(" · ");
  const rootLabel = root ? (CAMEO[root] ?? `CAMEO ${root}`) : "CAMEO";
  return actors ? `${rootLabel} — ${actors}` : rootLabel;
}

export function variantLabel(variant: string): string {
  return VARIANT_LABEL[variant] ?? variant;
}

export function signalLabel(signal: string): string {
  return SIGNAL_LABEL[signal] ?? signal;
}

/**
 * Format a numeric tile/tooltip value; nullish → en-dash.
 */
export function fmt(value: number | null | undefined, digits = 1): string {
  if (value == null || Number.isNaN(value)) {
    return "–";
  }
  return Number(value).toFixed(digits);
}

/**
 * Display an API ISO timestamp as `YYYY-MM-DD HH:MM UTC`.
 */
export function fmtTime(raw: string | null | undefined): string {
  if (!raw) {
    return "–";
  }
  const iso = /[Z+-]\d{0,4}$/.test(raw) ? raw : `${raw}Z`;
  return `${new Date(iso).toISOString().slice(0, 16).replace("T", " ")} UTC`;
}

/** Map heat intensity 0.08–1 from ranking row + metric (for AmCharts later). */
export function heatIntensity(
  row: { z: number | null; level_pct: number | null },
  mapMetric: MapMetric,
  alertZ: number,
): number {
  if (mapMetric === "level") {
    return row.level_pct == null ? 0.08 : Math.max(0.08, Math.min(1, row.level_pct / 100));
  }
  if (row.z == null) {
    return 0.08;
  }
  return Math.max(0.08, Math.min(1, (row.z + 0.5) / (alertZ + 1.5)));
}

export function heatColor(intensity: number): string {
  if (intensity >= 0.72) {
    return "#d03b3b";
  }
  if (intensity >= 0.48) {
    return "#e88b33";
  }
  if (intensity >= 0.28) {
    return "#1baf7a";
  }
  return "#2a78d6";
}

/** Debounce delay (ms) before refetching after pan/zoom — matches index.html. */
export const PAN_FETCH_DEBOUNCE_MS = 180;
