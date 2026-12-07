/** Shared API response types matching serving/api.py. */

export type LocationKind = "port" | "chokepoint";

export type LocationMeta = {
  id: string;
  name: string;
  portwatch_id: string;
  lat: number;
  lon: number;
  radius_km: number;
  region_bbox: ReadonlyArray<number> | null | undefined;
  kind: LocationKind;
  smooth_days: number;
};

export type PrimarySeries = {
  loc_variant: string;
  signal: string;
};

/** Configured (variant, signal) pair stored by the scorer. */
export type SeriesPair = readonly [string, string];

export type MetaResponse = {
  locations: LocationMeta[];
  variants: string[];
  signals: string[];
  series: SeriesPair[];
  primary: PrimarySeries;
  rules_version: string;
  streams: string[];
  alert_z: number;
  rearm_z: number;
};

export type StatusResponse = {
  latest: string | null;
  scored_at?: string;
  lag_seconds?: number;
  batch_lag_seconds?: number;
  age_seconds?: number | null;
  processing_ms_median?: number;
  processing_ms_max?: number;
  batches_scored?: number;
  bootstrap_until?: string | null;
};

export type RankingRow = {
  id: string;
  name: string;
  z: number | null;
  level_pct: number | null;
  n_events: number | null;
  time: string | null;
  last_alert: string | null;
  alert_24h: boolean;
};

export type SeriesResolution = "15min" | "1h" | "6h" | "1D";

export type SeriesPoint = {
  time: string;
  z: number | null;
  level_pct: number | null;
  S_norm: number | null;
  n_events: number | null;
};

export type SeriesResponse = {
  points: SeriesPoint[];
  resolution: SeriesResolution | string;
  latest: SeriesPoint | null;
};

export type TrafficPoint = {
  time: string;
  transits: number | null;
  smooth: number | null;
  baseline: number | null;
  disrupted: boolean;
};

export type TrafficResponse = {
  points: TrafficPoint[];
};

export type EvidenceItem = {
  unit: string;
  contribution: number;
  new_urls_24h: number;
  sample_urls?: string[];
};

export type Alert = {
  location_id: string;
  loc_variant: string;
  signal: string;
  time: string;
  z?: number | null;
  level_pct?: number | null;
  n_events?: number | null;
  evidence?: EvidenceItem[];
  source?: string;
};

export type AlertNewsResponse = {
  evidence: EvidenceItem[];
  cached: boolean;
  approximate?: boolean;
};

/** Payload pushed on the Redis-backed SSE `alert` event. */
export type StreamAlert = {
  location_id: string;
  loc_variant: string;
  signal: string;
  time: string;
  z?: number | null;
  level_pct?: number | null;
  n_events?: number | null;
};

export type MapMetric = "z" | "level";

/** Millisecond `[start, end)` window used by charts / timeline. */
export type TimeRange = readonly [number, number];
