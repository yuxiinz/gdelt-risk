import type {
  Alert,
  AlertNewsResponse,
  MetaResponse,
  RankingRow,
  SeriesResponse,
  StatusResponse,
  TrafficResponse,
} from "./types.ts";

/**
 * Typed JSON fetch against the FastAPI `/api/*` surface.
 * Throws on non-2xx so SWR surfaces the error.
 */
export async function fetchJson<T>(path: string): Promise<T> {
  const response = await fetch(path);
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}`);
  }
  return (await response.json()) as T;
}

export type WindowParams = {
  days?: number;
  start?: string;
  end?: string;
};

export type SeriesQuery = WindowParams & {
  location: string;
  variant: string;
  signal: string;
};

export type AlertsQuery = WindowParams & {
  location?: string;
  variant: string;
  signal: string;
  limit?: number;
};

export type TrafficQuery = WindowParams & {
  location: string;
};

export type AlertNewsQuery = {
  location: string;
  time: string;
  variant: string;
  signal: string;
};

/**
 * Build a query string from defined string/number entries (skips undefined).
 */
function toQuery(params: Record<string, string | number | undefined>): string {
  const parts: string[] = [];
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === "") {
      continue;
    }
    parts.push(`${encodeURIComponent(key)}=${encodeURIComponent(String(value))}`);
  }
  return parts.join("&");
}

/** Append start/end/days the same way the legacy dashboard did. */
function windowQuery(params: WindowParams): Record<string, string | number | undefined> {
  return {
    days: params.days,
    start: params.start,
    end: params.end,
  };
}

export function fetchMeta(): Promise<MetaResponse> {
  return fetchJson<MetaResponse>("/api/meta");
}

export function fetchStatus(): Promise<StatusResponse> {
  return fetchJson<StatusResponse>("/api/status");
}

export function fetchRanking(): Promise<RankingRow[]> {
  return fetchJson<RankingRow[]>("/api/ranking");
}

export function fetchSeries(query: SeriesQuery): Promise<SeriesResponse> {
  const qs = toQuery({
    location: query.location,
    variant: query.variant,
    signal: query.signal,
    ...windowQuery(query),
  });
  return fetchJson<SeriesResponse>(`/api/series?${qs}`);
}

export function fetchTraffic(query: TrafficQuery): Promise<TrafficResponse> {
  const qs = toQuery({
    location: query.location,
    ...windowQuery(query),
  });
  return fetchJson<TrafficResponse>(`/api/traffic?${qs}`);
}

export function fetchAlerts(query: AlertsQuery): Promise<Alert[]> {
  const qs = toQuery({
    location: query.location,
    variant: query.variant,
    signal: query.signal,
    limit: query.limit,
    ...windowQuery(query),
  });
  return fetchJson<Alert[]>(`/api/alerts?${qs}`);
}

export function fetchAlertNews(query: AlertNewsQuery): Promise<AlertNewsResponse> {
  const qs = toQuery({
    location: query.location,
    variant: query.variant,
    signal: query.signal,
    time: query.time,
  });
  return fetchJson<AlertNewsResponse>(`/api/alert_news?${qs}`);
}

/**
 * Parallel status + ranking fetch used by the 15s poller (parity with index.html refresh).
 */
export async function fetchStatusAndRanking(): Promise<{
  status: StatusResponse;
  ranking: RankingRow[];
}> {
  const [status, ranking] = await Promise.all([fetchStatus(), fetchRanking()]);
  return { status, ranking };
}
