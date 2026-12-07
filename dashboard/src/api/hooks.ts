import useSWR, { mutate as globalMutate } from "swr";
import type { SWRConfiguration, SWRResponse } from "swr";
import {
  fetchAlertNews,
  fetchAlerts,
  fetchMeta,
  fetchSeries,
  fetchStatusAndRanking,
  fetchTraffic,
} from "./client.ts";
import type {
  Alert,
  AlertNewsResponse,
  MetaResponse,
  RankingRow,
  SeriesResponse,
  StatusResponse,
  TimeRange,
  TrafficResponse,
} from "./types.ts";
import {
  computeOverviewRange,
  overviewKey,
  rangeQuery,
  windowedDetailQuery,
  type DashboardFilters,
} from "../state/dashboard.ts";

const POLL_MS = 15_000;

const metaOptions: SWRConfiguration = {
  revalidateOnFocus: false,
  revalidateOnReconnect: true,
};

const pollOptions: SWRConfiguration = {
  refreshInterval: POLL_MS,
  revalidateOnFocus: true,
  revalidateOnReconnect: true,
};

/** Stable SWR key for meta. */
export const META_KEY = "/api/meta" as const;

/** Combined status+ranking key so both refresh together every 15s. */
export const STATUS_RANKING_KEY = "status+ranking" as const;

export type StatusRankingData = {
  status: StatusResponse;
  ranking: RankingRow[];
};

export type OverviewData = {
  key: string;
  series: SeriesResponse;
  alerts: Alert[];
  traffic: TrafficResponse;
  /** `[first, last+15min]` derived from days=0 series; null when empty. */
  range: TimeRange | null;
};

export type DetailWindowData = {
  series: SeriesResponse;
  alerts: Alert[];
  traffic: TrafficResponse;
};

export type DetailParams = Pick<DashboardFilters, "loc" | "variant" | "signal" | "days" | "from" | "to">;

/**
 * Config / locations / primary series — fetched once (rarely changes).
 */
export function useMeta(): SWRResponse<MetaResponse, Error> {
  return useSWR(META_KEY, () => fetchMeta(), metaOptions);
}

/**
 * Latest batch status + ranking rows, polled every 15 seconds (Promise.all).
 */
export function useStatusAndRanking(): SWRResponse<StatusRankingData, Error> {
  return useSWR(STATUS_RANKING_KEY, () => fetchStatusAndRanking(), pollOptions);
}

/**
 * Build the SWR key for overview (days=0) cache, or null when filters incomplete.
 */
export function overviewSWRKey(
  loc: string | null,
  variant: string | null,
  signal: string | null,
): readonly ["overview", string, string, string] | null {
  if (!loc || !variant || !signal) {
    return null;
  }
  return ["overview", loc, variant, signal] as const;
}

/**
 * Full-history series / alerts / traffic for one loc|variant|signal.
 * Cached by SWR the same way index.html kept `overviewCache[ovKey]`.
 */
export function useOverview(
  loc: string | null,
  variant: string | null,
  signal: string | null,
): SWRResponse<OverviewData, Error> {
  return useSWR(
    overviewSWRKey(loc, variant, signal),
    async ([, location, locVariant, locSignal]): Promise<OverviewData> => {
      const [series, alerts, traffic] = await Promise.all([
        fetchSeries({ location, variant: locVariant, signal: locSignal, days: 0 }),
        fetchAlerts({ location, variant: locVariant, signal: locSignal, days: 0, limit: 2000 }),
        fetchTraffic({ location, days: 0 }),
      ]);
      return {
        key: overviewKey(location, locVariant, locSignal),
        series,
        alerts,
        traffic,
        range: computeOverviewRange(series.points, series.latest),
      };
    },
    { ...metaOptions, keepPreviousData: true },
  );
}

/**
 * SWR key for the windowed detail fetch (series + anchored traffic/alerts).
 */
export function detailSWRKey(
  params: DetailParams,
): readonly ["detail", string, string, string, string] | null {
  const { loc, variant, signal } = params;
  if (!loc || !variant || !signal) {
    return null;
  }
  const window = rangeQuery(params);
  return ["detail", loc, variant, signal, window] as const;
}

/**
 * Windowed series, then parallel traffic + alerts with the same end-anchor rule
 * as index.html (`days=N&end=lastDay` when trailing).
 */
export function useDetailWindow(params: DetailParams): SWRResponse<DetailWindowData, Error> {
  return useSWR(
    detailSWRKey(params),
    async (key): Promise<DetailWindowData> => {
      const location = key[1];
      const locVariant = key[2];
      const locSignal = key[3];
      const series = await fetchSeries({
        location,
        variant: locVariant,
        signal: locSignal,
        days: params.days,
        start: params.from || undefined,
        end: params.to || undefined,
      });
      const lastPoint = series.points.length > 0 ? series.points[series.points.length - 1] : undefined;
      const seriesEndDay = lastPoint ? lastPoint.time.slice(0, 10) : "";
      const windowParams = windowedDetailQuery(params, seriesEndDay);
      const [traffic, alerts] = await Promise.all([
        fetchTraffic({ location, ...windowParams }),
        fetchAlerts({
          location,
          variant: locVariant,
          signal: locSignal,
          limit: 2000,
          ...windowParams,
        }),
      ]);
      return { series, traffic, alerts };
    },
    { ...metaOptions, keepPreviousData: true },
  );
}

export type AlertNewsKey = readonly ["alert_news", string, string, string, string];

export function alertNewsSWRKey(
  location: string | null,
  variant: string | null,
  signal: string | null,
  time: string | null,
): AlertNewsKey | null {
  if (!location || !variant || !signal || !time) {
    return null;
  }
  return ["alert_news", location, variant, signal, time] as const;
}

/**
 * Lazy news/evidence fetch for a selected alert (`/api/alert_news`).
 */
export function useAlertNews(
  location: string | null,
  variant: string | null,
  signal: string | null,
  time: string | null,
): SWRResponse<AlertNewsResponse, Error> {
  return useSWR(
    alertNewsSWRKey(location, variant, signal, time),
    ([, loc, locVariant, locSignal, alertTime]) =>
      fetchAlertNews({
        location: loc,
        variant: locVariant,
        signal: locSignal,
        time: alertTime,
      }),
    { ...metaOptions, revalidateIfStale: false },
  );
}

/**
 * Revalidate ranking/status after an SSE alert (and optionally overview/detail).
 */
export async function mutateLiveData(options?: {
  overview?: { loc: string; variant: string; signal: string };
  detail?: DetailParams;
}): Promise<void> {
  const tasks: Array<Promise<unknown>> = [
    globalMutate(STATUS_RANKING_KEY),
  ];
  if (options?.overview) {
    const { loc, variant, signal } = options.overview;
    tasks.push(globalMutate(overviewSWRKey(loc, variant, signal)));
  }
  if (options?.detail) {
    tasks.push(globalMutate(detailSWRKey(options.detail)));
  }
  await Promise.all(tasks);
}

/**
 * When live series advances while the user is at the latest edge, bump overview
 * range end the same way index.html mutated `overviewCache[ovKey].range[1]`.
 */
export function extendOverviewRangeEnd(
  current: OverviewData | undefined,
  series: SeriesResponse,
): OverviewData | undefined {
  if (!current?.range || series.points.length === 0) {
    return current;
  }
  const lastPoint = series.points[series.points.length - 1];
  if (!lastPoint) {
    return current;
  }
  const sLast = series.latest ?? lastPoint;
  const newMax = Math.max(Date.parse(lastPoint.time), Date.parse(sLast.time)) + 9e5;
  if (newMax <= current.range[1]) {
    return current;
  }
  return {
    ...current,
    range: [current.range[0], newMax],
  };
}
