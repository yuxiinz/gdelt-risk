import {
  lazy,
  startTransition,
  Suspense,
  useEffect,
  useEffectEvent,
  useMemo,
  useRef,
  useState,
  type ReactElement,
} from "react";
import { SWRConfig, useSWRConfig } from "swr";
import {
  extendOverviewRangeEnd,
  mutateLiveData,
  overviewSWRKey,
  useAlertNews,
  useDetailWindow,
  useMeta,
  useOverview,
  useStatusAndRanking,
} from "./api/hooks.ts";
import { subscribeAlertStream } from "./api/sse.ts";
import type {
  Alert,
  MapMetric,
  SeriesPoint,
  StreamAlert,
  TimeRange,
  TrafficPoint,
} from "./api/types.ts";
import { AlertsPanel } from "./components/AlertsPanel.tsx";
import { ChartErrorBoundary } from "./components/ChartErrorBoundary.tsx";
import { Filters } from "./components/Filters.tsx";
import { MetricTiles, type MetricTile } from "./components/MetricTiles.tsx";
import { RankingTable } from "./components/RankingTable.tsx";
import { RiskMap } from "./components/RiskMap.tsx";
import { StatusBar } from "./components/StatusBar.tsx";
import { Timeline } from "./components/Timeline.tsx";
import { Toast } from "./components/Toast.tsx";

/** Lazy so AmCharts XY stays out of the main entry chunk (map already dynamic-imports). */
const SeriesCharts = lazy(() =>
  import("./components/SeriesCharts.tsx").then((mod) => ({
    default: mod.SeriesCharts,
  })),
);
import {
  alertKey,
  computeOverviewRange,
  fmt,
  fmtTime,
  hasEvidenceUrls,
  INITIAL_FILTERS,
  INITIAL_VIEW,
  initialViewRange,
  isAtLatest,
  PAN_FETCH_DEBOUNCE_MS,
  signalsForVariant,
  syncFiltersFromView,
  toUtcDay,
  type DashboardFilters,
  type DashboardView,
} from "./state/dashboard.ts";

type FetchWindow = Pick<DashboardFilters, "days" | "from" | "to">;

type ToastState = {
  title: string;
  body: string;
  visible: boolean;
};

/**
 * Attach millisecond `t` to series / traffic points for window math.
 */
function withTime<T extends { time: string }>(
  points: ReadonlyArray<T>,
): Array<T & { t: number }> {
  return points.map((point) => ({ ...point, t: Date.parse(point.time) }));
}

/**
 * Build the four summary tiles from the series window (parity with index.html).
 */
function buildTiles(args: {
  liveEdge: boolean;
  alertZ: number;
  tileRef: (SeriesPoint & { t: number }) | null;
  alertsInView: ReadonlyArray<Alert>;
}): MetricTile[] | null {
  const { liveEdge, alertZ, tileRef, alertsInView } = args;
  if (!tileRef) {
    return null;
  }
  return [
    {
      label: liveEdge ? "Current z" : "z at end of window",
      value: fmt(tileRef.z),
      sub: `alert at z ≥ ${alertZ}`,
    },
    {
      label: "Long-run level",
      value: tileRef.level_pct == null ? "–" : `${fmt(tileRef.level_pct, 0)}%`,
      sub: "percentile of all history",
    },
    {
      label: "Relevant events",
      value: tileRef.n_events == null ? "–" : String(tileRef.n_events),
      sub: "with a mention in the last 24 h",
    },
    {
      label: "Alerts in view",
      value: String(alertsInView.length),
      sub: alertsInView.length
        ? `latest ${fmtTime(alertsInView[0]?.time).slice(0, 10)}`
        : "none in this window",
    },
  ];
}

/**
 * Dashboard shell: status, ranking, filters, timeline, tiles, alerts, toast.
 * RiskMap / SeriesCharts are stub slots until AmCharts agents replace them.
 */
function DashboardApp(): ReactElement {
  const { mutate } = useSWRConfig();
  const { data: meta, error: metaError, isLoading: metaLoading } = useMeta();
  const {
    data: live,
    error: liveError,
    isLoading: liveLoading,
  } = useStatusAndRanking();

  const [filters, setFilters] = useState<DashboardFilters>(INITIAL_FILTERS);
  const [fetchWindow, setFetchWindow] = useState<FetchWindow>({
    days: INITIAL_FILTERS.days,
    from: INITIAL_FILTERS.from,
    to: INITIAL_FILTERS.to,
  });
  const [view, setView] = useState<DashboardView>(INITIAL_VIEW);
  const [toast, setToast] = useState<ToastState>({
    title: "",
    body: "",
    visible: false,
  });

  const bootstrappedRef = useRef(false);
  const panFetchTimerRef = useRef<number | null>(null);
  const toastTimerRef = useRef<number | null>(null);
  const prevLatestRef = useRef<string | null>(null);

  const overview = useOverview(filters.loc, filters.variant, filters.signal);
  const detail = useDetailWindow({
    loc: filters.loc,
    variant: filters.variant,
    signal: filters.signal,
    days: fetchWindow.days,
    from: fetchWindow.from,
    to: fetchWindow.to,
  });
  const seriesLoading =
    Boolean(filters.loc) &&
    (Boolean(overview.isLoading) ||
      Boolean(overview.isValidating) ||
      Boolean(detail.isLoading) ||
      Boolean(detail.isValidating));

  const ranking = live?.ranking ?? [];
  const status = live?.status;

  /** Commit a fetch window immediately (filter UI changes, not pan). */
  function commitFetchWindow(next: FetchWindow): void {
    if (panFetchTimerRef.current != null) {
      window.clearTimeout(panFetchTimerRef.current);
      panFetchTimerRef.current = null;
    }
    setFetchWindow(next);
  }

  /** Debounce series refetch after pan/zoom (180ms parity). */
  function scheduleFetchWindow(next: FetchWindow): void {
    if (panFetchTimerRef.current != null) {
      window.clearTimeout(panFetchTimerRef.current);
    }
    panFetchTimerRef.current = window.setTimeout(() => {
      panFetchTimerRef.current = null;
      setFetchWindow(next);
    }, PAN_FETCH_DEBOUNCE_MS);
  }

  /**
   * Clear selection UI when location / variant / signal changes.
   * Keep fullRange/viewRange so AmCharts hosts stay mounted while SWR
   * keepPreviousData shows the prior series under a loading overlay
   * (nulling viewRange unmounted charts and made ▲ clicks unresponsive).
   */
  function resetSelectionRanges(): void {
    setView((prev) => ({
      ...prev,
      selectedAlertKey: null,
      showAllAlerts: false,
      hoverT: null,
    }));
  }

  /** First paint: primary series + top ranking (or first location). */
  useEffect(() => {
    if (bootstrappedRef.current || !meta || !live) {
      return;
    }
    const firstLoc =
      live.ranking[0]?.id ?? meta.locations[0]?.id ?? null;
    if (!firstLoc) {
      return;
    }
    bootstrappedRef.current = true;
    const nextFilters: DashboardFilters = {
      loc: firstLoc,
      variant: meta.primary.loc_variant,
      signal: meta.primary.signal,
      days: 30,
      from: "",
      to: "",
    };
    setFilters(nextFilters);
    setFetchWindow({ days: 30, from: "", to: "" });
  }, [meta, live]);

  /**
   * Keep fullRange / initial viewRange in sync.
   * Prefer overview (days=0) range; until it arrives, seed from detail so charts can mount.
   */
  useEffect(() => {
    const series = detail.data?.series;
    const detailRange =
      series && series.points.length > 0
        ? computeOverviewRange(series.points, series.latest)
        : null;
    const range = overview.data?.range ?? detailRange;
    if (!range) {
      return;
    }
    const firstMs =
      series && series.points.length > 0
        ? Date.parse(series.points[0]?.time ?? "")
        : null;
    const lastMs =
      series && series.points.length > 0
        ? Date.parse(series.points[series.points.length - 1]?.time ?? "")
        : null;

    setView((prev) => {
      const nextFull: TimeRange = [range[0], range[1]];
      const sameFull =
        prev.fullRange != null &&
        prev.fullRange[0] === nextFull[0] &&
        prev.fullRange[1] === nextFull[1];
      if (prev.viewRange && sameFull) {
        return prev;
      }
      // New location / overview range: reseed the visible window.
      const seeded = initialViewRange(
        { days: fetchWindow.days, from: fetchWindow.from, to: fetchWindow.to },
        nextFull,
        firstMs != null && Number.isFinite(firstMs) ? firstMs : null,
        lastMs != null && Number.isFinite(lastMs) ? lastMs : null,
      );
      return { ...prev, fullRange: nextFull, viewRange: seeded };
    });
  }, [overview.data?.range, overview.data?.series.points.length, detail.data?.series, fetchWindow.days, fetchWindow.from, fetchWindow.to]);

  /**
   * Extend overview range end when live series advances at the latest edge.
   * Must not run before overview (and view ranges) exist: mutate(..., revalidate:false)
   * while overview is still loading aborts that fetch and leaves the cache empty.
   */
  useEffect(() => {
    const series = detail.data?.series;
    if (!series || !filters.loc || !filters.variant || !filters.signal) {
      return;
    }
    if (!view.fullRange || !view.viewRange) {
      return;
    }
    if (!overview.data?.range) {
      return;
    }
    if (!isAtLatest(filters, view.fullRange, view.viewRange)) {
      return;
    }
    const key = overviewSWRKey(filters.loc, filters.variant, filters.signal);
    void mutate(
      key,
      (current) => extendOverviewRangeEnd(current, series),
      { revalidate: false },
    );
  }, [
    detail.data,
    filters,
    view.fullRange,
    view.viewRange,
    overview.data?.range,
    mutate,
  ]);

  /** When status.latest advances and user is at live edge, refresh detail. */
  useEffect(() => {
    const latest = status?.latest ?? null;
    const prev = prevLatestRef.current;
    prevLatestRef.current = latest;
    if (!latest || latest === prev) {
      return;
    }
    if (!isAtLatest(filters, view.fullRange, view.viewRange)) {
      return;
    }
    void mutateLiveData({
      overview:
        filters.loc && filters.variant && filters.signal
          ? { loc: filters.loc, variant: filters.variant, signal: filters.signal }
          : undefined,
      detail: {
        loc: filters.loc,
        variant: filters.variant,
        signal: filters.signal,
        days: fetchWindow.days,
        from: fetchWindow.from,
        to: fetchWindow.to,
      },
    });
  }, [status?.latest, filters, view.fullRange, view.viewRange, fetchWindow]);

  /** Stable point arrays — never rebuild on every viewRange pan frame. */
  const detPts = useMemo(
    () => withTime(detail.data?.series.points ?? []),
    [detail.data?.series.points],
  );
  const ovPts = useMemo(
    () => withTime(overview.data?.series.points ?? []),
    [overview.data?.series.points],
  );
  const usedRes =
    detail.data?.series.resolution ?? overview.data?.series.resolution ?? "15min";

  /**
   * Chart series source stays referentially stable while dragging.
   * AmCharts DateAxis window clips; do not re-slice by viewRange each pointermove
   * (that re-triggered setSeriesData and froze the page).
   */
  const chartPts: Array<SeriesPoint & { t: number }> = useMemo(() => {
    if (detPts.length > 0) {
      return detPts;
    }
    return ovPts;
  }, [detPts, ovPts]);
  const chartRes =
    detPts.length > 0
      ? (detail.data?.series.resolution ?? usedRes)
      : (overview.data?.series.resolution ?? usedRes);

  const allAlerts: Alert[] =
    overview.data?.alerts && overview.data.alerts.length > 0
      ? overview.data.alerts
      : (detail.data?.alerts ?? []);

  const xDomain: TimeRange | null = view.viewRange
    ? view.viewRange
    : chartPts.length > 0
      ? ([
        chartPts[0]?.t ?? 0,
        Math.max(
          chartPts[chartPts.length - 1]?.t ?? 0,
          Date.parse(
            (detail.data?.series.latest ?? chartPts[chartPts.length - 1])?.time ?? "",
          ),
        ) + 9e5,
      ] as const)
      : null;

  const alertsInView = useMemo(() => {
    if (xDomain == null) {
      return [];
    }
    return allAlerts.filter((alert) => {
      const t = Date.parse(alert.time);
      return t >= xDomain[0] && t < xDomain[1];
    });
  }, [allAlerts, xDomain]);

  const listAlerts =
    alertsInView.length > 0 || filters.from || filters.to
      ? alertsInView
      : (detail.data?.alerts ?? []);

  const liveEdge = isAtLatest(filters, view.fullRange, view.viewRange);
  const lastPoint =
    detail.data?.series.latest != null
      ? { ...detail.data.series.latest, t: Date.parse(detail.data.series.latest.time) }
      : (chartPts[chartPts.length - 1] ?? null);
  const tileRef = liveEdge
    ? lastPoint
    : xDomain
      ? (chartPts.filter((point) => point.t >= xDomain[0] && point.t <= xDomain[1]).at(-1) ??
        lastPoint)
      : lastPoint;

  const tiles =
    chartPts.length === 0 && ovPts.length === 0
      ? null
      : buildTiles({
        liveEdge,
        alertZ: meta?.alert_z ?? 3,
        tileRef,
        alertsInView,
      });

  const selectedAlert: Alert | null =
    view.selectedAlertKey == null
      ? null
      : ([...allAlerts, ...(detail.data?.alerts ?? [])].find(
        (alert) => alertKey(alert) === view.selectedAlertKey,
      ) ?? null);

  const needsNews =
    selectedAlert != null && !hasEvidenceUrls(selectedAlert);

  const alertNews = useAlertNews(
    needsNews ? (selectedAlert.location_id || filters.loc) : null,
    needsNews ? (selectedAlert.loc_variant || filters.variant) : null,
    needsNews ? (selectedAlert.signal || filters.signal) : null,
    needsNews ? selectedAlert.time : null,
  );

  const trafficSrc =
    detail.data?.traffic?.points && detail.data.traffic.points.length > 0
      ? detail.data.traffic
      : overview.data?.traffic;
  /** Full traffic series (stable); axis window clips — no per-pan filter. */
  const trafficPts: Array<TrafficPoint & { t: number }> = useMemo(
    () => withTime(trafficSrc?.points ?? []),
    [trafficSrc?.points],
  );

  const locationMeta =
    meta && filters.loc
      ? (meta.locations.find((loc) => loc.id === filters.loc) ?? null)
      : null;

  const activePreset =
    filters.from || filters.to ? null : filters.days;
  /** Fill empty date inputs from the visible window (presets leave from/to blank). */
  const mirrorFrom = view.viewRange ? toUtcDay(view.viewRange[0]) : "";
  const mirrorTo = view.viewRange
    ? toUtcDay(Math.max(view.viewRange[0], view.viewRange[1] - 9e5))
    : "";

  /**
   * Pan / zoom the view window; optionally debounce the detail fetch key.
   * During drag (`debounceFetch=false`) only update `viewRange` — syncing filter
   * inputs every pointermove re-renders the whole tree and freezes the page.
   */
  function handlePan(next: TimeRange, debounceFetch: boolean): void {
    if (!view.fullRange) {
      return;
    }
    const full = view.fullRange;
    const rounded: TimeRange = [Math.round(next[0]), Math.round(next[1])];
    startTransition(() => {
      setView((prev) => {
        const cur = prev.viewRange;
        if (cur && cur[0] === rounded[0] && cur[1] === rounded[1]) {
          return prev;
        }
        return { ...prev, viewRange: rounded };
      });
    });
    if (!debounceFetch) {
      return;
    }
    const synced = syncFiltersFromView(full, rounded);
    setFilters((prev) => {
      if (
        prev.days === synced.days &&
        prev.from === synced.from &&
        prev.to === synced.to
      ) {
        return prev;
      }
      return {
        ...prev,
        days: synced.days,
        from: synced.from,
        to: synced.to,
      };
    });
    scheduleFetchWindow({
      days: synced.days,
      from: synced.from,
      to: synced.to,
    });
  }

  function selectLocation(locationId: string): void {
    setFilters((prev) => ({ ...prev, loc: locationId }));
    resetSelectionRanges();
  }

  function selectAlert(key: string, centerIfOffscreen: boolean): void {
    setView((prev) => {
      const nextKey =
        prev.selectedAlertKey === key && !centerIfOffscreen ? null : key;
      return { ...prev, selectedAlertKey: nextKey };
    });

    if (!centerIfOffscreen || !view.fullRange || !view.viewRange) {
      return;
    }
    const pool = [...allAlerts, ...(detail.data?.alerts ?? [])];
    const found = pool.find((alert) => alertKey(alert) === key);
    if (!found) {
      return;
    }
    const t = Date.parse(found.time);
    const [v0, v1] = view.viewRange;
    if (t < v0 || t > v1) {
      const half = (v1 - v0) / 2;
      handlePan([t - half, t + half], true);
    }
  }

  /** SSE: primary-series alerts → toast + mutate live / detail. */
  const onStreamAlert = useEffectEvent((alert: StreamAlert) => {
    if (!meta) {
      return;
    }
    if (
      alert.loc_variant !== meta.primary.loc_variant ||
      alert.signal !== meta.primary.signal
    ) {
      return;
    }
    const name =
      meta.locations.find((loc) => loc.id === alert.location_id)?.name ??
      alert.location_id;
    setToast({
      title: "▲ New alert",
      body: `${name} · z ${fmt(alert.z)} · ${fmtTime(alert.time)}`,
      visible: true,
    });
    if (toastTimerRef.current != null) {
      window.clearTimeout(toastTimerRef.current);
    }
    toastTimerRef.current = window.setTimeout(() => {
      setToast((prev) => ({ ...prev, visible: false }));
      toastTimerRef.current = null;
    }, 8000);

    void mutateLiveData({
      overview:
        alert.location_id === filters.loc &&
          filters.loc &&
          filters.variant &&
          filters.signal
          ? { loc: filters.loc, variant: filters.variant, signal: filters.signal }
          : undefined,
      detail:
        alert.location_id === filters.loc
          ? {
            loc: filters.loc,
            variant: filters.variant,
            signal: filters.signal,
            days: fetchWindow.days,
            from: fetchWindow.from,
            to: fetchWindow.to,
          }
          : undefined,
    });
  });

  /** One shared SSE subscription; Effect Event keeps handler fresh without resubscribing. */
  useEffect(() => {
    return subscribeAlertStream((alert) => {
      onStreamAlert(alert);
    });
  }, []);

  useEffect(() => {
    return () => {
      if (panFetchTimerRef.current != null) {
        window.clearTimeout(panFetchTimerRef.current);
      }
      if (toastTimerRef.current != null) {
        window.clearTimeout(toastTimerRef.current);
      }
    };
  }, []);

  const statusError =
    metaError?.message
      ? `Meta error: ${metaError.message}`
      : liveError?.message
        ? `Status error: ${liveError.message}`
        : null;

  if (metaLoading && !meta) {
    return (
      <>
        <header>
          <h1>Supply Chain Risk Monitor</h1>
          <StatusBar status={undefined} loading errorMessage={null} />
        </header>
        <main>
          <section className="card">
            <p className="empty">Loading configuration…</p>
          </section>
        </main>
      </>
    );
  }

  if (!meta) {
    return (
      <>
        <header>
          <h1>Supply Chain Risk Monitor</h1>
          <StatusBar
            status={undefined}
            loading={false}
            errorMessage={statusError ?? "Failed to load /api/meta"}
          />
        </header>
        <main>
          <section className="card">
            <p className="empty">{statusError ?? "Failed to load configuration."}</p>
          </section>
        </main>
      </>
    );
  }

  return (
    <>
      <header>
        <h1>Supply Chain Risk Monitor</h1>
        <StatusBar
          status={status}
          loading={liveLoading && !status}
          errorMessage={statusError}
        />
      </header>
      <main>
        <ChartErrorBoundary label="Risk map">
          <RiskMap
            locations={meta.locations}
            ranking={ranking}
            selectedLoc={filters.loc}
            mapMetric={view.mapMetric}
            alertZ={meta.alert_z}
            onSelectLocation={selectLocation}
            onMapMetricChange={(metric: MapMetric) => {
              setView((prev) => ({ ...prev, mapMetric: metric }));
            }}
          />
        </ChartErrorBoundary>

        <RankingTable
          rows={ranking}
          selectedLoc={filters.loc}
          onSelect={selectLocation}
        />

        <section className="card">
          <Filters
            meta={meta}
            filters={filters}
            activePreset={activePreset}
            mirrorFrom={mirrorFrom}
            mirrorTo={mirrorTo}
            onLocationChange={selectLocation}
            onVariantChange={(variant) => {
              const allowed = signalsForVariant(meta, variant);
              setFilters((prev) => {
                const signal =
                  prev.signal && allowed.includes(prev.signal)
                    ? prev.signal
                    : (allowed[0] ?? prev.signal);
                return { ...prev, variant, signal };
              });
              resetSelectionRanges();
            }}
            onSignalChange={(signal) => {
              setFilters((prev) => ({ ...prev, signal }));
              resetSelectionRanges();
            }}
            onRangePreset={(days) => {
              const next = { days, from: "", to: "" };
              setFilters((prev) => ({ ...prev, ...next }));
              commitFetchWindow(next);
              setView((prev) => ({
                ...prev,
                viewRange: null,
                showAllAlerts: false,
              }));
            }}
            onFromChange={(from) => {
              // Promote mirrored To when leaving trailing-days mode via From.
              const to = filters.to || mirrorTo;
              const next = { days: 0, from, to };
              setFilters((prev) => ({ ...prev, ...next }));
              commitFetchWindow(next);
              setView((prev) => ({ ...prev, viewRange: null }));
            }}
            onToChange={(to) => {
              // Promote mirrored From when leaving trailing-days mode via To.
              const from = filters.from || mirrorFrom;
              const next = { days: 0, from, to };
              setFilters((prev) => ({ ...prev, ...next }));
              commitFetchWindow(next);
              setView((prev) => ({ ...prev, viewRange: null }));
            }}
          />

          <Timeline
            fullRange={view.fullRange}
            viewRange={view.viewRange}
            alerts={allAlerts}
            resolutionLabel={String(chartRes)}
            filters={filters}
            onPan={handlePan}
          />

          <MetricTiles tiles={tiles} />

          <ChartErrorBoundary label="Series charts">
            <Suspense
              fallback={
                <p className="series-loading" role="status" aria-live="polite">
                  Loading series…
                </p>
              }
            >
              <SeriesCharts
                points={chartPts}
                trafficPoints={trafficPts}
                alertsInView={allAlerts}
                viewRange={view.viewRange}
                fullRange={view.fullRange}
                resolution={String(chartRes)}
                alertZ={meta.alert_z}
                signal={filters.signal}
                location={locationMeta}
                selectedAlertKey={view.selectedAlertKey}
                hoverT={view.hoverT}
                onHover={(t) => {
                  setView((prev) => ({ ...prev, hoverT: t }));
                }}
                onSelectAlert={(key) => {
                  // Use centerIfOffscreen=true so chart ▲ clicks always select
                  // (false toggles off on a second click, which felt like "not clickable").
                  selectAlert(key, true);
                }}
                onViewRangeChange={handlePan}
                seriesLoading={seriesLoading}
              />
            </Suspense>
          </ChartErrorBoundary>

          <AlertsPanel
            alerts={listAlerts}
            selectedAlert={selectedAlert}
            selectedAlertKey={view.selectedAlertKey}
            showAllAlerts={view.showAllAlerts}
            selectedNews={alertNews.data}
            newsLoading={Boolean(needsNews && alertNews.isLoading)}
            newsError={
              alertNews.error ? alertNews.error.message : null
            }
            onSelectAlert={selectAlert}
            onCloseSelected={() => {
              setView((prev) => ({ ...prev, selectedAlertKey: null }));
            }}
            onShowAll={() => {
              setView((prev) => ({ ...prev, showAllAlerts: true }));
            }}
          />
        </section>
      </main>
      <Toast title={toast.title} body={toast.body} visible={toast.visible} />
    </>
  );
}

/**
 * Root app: SWR defaults + dashboard shell.
 */
export default function App(): ReactElement {
  return (
    <SWRConfig
      value={{
        revalidateOnFocus: false,
        shouldRetryOnError: true,
        errorRetryCount: 3,
      }}
    >
      <DashboardApp />
    </SWRConfig>
  );
}
