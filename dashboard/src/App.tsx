import {
  startTransition,
  useEffect,
  useEffectEvent,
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
import { Filters } from "./components/Filters.tsx";
import { MetricTiles, type MetricTile } from "./components/MetricTiles.tsx";
import { RankingTable } from "./components/RankingTable.tsx";
import { RiskMap } from "./components/RiskMap.tsx";
import { SeriesCharts } from "./components/SeriesCharts.tsx";
import { StatusBar } from "./components/StatusBar.tsx";
import { Timeline } from "./components/Timeline.tsx";
import { Toast } from "./components/Toast.tsx";
import {
  alertKey,
  computeOverviewRange,
  DAY_MS,
  fmt,
  fmtTime,
  hasEvidenceUrls,
  INITIAL_FILTERS,
  INITIAL_VIEW,
  initialViewRange,
  isAtLatest,
  PAN_FETCH_DEBOUNCE_MS,
  SIGNAL_LABEL,
  signalsForVariant,
  SNAP_MS,
  syncFiltersFromView,
  VARIANT_LABEL,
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
  const panCountRef = useRef(0);

  const overview = useOverview(filters.loc, filters.variant, filters.signal);
  const detail = useDetailWindow({
    loc: filters.loc,
    variant: filters.variant,
    signal: filters.signal,
    days: fetchWindow.days,
    from: fetchWindow.from,
    to: fetchWindow.to,
  });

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
   * Reset overview-driven ranges when location / variant / signal changes.
   */
  function resetSelectionRanges(): void {
    setView((prev) => ({
      ...prev,
      fullRange: null,
      viewRange: null,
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

    // #region agent log
    fetch("http://127.0.0.1:7825/ingest/13c4f211-da4f-48ef-89dc-52b4dac68179", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Debug-Session-Id": "b2bfa8" },
      body: JSON.stringify({
        sessionId: "b2bfa8",
        runId: "post-fix",
        hypothesisId: "H1-fix",
        location: "App.tsx:seed-viewRange",
        message: "Seeding fullRange/viewRange",
        data: {
          fromOverview: overview.data?.range != null,
          range,
          detailPts: series?.points.length ?? 0,
          overviewPts: overview.data?.series.points.length ?? 0,
        },
        timestamp: Date.now(),
      }),
    }).catch(() => {});
    // #endregion

    setView((prev) => {
      const nextFull: TimeRange = [range[0], range[1]];
      if (prev.viewRange) {
        if (prev.fullRange && prev.fullRange[1] === nextFull[1] && prev.fullRange[0] === nextFull[0]) {
          return prev;
        }
        return { ...prev, fullRange: nextFull };
      }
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

  const detPts = withTime(detail.data?.series.points ?? []);
  const ovPts = withTime(overview.data?.series.points ?? []);
  const usedRes =
    detail.data?.series.resolution ?? overview.data?.series.resolution ?? "15min";

  /** Prefer windowed series when it covers the view; else fall back to overview. */
  let chartPts: Array<SeriesPoint & { t: number }> = detPts;
  let chartRes = usedRes;
  if (view.viewRange && ovPts.length > 0) {
    const [v0, v1] = view.viewRange;
    const snap = SNAP_MS[String(detail.data?.series.resolution ?? "15min")] ?? 9e5;
    const detCovers =
      detPts.length > 0 &&
      (detPts[0]?.t ?? 0) <= v0 + snap * 2 &&
      (detPts[detPts.length - 1]?.t ?? 0) >= v1 - 2 * DAY_MS;
    if (!detCovers) {
      chartPts = ovPts.filter((point) => point.t >= v0 - DAY_MS && point.t <= v1 + DAY_MS);
      chartRes = overview.data?.series.resolution ?? usedRes;
    }
  }
  if (chartPts.length === 0 && ovPts.length > 0) {
    chartPts = ovPts;
    chartRes = overview.data?.series.resolution ?? usedRes;
  }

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

  const alertsInView =
    xDomain == null
      ? []
      : allAlerts.filter((alert) => {
          const t = Date.parse(alert.time);
          return t >= xDomain[0] && t < xDomain[1];
        });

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
  const trafficPts: Array<TrafficPoint & { t: number }> = withTime(
    trafficSrc?.points ?? [],
  ).filter((point) => {
    if (!xDomain) {
      return true;
    }
    return point.t >= xDomain[0] - DAY_MS && point.t <= xDomain[1] + DAY_MS;
  });

  const locationMeta =
    meta && filters.loc
      ? (meta.locations.find((loc) => loc.id === filters.loc) ?? null)
      : null;

  const activePreset =
    filters.from || filters.to ? null : filters.days;

  const rankNote = meta
    ? `Ranked by z of the ${(SIGNAL_LABEL[meta.primary.signal] ?? meta.primary.signal).toLowerCase()} signal, ${(VARIANT_LABEL[meta.primary.loc_variant] ?? meta.primary.loc_variant).toLowerCase()}. Rules ${meta.rules_version}.`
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
    // #region agent log
    panCountRef.current += 1;
    const panCount = panCountRef.current;
    if (panCount <= 5 || panCount % 20 === 0 || debounceFetch) {
      fetch("http://127.0.0.1:7825/ingest/13c4f211-da4f-48ef-89dc-52b4dac68179", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-Debug-Session-Id": "b2bfa8" },
        body: JSON.stringify({
          sessionId: "b2bfa8",
          runId: "timeline-pan",
          hypothesisId: "H6-H7",
          location: "App.tsx:handlePan",
          message: "Timeline/chart pan",
          data: {
            panCount,
            debounceFetch,
            next,
            full,
            syncFiltersNow: debounceFetch,
          },
          timestamp: Date.now(),
        }),
      }).catch(() => {});
    }
    // #endregion
    startTransition(() => {
      setView((prev) => {
        const cur = prev.viewRange;
        if (cur && cur[0] === next[0] && cur[1] === next[1]) {
          return prev;
        }
        return { ...prev, viewRange: next };
      });
    });
    if (!debounceFetch) {
      return;
    }
    const synced = syncFiltersFromView(full, next);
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

        <RankingTable
          rows={ranking}
          selectedLoc={filters.loc}
          note={rankNote}
          onSelect={selectLocation}
        />

        <section className="card">
          <Filters
            meta={meta}
            filters={filters}
            activePreset={activePreset}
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
              const next = { days: 0, from, to: filters.to };
              setFilters((prev) => ({ ...prev, ...next }));
              commitFetchWindow(next);
              setView((prev) => ({ ...prev, viewRange: null }));
            }}
            onToChange={(to) => {
              const next = { days: 0, from: filters.from, to };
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

          <SeriesCharts
            points={chartPts}
            trafficPoints={trafficPts}
            alertsInView={alertsInView}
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
              selectAlert(key, false);
            }}
            onViewRangeChange={handlePan}
          />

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
