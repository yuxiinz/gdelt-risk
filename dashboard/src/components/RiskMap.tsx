import {
  useEffect,
  useEffectEvent,
  useRef,
  useState,
  type ReactElement,
} from "react";
import type { Root } from "@amcharts/amcharts5";
import type { MapPointSeries } from "@amcharts/amcharts5/map";
import type { LocationMeta, MapMetric, RankingRow } from "../api/types.ts";
import { fmt, heatColor, heatIntensity } from "../state/dashboard.ts";

/**
 * Props for the AmCharts world risk map.
 * Wired by App: locations + ranking drive dots; metric toggle rebinds point data.
 */
export type RiskMapProps = {
  locations: ReadonlyArray<LocationMeta>;
  ranking: ReadonlyArray<RankingRow>;
  selectedLoc: string | null;
  mapMetric: MapMetric;
  alertZ: number;
  /** Select a location (same as ranking click). */
  onSelectLocation: (locationId: string) => void;
  /** Switch heatmap metric (Risk z vs long-run %). */
  onMapMetricChange: (metric: MapMetric) => void;
};

/** Per-point datum bound to MapPointSeries (lat/lon + heat + tooltip fields). */
type MapPointDatum = {
  id: string;
  name: string;
  shortName: string;
  latitude: number;
  longitude: number;
  z: number | null;
  level_pct: number | null;
  n_events: number | null;
  alert_24h: boolean;
  intensity: number;
  fill: string;
  radius: number;
  selected: boolean;
  tipHtml: string;
};

type ChartApi = {
  root: Root;
  pointSeries: MapPointSeries;
};

/** Label nudge in px for crowded choke-point labels (parity with legacy SVG). */
const LABEL_OFFSET: Readonly<Record<string, readonly [number, number]>> = {
  bab_el_mandeb: [10, 10],
  suez: [-10, -10],
  hormuz: [10, -8],
  bosporus: [0, -10],
  luzon: [10, 8],
  taiwan_strait: [-10, -10],
  panama: [-10, 12],
  baltimore: [10, -8],
  malacca: [-10, 12],
  dover: [-10, -10],
};

const DEFAULT_ALERT_Z = 3;
const CRITICAL_HEX = "#d03b3b";

/**
 * Narrow unknown AmCharts dataContext to our point datum.
 */
function isMapPointDatum(value: unknown): value is MapPointDatum {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  if (!("id" in value) || !("latitude" in value) || !("longitude" in value)) {
    return false;
  }
  return typeof value.id === "string";
}

/**
 * Escape text for AmCharts tooltipHTML.
 */
function escapeHtml(raw: string): string {
  return raw
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

/**
 * Compact map label (drop common geographic suffixes).
 */
function shortLocationName(name: string): string {
  return name
    .replace(" Strait", "")
    .replace(" Canal", "")
    .replace("Strait of ", "")
    .replace("Port of ", "");
}

/**
 * Read a CSS custom property from `:root`, with fallback.
 */
function cssVar(name: string, fallback: string): string {
  if (typeof document === "undefined") {
    return fallback;
  }
  const value = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  return value.length > 0 ? value : fallback;
}

/**
 * Build MapPointSeries rows from meta locations + live ranking.
 */
function buildPointData(
  locations: ReadonlyArray<LocationMeta>,
  ranking: ReadonlyArray<RankingRow>,
  selectedLoc: string | null,
  mapMetric: MapMetric,
  alertZ: number,
): MapPointDatum[] {
  const byId = new Map<string, RankingRow>();
  for (const row of ranking) {
    byId.set(row.id, row);
  }

  return locations.map((loc) => {
    const row = byId.get(loc.id);
    const z = row?.z ?? null;
    const level_pct = row?.level_pct ?? null;
    const n_events = row?.n_events ?? null;
    const alert_24h = row?.alert_24h ?? false;
    const intensity = heatIntensity({ z, level_pct }, mapMetric, alertZ);
    const fill = heatColor(intensity);
    const levelText = level_pct == null ? "–" : `${fmt(level_pct, 0)}%`;
    const eventsText = n_events == null ? "–" : String(n_events);
    const alertBit = alert_24h
      ? ` · <span style="color:${CRITICAL_HEX}">▲ Alert 24h</span>`
      : "";

    return {
      id: loc.id,
      name: loc.name,
      shortName: shortLocationName(loc.name),
      latitude: loc.lat,
      longitude: loc.lon,
      z,
      level_pct,
      n_events,
      alert_24h,
      intensity,
      fill,
      radius: 4 + intensity * 3,
      selected: loc.id === selectedLoc,
      tipHtml: [
        `<div><b>${escapeHtml(loc.name)}</b></div>`,
        `<div style="opacity:.75;margin-top:2px">z: <b>${fmt(z)}</b> · level: <b>${escapeHtml(levelText)}</b></div>`,
        `<div style="opacity:.75;margin-top:2px">events (24h): <b>${escapeHtml(eventsText)}</b>${alertBit}</div>`,
      ].join(""),
    };
  });
}

/**
 * AmCharts MapChart: worldLow basemap + risk-sized dots; pulse currently on all
 * locations (alert-only gate commented out for easy revert).
 * Chart modules are dynamic-imported; root is disposed on unmount.
 */
export function RiskMap({
  locations,
  ranking,
  selectedLoc,
  mapMetric,
  alertZ,
  onSelectLocation,
  onMapMetricChange,
}: RiskMapProps): ReactElement {
  const hostRef = useRef<HTMLDivElement | null>(null);
  const apiRef = useRef<ChartApi | null>(null);
  const [loadState, setLoadState] = useState<"loading" | "ready" | "error">("loading");
  const [loadError, setLoadError] = useState<string | null>(null);

  const selectLocation = useEffectEvent((locationId: string) => {
    onSelectLocation(locationId);
  });

  /**
   * Push latest point data into the series without remounting the chart
   * (metric toggle / ranking poll / selection).
   */
  const syncPoints = useEffectEvent((api: ChartApi) => {
    const data = buildPointData(
      locations,
      ranking,
      selectedLoc,
      mapMetric,
      Number.isFinite(alertZ) ? alertZ : DEFAULT_ALERT_Z,
    );
    api.pointSeries.data.setAll(data);
  });

  // Create chart once; dispose Root on unmount (useAmChart-equivalent).
  useEffect(() => {
    const host = hostRef.current;
    if (!host) {
      return;
    }

    let cancelled = false;
    let root: Root | undefined;

    void (async () => {
      try {
        const [am5, am5map, worldLowMod, animatedMod] = await Promise.all([
          import("@amcharts/amcharts5"),
          import("@amcharts/amcharts5/map"),
          import("@amcharts/amcharts5-geodata/worldLow"),
          import("@amcharts/amcharts5/themes/Animated"),
        ]);

        if (cancelled) {
          return;
        }

        const worldLow = worldLowMod.default;
        const Animated = animatedMod.default;

        root = am5.Root.new(host);
        if (cancelled) {
          root.dispose();
          root = undefined;
          return;
        }

        root.setThemes([Animated.new(root)]);
        root.container.setAll({
          width: am5.percent(100),
          height: am5.percent(100),
        });

        const pageColor = cssVar("--page", "#f7f6f2");
        const surfaceColor = cssVar("--surface", "#ffffff");
        const borderColor = cssVar("--border", "#e2e0d8");
        const inkColor = cssVar("--ink", "#0b0b0b");
        const inkMuted = cssVar("--ink-2", "#52514e");

        const chart = root.container.children.push(
          am5map.MapChart.new(root, {
            panX: "translateX",
            panY: "translateY",
            wheelX: "zoom",
            wheelY: "zoom",
            projection: am5map.geoMercator(),
            homeGeoPoint: { longitude: 40, latitude: 20 },
            homeZoomLevel: 1.15,
          }),
        );

        const polygonSeries = chart.series.push(
          am5map.MapPolygonSeries.new(root, {
            geoJSON: worldLow,
            exclude: ["AQ"],
          }),
        );
        polygonSeries.mapPolygons.template.setAll({
          fill: am5.color(surfaceColor),
          fillOpacity: 1,
          stroke: am5.color(borderColor),
          strokeWidth: 0.7,
          tooltipText: undefined,
          interactive: false,
        });

        const pointSeries = chart.series.push(
          am5map.MapPointSeries.new(root, {
            latitudeField: "latitude",
            longitudeField: "longitude",
          }),
        );

        pointSeries.bullets.push((bulletRoot, _series, dataItem) => {
          const ctx = dataItem.dataContext;
          if (!isMapPointDatum(ctx)) {
            return am5.Bullet.new(bulletRoot, {
              sprite: am5.Circle.new(bulletRoot, { radius: 0, opacity: 0 }),
            });
          }

          const container = am5.Container.new(bulletRoot, {
            cursorOverStyle: "pointer",
          });

          // OLD: pulse only when alert_24h — restore by uncommenting this
          // block and deleting the always-on pulse below.
          // if (ctx.alert_24h) {
          //   container.children.push(
          //     am5.Circle.new(bulletRoot, {
          //       radius: 6,
          //       fillOpacity: 0,
          //       stroke: am5.color(CRITICAL_HEX),
          //       strokeWidth: 1.6,
          //       strokeOpacity: 0.9,
          //       // loops: 0 = forever in AmCharts animation settings
          //       animations: [
          //         {
          //           key: "radius",
          //           from: 6,
          //           to: 22,
          //           duration: 2000,
          //           easing: "cubic",
          //           ease: "out",
          //           loops: 0,
          //         },
          //         {
          //           key: "strokeOpacity",
          //           from: 0.9,
          //           to: 0,
          //           duration: 2000,
          //           easing: "cubic",
          //           ease: "out",
          //           loops: 0,
          //         },
          //       ],
          //     }),
          //   );
          // }

          // NEW: pulse every location all the time.
          container.children.push(
            am5.Circle.new(bulletRoot, {
              radius: 6,
              fillOpacity: 0,
              stroke: am5.color(CRITICAL_HEX),
              strokeWidth: 1.6,
              strokeOpacity: 0.9,
              // loops: 0 = forever in AmCharts animation settings
              animations: [
                {
                  key: "radius",
                  from: 6,
                  to: 22,
                  duration: 2000,
                  easing: "cubic",
                  ease: "out",
                  loops: 0,
                },
                {
                  key: "strokeOpacity",
                  from: 0.9,
                  to: 0,
                  duration: 2000,
                  easing: "cubic",
                  ease: "out",
                  loops: 0,
                },
              ],
            }),
          );

          if (ctx.selected) {
            container.children.push(
              am5.Circle.new(bulletRoot, {
                radius: 8.5,
                fillOpacity: 0,
                stroke: am5.color(inkColor),
                strokeWidth: 1.5,
              }),
            );
          }

          const core = am5.Circle.new(bulletRoot, {
            radius: ctx.radius,
            fill: am5.color(ctx.fill),
            stroke: am5.color(pageColor),
            strokeWidth: 1.5,
            tooltipHTML: ctx.tipHtml,
          });
          core.events.on("click", () => {
            const latest = dataItem.dataContext;
            if (isMapPointDatum(latest)) {
              selectLocation(latest.id);
            }
          });
          container.children.push(core);

          const offset = LABEL_OFFSET[ctx.id] ?? ([8, -8] as const);
          const [dx, dy] = offset;
          container.children.push(
            am5.Label.new(bulletRoot, {
              text: ctx.shortName,
              populateText: false,
              fontSize: 9.5,
              fontWeight: ctx.selected ? "700" : "500",
              fill: am5.color(ctx.selected ? inkColor : inkMuted),
              centerX: dx < 0 ? am5.p100 : dx > 0 ? am5.p0 : am5.p50,
              centerY: am5.p50,
              dx,
              dy,
              interactive: false,
            }),
          );

          return am5.Bullet.new(bulletRoot, { sprite: container });
        });

        if (cancelled) {
          root.dispose();
          root = undefined;
          return;
        }

        chart.appear(600, 100);

        const api: ChartApi = { root, pointSeries };
        apiRef.current = api;
        syncPoints(api);
        setLoadState("ready");
        setLoadError(null);
      } catch (err) {
        if (root && !root.isDisposed()) {
          root.dispose();
          root = undefined;
        }
        if (!cancelled) {
          setLoadState("error");
          setLoadError(err instanceof Error ? err.message : "Failed to load map");
        }
      }
    })();

    return () => {
      cancelled = true;
      apiRef.current = null;
      if (root) {
        root.dispose();
      }
    };
  }, []);

  // Rebind point data when ranking / metric / selection changes (no chart remount).
  useEffect(() => {
    const api = apiRef.current;
    if (!api || api.root.isDisposed()) {
      return;
    }
    syncPoints(api);
  }, [locations, ranking, selectedLoc, mapMetric, alertZ]);

  return (
    <section className="card map-card">
      <div className="map-head">
        <h2>Global Risk Heatmap</h2>
        <div className="map-legend">
          <span className="map-scale">
            Cool <i aria-hidden="true" /> Critical
          </span>
          <span>Glow radius &amp; intensity reflect active risk</span>
          <span className="seg" id="map-metric">
            <button
              type="button"
              data-m="z"
              className={mapMetric === "z" ? "on" : undefined}
              aria-pressed={mapMetric === "z"}
              onClick={() => {
                onMapMetricChange("z");
              }}
            >
              Risk z
            </button>
            <button
              type="button"
              data-m="level"
              className={mapMetric === "level" ? "on" : undefined}
              aria-pressed={mapMetric === "level"}
              onClick={() => {
                onMapMetricChange("level");
              }}
            >
              Long-run %
            </button>
          </span>
        </div>
      </div>
      <div className="map-wrap" id="world-map">
        {loadState === "loading" ? (
          <p className="empty" style={{ position: "absolute", zIndex: 1, inset: 0 }}>
            Map loading…
          </p>
        ) : null}
        {loadState === "error" ? (
          <p className="empty" style={{ position: "absolute", zIndex: 1, inset: 0 }}>
            Map failed to load{loadError ? `: ${loadError}` : ""}
          </p>
        ) : null}
        {/* Host stays laid out (not display:none) so AmCharts can measure on init. */}
        <div
          ref={hostRef}
          className="map-chart-host"
          style={{
            width: "100%",
            height: "380px",
            opacity: loadState === "ready" ? 1 : 0,
          }}
          role="img"
          aria-label="World map of supply-chain risk by location"
        />
      </div>
    </section>
  );
}
