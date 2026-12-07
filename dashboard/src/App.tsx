import type { ReactElement } from "react";
import { SWRConfig } from "swr";
import { useMeta, useStatusAndRanking } from "./api/hooks.ts";

/**
 * Phase-1 shell: wires SWR + proves meta/status data layer loads.
 * StatusBar / map / charts land in later todos — do not add layout here yet.
 */
function DashboardBootstrap(): ReactElement {
  const { data: meta, error: metaError, isLoading: metaLoading } = useMeta();
  const { data: live, error: liveError, isLoading: liveLoading } = useStatusAndRanking();

  const statusLine = metaLoading || liveLoading
    ? "Loading…"
    : metaError
      ? `Meta error: ${metaError.message}`
      : liveError
        ? `Status error: ${liveError.message}`
        : `Ready · ${meta?.locations.length ?? 0} locations · latest ${live?.status.latest ?? "—"}`;

  return (
    <>
      <header>
        <h1>Supply Chain Risk Monitor</h1>
        <div className="status">{statusLine}</div>
      </header>
      <main>
        <section className="card">
          <p className="empty">
            Dashboard scaffold (Phase 1). Shell UI, AmCharts map, and XY charts come next.
          </p>
        </section>
      </main>
    </>
  );
}

export default function App(): ReactElement {
  return (
    <SWRConfig
      value={{
        revalidateOnFocus: false,
        shouldRetryOnError: true,
        errorRetryCount: 3,
      }}
    >
      <DashboardBootstrap />
    </SWRConfig>
  );
}
