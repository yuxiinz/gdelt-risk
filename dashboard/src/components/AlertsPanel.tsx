import type { MouseEvent, ReactElement } from "react";
import type { Alert, AlertNewsResponse, EvidenceItem } from "../api/types.ts";
import {
  alertKey,
  describeUnit,
  fmt,
  fmtTime,
  safeUrl,
} from "../state/dashboard.ts";

export type AlertsPanelProps = {
  /** Alerts visible in the current chart window (list body). */
  alerts: ReadonlyArray<Alert>;
  /** Resolved selected alert from overview ∪ window pool (may be off-list). */
  selectedAlert: Alert | null;
  selectedAlertKey: string | null;
  showAllAlerts: boolean;
  /** News payload for the selected alert (from `/api/alert_news`). */
  selectedNews: AlertNewsResponse | undefined;
  newsLoading: boolean;
  newsError: string | null;
  onSelectAlert: (key: string, centerIfOffscreen: boolean) => void;
  onCloseSelected: () => void;
  onShowAll: () => void;
};

const ALERT_LIST_LIMIT = 25;

/**
 * Merge stored evidence with lazy-loaded news for display.
 */
function evidenceFor(
  alert: Alert,
  isSelected: boolean,
  selectedNews: AlertNewsResponse | undefined,
): EvidenceItem[] {
  if (alert.evidence && alert.evidence.length > 0) {
    return alert.evidence;
  }
  if (isSelected && selectedNews?.evidence && selectedNews.evidence.length > 0) {
    return selectedNews.evidence;
  }
  return [];
}

/**
 * Evidence / news block under an alert (selected or list row).
 */
function AlertEvidence({
  alert,
  isSelected,
  selectedNews,
  newsLoading,
  newsError,
}: {
  alert: Alert;
  isSelected: boolean;
  selectedNews: AlertNewsResponse | undefined;
  newsLoading: boolean;
  newsError: string | null;
}): ReactElement {
  if (isSelected && newsLoading) {
    return (
      <div className="meta" style={{ marginTop: 4 }}>
        Fetching related GDELT news articles for this alert…
      </div>
    );
  }
  if (isSelected && newsError) {
    return (
      <div className="meta" style={{ marginTop: 4 }}>
        Could not load news links ({newsError}). Restart <code>serving.api</code> if it was
        already running before the update.
      </div>
    );
  }

  const evidence = evidenceFor(alert, isSelected, selectedNews);
  if (evidence.length > 0) {
    const approx = isSelected && selectedNews?.approximate === true;
    return (
      <>
        {approx ? (
          <div className="meta" style={{ marginTop: 4 }}>
            Recomputed from the GDELT files of this 24 h window (approximate: this alert has no
            stored breakdown).
          </div>
        ) : null}
        <ul className="ev">
          {evidence.map((item) => {
            const urls = (item.sample_urls ?? []).filter(safeUrl);
            return (
              <li key={item.unit}>
                <b>{describeUnit(item.unit)}</b>
                {` — contribution ${fmt(item.contribution, 2)}, ${item.new_urls_24h} new articles in 24 h`}
                {urls.map((url) => (
                  <span key={url}>
                    <br />
                    <a href={url} target="_blank" rel="noopener noreferrer">
                      {url}
                    </a>
                  </span>
                ))}
              </li>
            );
          })}
        </ul>
      </>
    );
  }

  if (isSelected) {
    return (
      <div className="meta" style={{ marginTop: 4 }}>
        No matching news links found for this 24 h window.
      </div>
    );
  }

  return (
    <div className="meta" style={{ marginTop: 4 }}>
      Click this alert (or ▲ on the chart) to load related GDELT news links.
    </div>
  );
}

/**
 * Selected-alert detail card + scrollable alerts list with evidence.
 * Parity with `#selected-alert` / `#alerts` in serving/static/index.html.
 */
export function AlertsPanel({
  alerts,
  selectedAlert,
  selectedAlertKey,
  showAllAlerts,
  selectedNews,
  newsLoading,
  newsError,
  onSelectAlert,
  onCloseSelected,
  onShowAll,
}: AlertsPanelProps): ReactElement {
  const limit = showAllAlerts ? alerts.length : ALERT_LIST_LIMIT;
  const shown = alerts.slice(0, limit);
  const hasMore = alerts.length > limit;

  /**
   * Ignore clicks on evidence links so selecting an alert does not steal navigation.
   */
  function handleRowClick(event: MouseEvent<HTMLLIElement>, key: string): void {
    if (event.target instanceof Element && event.target.closest("a")) {
      return;
    }
    onSelectAlert(key, true);
  }

  return (
    <>
      <div
        className="selected-alert"
        id="selected-alert"
        hidden={selectedAlert == null}
      >
        {selectedAlert ? (
          <>
            <div className="sa-top">
              <div className="head">
                <span className="badge alert">▲ Selected alert</span>{" "}
                <span className="when">{fmtTime(selectedAlert.time)}</span>
                <span className="meta">
                  {`z ${fmt(selectedAlert.z)} · long-run level ${fmt(selectedAlert.level_pct, 0)}% · ${selectedAlert.n_events} relevant events in 24 h`}
                  {selectedAlert.source === "batch" ? " · from batch history" : ""}
                </span>
              </div>
              <button type="button" id="sa-close" onClick={onCloseSelected}>
                Close
              </button>
            </div>
            <AlertEvidence
              alert={selectedAlert}
              isSelected
              selectedNews={selectedNews}
              newsLoading={newsLoading}
              newsError={newsError}
            />
          </>
        ) : null}
      </div>

      <h2 style={{ marginTop: 18 }}>Alerts and evidence</h2>
      <ul className="alerts" id="alerts">
        {alerts.length === 0 ? (
          <li className="empty">No alerts in this window.</li>
        ) : (
          <>
            {shown.map((alert) => {
              const key = alertKey(alert);
              const isSelected = key === selectedAlertKey;
              return (
                <li
                  key={key}
                  className={isSelected ? "selectable selected" : "selectable"}
                  data-key={key}
                  onClick={(event) => {
                    handleRowClick(event, key);
                  }}
                >
                  <div className="head">
                    <span className="badge alert">▲ Alert</span>
                    <span className="when">{fmtTime(alert.time)}</span>
                    <span className="meta">
                      {`z ${fmt(alert.z)} · long-run level ${fmt(alert.level_pct, 0)}% · ${alert.n_events} relevant events in 24 h`}
                      {alert.source === "batch" ? " · from batch history" : ""}
                    </span>
                  </div>
                  <AlertEvidence
                    alert={alert}
                    isSelected={isSelected}
                    selectedNews={selectedNews}
                    newsLoading={newsLoading}
                    newsError={newsError}
                  />
                </li>
              );
            })}
            {hasMore ? (
              <li style={{ border: 0 }}>
                <button type="button" id="alerts-more" onClick={onShowAll}>
                  {`Show all ${alerts.length} alerts in window`}
                </button>
              </li>
            ) : null}
          </>
        )}
      </ul>
    </>
  );
}
