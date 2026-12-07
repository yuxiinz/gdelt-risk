import type { KeyboardEvent, ReactElement } from "react";
import type { RankingRow } from "../api/types.ts";
import { fmt } from "../state/dashboard.ts";

export type RankingTableProps = {
  rows: RankingRow[];
  selectedLoc: string | null;
  /** Footnote under the table (primary signal / rules version). */
  note: string;
  onSelect: (locationId: string) => void;
};

/**
 * Ranked locations table with z, long-run level bar, and alert badge.
 * Parity with `renderRanking` in serving/static/index.html.
 */
export function RankingTable({
  rows,
  selectedLoc,
  note,
  onSelect,
}: RankingTableProps): ReactElement {
  /**
   * Activate a row via Enter / Space for keyboard parity with click.
   */
  function handleKeyDown(event: KeyboardEvent<HTMLTableRowElement>, locationId: string): void {
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      onSelect(locationId);
    }
  }

  return (
    <section className="card">
      <h2>Locations</h2>
      <table>
        <thead>
          <tr>
            <th>Location</th>
            <th className="num">z</th>
            <th>Long-run level</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const selected = row.id === selectedLoc;
            const levelWidth = row.level_pct ?? 0;
            return (
              <tr
                key={row.id}
                className={selected ? "loc selected" : "loc"}
                data-id={row.id}
                tabIndex={0}
                role="button"
                aria-pressed={selected}
                onClick={() => {
                  onSelect(row.id);
                }}
                onKeyDown={(event) => {
                  handleKeyDown(event, row.id);
                }}
              >
                <td>{row.name}</td>
                <td className="num">{fmt(row.z)}</td>
                <td>
                  <div
                    className="bar"
                    title={`${fmt(row.level_pct, 0)}th percentile of history`}
                  >
                    <span style={{ width: `${levelWidth}%` }} />
                  </div>
                </td>
                <td>
                  {row.alert_24h ? (
                    <span className="badge alert">▲ Alert</span>
                  ) : (
                    <span className="badge ok">Normal</span>
                  )}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <p className="note">{note}</p>
    </section>
  );
}
