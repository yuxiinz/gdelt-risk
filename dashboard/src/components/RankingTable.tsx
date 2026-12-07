import { useState, type KeyboardEvent, type ReactElement } from "react";
import type { RankingRow } from "../api/types.ts";
import { fmt } from "../state/dashboard.ts";

export type RankingTableProps = {
  rows: RankingRow[];
  selectedLoc: string | null;
  onSelect: (locationId: string) => void;
};

/** Sortable ranking columns (API default is z descending). */
type SortKey = "name" | "z" | "level_pct" | "status";
type SortDir = "asc" | "desc";

type SortState = {
  key: SortKey;
  dir: SortDir;
};

/**
 * Compare nullable numbers; nulls always sort last regardless of direction.
 */
function compareNullableNumber(
  a: number | null,
  b: number | null,
  dir: SortDir,
): number {
  if (a == null && b == null) {
    return 0;
  }
  if (a == null) {
    return 1;
  }
  if (b == null) {
    return -1;
  }
  return dir === "asc" ? a - b : b - a;
}

/**
 * Sort ranking rows by the active column (stable secondary key: name).
 */
function sortRows(rows: ReadonlyArray<RankingRow>, sort: SortState): RankingRow[] {
  const copy = [...rows];
  copy.sort((left, right) => {
    let primary = 0;
    switch (sort.key) {
      case "name":
        primary =
          sort.dir === "asc"
            ? left.name.localeCompare(right.name)
            : right.name.localeCompare(left.name);
        break;
      case "z":
        primary = compareNullableNumber(left.z, right.z, sort.dir);
        break;
      case "level_pct":
        primary = compareNullableNumber(left.level_pct, right.level_pct, sort.dir);
        break;
      case "status": {
        const leftAlert = left.alert_24h ? 1 : 0;
        const rightAlert = right.alert_24h ? 1 : 0;
        primary =
          sort.dir === "asc" ? leftAlert - rightAlert : rightAlert - leftAlert;
        break;
      }
      default: {
        const _exhaustive: never = sort.key;
        return _exhaustive;
      }
    }
    if (primary !== 0) {
      return primary;
    }
    return left.name.localeCompare(right.name);
  });
  return copy;
}

/**
 * Accessible sort indicator for the active column.
 */
function sortMark(active: boolean, dir: SortDir): string {
  if (!active) {
    return "";
  }
  return dir === "asc" ? " ↑" : " ↓";
}

/**
 * Ranked locations table with z, long-run level bar, and alert badge.
 * Column headers toggle ascending / descending sort.
 */
export function RankingTable({
  rows,
  selectedLoc,
  onSelect,
}: RankingTableProps): ReactElement {
  const [sort, setSort] = useState<SortState>({ key: "z", dir: "desc" });
  const sortedRows = sortRows(rows, sort);

  /**
   * Toggle sort: same column flips direction; new column uses a sensible default.
   */
  function handleSort(key: SortKey): void {
    setSort((prev) => {
      if (prev.key === key) {
        return { key, dir: prev.dir === "asc" ? "desc" : "asc" };
      }
      // Text columns default high→low; location defaults A→Z.
      const dir: SortDir = key === "name" ? "asc" : "desc";
      return { key, dir };
    });
  }

  /**
   * Activate a row via Enter / Space for keyboard parity with click.
   */
  function handleKeyDown(event: KeyboardEvent<HTMLTableRowElement>, locationId: string): void {
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      onSelect(locationId);
    }
  }

  /**
   * Build a sortable `<th>` button with aria-sort.
   */
  function renderSortHeader(
    key: SortKey,
    label: string,
    className?: string,
  ): ReactElement {
    const active = sort.key === key;
    const ariaSort = active
      ? sort.dir === "asc"
        ? "ascending"
        : "descending"
      : "none";
    return (
      <th className={className} aria-sort={ariaSort}>
        <button
          type="button"
          className={`sort-th${active ? " is-active" : ""}`}
          onClick={() => {
            handleSort(key);
          }}
        >
          {label}
          <span className="sort-mark" aria-hidden="true">
            {sortMark(active, sort.dir)}
          </span>
        </button>
      </th>
    );
  }

  return (
    <section className="card">
      <h2>Locations</h2>
      <table>
        <thead>
          <tr>
            {renderSortHeader("name", "Location")}
            {renderSortHeader("z", "z", "num")}
            {renderSortHeader("level_pct", "Long-run level")}
            {renderSortHeader("status", "Status")}
          </tr>
        </thead>
        <tbody>
          {sortedRows.map((row) => {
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
    </section>
  );
}
