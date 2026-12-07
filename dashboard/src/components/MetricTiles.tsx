import type { ReactElement } from "react";

export type MetricTile = {
  label: string;
  value: string;
  sub: string;
};

export type MetricTilesProps = {
  /** Null / empty while the series has no points yet. */
  tiles: ReadonlyArray<MetricTile> | null;
  emptyMessage?: string;
};

/**
 * Four summary tiles above the charts (z, level, events, alerts in view).
 * Parity with `#tiles` in serving/static/index.html.
 */
export function MetricTiles({
  tiles,
  emptyMessage = "No data for this series yet.",
}: MetricTilesProps): ReactElement {
  if (!tiles || tiles.length === 0) {
    return (
      <div className="tiles" id="tiles">
        <p className="empty">{emptyMessage}</p>
      </div>
    );
  }

  return (
    <div className="tiles" id="tiles">
      {tiles.map((tile) => (
        <div className="tile" key={tile.label}>
          <div className="k">{tile.label}</div>
          <div className="v">{tile.value}</div>
          <div className="s">{tile.sub}</div>
        </div>
      ))}
    </div>
  );
}
