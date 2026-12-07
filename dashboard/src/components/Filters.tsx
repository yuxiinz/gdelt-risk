import type { ChangeEvent, ReactElement } from "react";
import type { MetaResponse } from "../api/types.ts";
import {
  RANGE_PRESETS,
  signalsForVariant,
  signalLabel,
  variantLabel,
  type DashboardFilters,
} from "../state/dashboard.ts";

export type FiltersProps = {
  meta: MetaResponse;
  filters: DashboardFilters;
  /**
   * Which range preset button is highlighted. `null` when from/to are custom.
   * Pass `filters.days` when from/to are empty; `null` otherwise.
   */
  activePreset: number | null;
  /**
   * Dates mirrored from the current view window when `filters.from` / `filters.to`
   * are empty (trailing-day presets keep those blank for live-edge / API mode).
   */
  mirrorFrom: string;
  mirrorTo: string;
  onLocationChange: (locationId: string) => void;
  onVariantChange: (variant: string) => void;
  onSignalChange: (signal: string) => void;
  onRangePreset: (days: number) => void;
  onFromChange: (from: string) => void;
  onToChange: (to: string) => void;
};

/**
 * Location / variant / signal selects plus trailing-day presets and date inputs.
 * Parity with the filter bar in serving/static/index.html.
 */
export function Filters({
  meta,
  filters,
  activePreset,
  mirrorFrom,
  mirrorTo,
  onLocationChange,
  onVariantChange,
  onSignalChange,
  onRangePreset,
  onFromChange,
  onToChange,
}: FiltersProps): ReactElement {
  const allowedSignals = filters.variant
    ? signalsForVariant(meta, filters.variant)
    : meta.signals;
  /** Show mirrored view-window days until the user picks an explicit from/to. */
  const fromValue = filters.from || mirrorFrom;
  const toValue = filters.to || mirrorTo;

  /**
   * Select change helpers keep handlers typed without inline casts.
   */
  function handleLoc(event: ChangeEvent<HTMLSelectElement>): void {
    onLocationChange(event.target.value);
  }

  function handleVariant(event: ChangeEvent<HTMLSelectElement>): void {
    onVariantChange(event.target.value);
  }

  function handleSignal(event: ChangeEvent<HTMLSelectElement>): void {
    onSignalChange(event.target.value);
  }

  function handleFrom(event: ChangeEvent<HTMLInputElement>): void {
    onFromChange(event.target.value);
  }

  function handleTo(event: ChangeEvent<HTMLInputElement>): void {
    onToChange(event.target.value);
  }

  return (
    <div className="filters">
      <label>
        Location{" "}
        <select
          id="f-loc"
          value={filters.loc ?? ""}
          onChange={handleLoc}
        >
          {meta.locations.map((loc) => (
            <option key={loc.id} value={loc.id}>
              {loc.name}
            </option>
          ))}
        </select>
      </label>
      <label>
        Location match{" "}
        <select
          id="f-var"
          value={filters.variant ?? ""}
          onChange={handleVariant}
        >
          {meta.variants.map((variant) => (
            <option key={variant} value={variant}>
              {variantLabel(variant)}
            </option>
          ))}
        </select>
      </label>
      <label>
        Signal{" "}
        <select
          id="f-sig"
          value={filters.signal ?? ""}
          onChange={handleSignal}
        >
          {meta.signals.map((signal) => (
            <option
              key={signal}
              value={signal}
              disabled={!allowedSignals.includes(signal)}
            >
              {signalLabel(signal)}
            </option>
          ))}
        </select>
      </label>
      <span className="seg" id="f-range">
        {RANGE_PRESETS.map((days) => (
          <button
            key={days}
            type="button"
            data-d={days}
            className={activePreset === days ? "on" : undefined}
            onClick={() => {
              onRangePreset(days);
            }}
          >
            {`${days}d`}
          </button>
        ))}
        <button
          type="button"
          data-d={0}
          className={activePreset === 0 ? "on" : undefined}
          onClick={() => {
            onRangePreset(0);
          }}
        >
          All
        </button>
      </span>
      <label>
        From{" "}
        <input
          type="date"
          id="f-from"
          value={fromValue}
          onChange={handleFrom}
        />
      </label>
      <label>
        To{" "}
        <input
          type="date"
          id="f-to"
          value={toValue}
          onChange={handleTo}
        />
      </label>
    </div>
  );
}
