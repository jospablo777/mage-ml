/**
 * A chart scale's domain from its values: only finite numbers count, so a missing value
 * (a block still running has no runtime) cannot make every point NaN. No finite value gives
 * [0, 1]; a single value is widened around itself, since a scale over [v, v] divides by zero.
 * A loop, not Math.min(...values), which overflows the stack past about 100,000 values.
 */
export function finiteDomain(values: unknown[]): [number, number] {
  let min = Infinity;
  let max = -Infinity;
  for (const value of values) {
    if (typeof value === 'number' && Number.isFinite(value)) {
      if (value < min) min = value;
      if (value > max) max = value;
    }
  }
  if (min === Infinity) {
    return [0, 1];
  }
  if (min === max) {
    const pad = Math.abs(min) / 2 || 1;
    return [min - pad, max + pad];
  }
  return [min, max];
}

/** Whether a value can be drawn: a finite number. */
export function isDrawable(value: unknown): boolean {
  return typeof value === 'number' && Number.isFinite(value);
}
