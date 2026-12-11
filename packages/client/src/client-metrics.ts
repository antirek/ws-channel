/** Optional browser→server metrics (via request `client.metrics`). */

export type ClientMetricsFlags = {
  /** Time from start() to first ready (ms). */
  ttfr?: boolean;
  /** Attached tab count (SharedWorker ports / 1 for direct). */
  tabs?: boolean;
};

/** `true` = ttfr+tabs; `{ ttfr: true }` = only those fields; omit/false = off. */
export type ClientMetricsOption = boolean | ClientMetricsFlags;

export type ClientMetricsPayload = {
  v: 1;
  ttfrMs?: number;
  tabs?: number;
  sharedMode?: string;
  channelKey?: string;
  /** Why this report was sent */
  trigger: 'ready' | 'tabs' | 'manual';
};

export function normalizeClientMetricsOption(
  option: ClientMetricsOption | undefined,
): {enabled: boolean; ttfr: boolean; tabs: boolean} {
  if (!option) return {enabled: false, ttfr: false, tabs: false};
  if (option === true) return {enabled: true, ttfr: true, tabs: true};
  const hasTtfr = Object.prototype.hasOwnProperty.call(option, 'ttfr');
  const hasTabs = Object.prototype.hasOwnProperty.call(option, 'tabs');
  if (!hasTtfr && !hasTabs) return {enabled: true, ttfr: true, tabs: true};
  const ttfr = hasTtfr ? option.ttfr === true : false;
  const tabs = hasTabs ? option.tabs === true : false;
  return {enabled: ttfr || tabs, ttfr, tabs};
}

export const CLIENT_METRICS_METHOD = 'client.metrics' as const;
