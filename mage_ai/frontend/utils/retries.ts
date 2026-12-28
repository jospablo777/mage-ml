// never_retry in a retry_config: the error types and texts that end a block's attempts. The
// settings pages edit it as one line of text, with commas between its entries.

type NeverRetryType = (number | string)[] | number | string | null;

export function neverRetryText(value?: NeverRetryType): string {
  return Array.isArray(value) ? value.join(', ') : String(value ?? '');
}

// The retry_config to save, with never_retry as a list; an empty one inherits, as a blank
// delay does.
export function retryConfigToSave<T extends { never_retry?: NeverRetryType }>(config?: T): T {
  if (typeof config?.never_retry !== 'string') {
    return config;
  }
  const entries = config.never_retry.split(',').map(entry => entry.trim()).filter(Boolean);

  return { ...config, never_retry: entries.length ? entries : null };
}
