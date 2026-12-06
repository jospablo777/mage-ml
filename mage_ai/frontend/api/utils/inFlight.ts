// Writes in flight, by method, URL and body. A second identical write sent before the first
// answers (a double click on a slow server: Run now started a pipeline twice, I-886) is not
// sent again: it gets the first's answer (I-941). Reads and uploads are not grouped.
const writesInFlight = new Map<string, Promise<any>>();

export function writeKey(method: string, url: string, body: any): string | null {
  if (!method || method.toUpperCase() === 'GET') {
    return null;
  }
  if (body !== undefined && body !== null && typeof body !== 'string') {
    return null;
  }

  return `${method.toUpperCase()} ${url} ${body || ''}`;
}

export function onceInFlight<T>(key: string | null, start: () => Promise<T>): Promise<T> {
  if (!key) {
    return start();
  }
  const running = writesInFlight.get(key);
  if (running) {
    return running;
  }
  const promise = start().finally(() => writesInFlight.delete(key));
  writesInFlight.set(key, promise);

  return promise;
}
