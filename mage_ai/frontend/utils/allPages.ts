// Every record of a paged API list: pages of pageSize from offset 0 until the API says there
// is no next page. The API answers at most 10,000 records a page (MAX_PAGE_SIZE), so one
// request for "everything" was cut at 10,000 without a word.
export type Page<T> = { next: boolean; records: T[] };

export async function allPages<T>(
  fetchPage: (offset: number, limit: number) => Promise<Page<T>>,
  pageSize: number,
  // A record's identity: a list that grows at its start while it is read shifts its rows,
  // and a page repeats the last rows of the one before. Those are dropped.
  keyOf?: (record: T) => number | string,
): Promise<T[]> {
  const records: T[] = [];
  const seen = new Set<number | string>();
  for (let offset = 0; ; offset += pageSize) {
    const page = await fetchPage(offset, pageSize);
    for (const record of page.records) {
      const key = keyOf?.(record);
      if (key === undefined || !seen.has(key)) {
        if (key !== undefined) {
          seen.add(key);
        }
        records.push(record);
      }
    }
    // An empty page ends it too: a list that says next with nothing in it would not.
    if (!page.next || page.records.length === 0) {
      return records;
    }
  }
}
