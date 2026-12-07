export const LOCAL_STORAGE_TERMINAL_ITEMS = 'terminal_items';

export type CachedItemType = {
  // The name the user gave the tab; the shell keeps its uuid.
  name?: string;
  selected: boolean;
  uuid: string;
};
