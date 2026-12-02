export type AfterRunType = {
  after: string;
  // The database trigger, which can be removed here; triggers only in triggers.yaml have none.
  id?: number;
  name?: string;
  run: string;
  when: 'completed' | 'failed' | 'any';
};
