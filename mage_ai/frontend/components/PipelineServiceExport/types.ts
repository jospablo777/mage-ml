export const DOCS = 'https://github.com/jospablo777/mage-ml/blob/master/docs-md/production';
export const GUIDE_URL = `${DOCS}/export-a-service.md`;
export const DEPLOY_URL = `${DOCS}/pipeline-services.md#deploy`;
export const DEPLOY_TARGETS = ['Kubernetes', 'Cloud Run', 'Code Engine', 'Container Apps', 'ECS'];
export const PREVIEW_DELAY_MS = 450;
export const POLL_MS = 300;

export const LANGUAGE_NAMES = {
  python: 'Python',
  r: 'R',
  rust: 'Rust',
  sql: 'SQL',
};

export type ServiceExportBlock = {
  // The conditional blocks that decide whether it runs.
  conditions?: string[];
  language: string;
  type: string;
  uuid: string;
};

// A stream's source or sink: the block it is, its kind and its topics (Kafka).
export type ServiceStreamConnector = {
  after?: string;
  kind: string;
  name: string;
  topics: string[];
};

export type ServiceExportTrigger = {
  active: boolean;
  kind: string;
  name: string;
  schedule?: string;
};

// A model the service embeds: from the check, the registry version it points to; from the
// export, also its size.
export type ServiceModelType = {
  aliases?: string[];
  feature_service?: string;
  flavors?: string[];
  name: string;
  registered_name?: string;
  run_id?: string;
  size_bytes?: number;
  tags?: { [key: string]: string };
  uri: string;
  version?: string;
};

export type ServiceExportType = {
  download_token?: string;
  environment?: { name: string; required: boolean; secret: boolean }[];
  files?: string[];
  models?: ServiceModelType[];
  name: string;
  notes?: string[];
  packages?: { [name: string]: string };
  path?: string;
  pipelines?: {
    blocks: ServiceExportBlock[];
    max_concurrent_runs: number;
    stream?: { sinks: ServiceStreamConnector[]; source: ServiceStreamConnector };
    triggers: ServiceExportTrigger[];
    uuid: string;
  }[];
  problems?: string[];
  progress?: number;
  stage?: string;
  state?: 'running' | 'completed' | 'failed';
};

// Where the shown progress may go in each stage: a stage reports when it starts, and the
// bar moves toward the next stage's start while it runs, never past it.
export const STAGE_CEILINGS = [
  [0.6, 0.55],
  [0.98, 0.95],
];
