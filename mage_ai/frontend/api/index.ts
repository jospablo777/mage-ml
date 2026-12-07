import { useMutation } from 'react-query';
import { ResponseType } from 'axios';

import { FetcherOptionsType } from './utils/fetcher';
import {
  fetchCreate,
  fetchCreateWithParent,
  fetchCreateWithParentAndChild,
  fetchDetailAsync,
  fetchListAsync,
  fetchListWithParentAsync,
  fetchUpdate,
  fetchUpdateWithParent,
  useDelete,
  useDeleteWithParent,
  useDetail,
  useDetailAsync,
  useDetailWithParent,
  useDetailWithParentAsync,
  useList,
  useListAsync,
  useListWithParent,
  useListWithParentAsync,
  useUpdate,
} from './utils/use';
import { handle } from '@api/utils/response';
import { onError, onSuccess } from '@api/utils/response';

export const ACTION_EXECUTE = 'execute';
export const ANALYSES = 'analyses';
export const AUTOCOMPLETE_ITEMS = 'autocomplete_items';
export const BACKFILLS: 'backfills' = 'backfills';
export const BLOCKS: 'blocks' = 'blocks';
export const BLOCK_LAYOUT_ITEMS: 'block_layout_items' = 'block_layout_items';
export const BLOCK_OUTPUTS = 'block_outputs';
export const BLOCK_RUNS: 'block_runs' = 'block_runs';
export const BLOCK_TEMPLATES = 'block_templates';
export const BROWSER_ITEMS = 'browser_items';
export const CACHE_ITEMS: 'cache_items' = 'cache_items';
export const CLIENT_PAGES: 'client_pages' = 'client_pages';
export const CLUSTERS: 'clusters' = 'clusters';
export const COLUMNS: 'columns' = 'columns';
export const COMMAND_CENTER_ITEMS: 'command_center_items' = 'command_center_items';
export const COMPUTE_CLUSTERS: 'compute_clusters' = 'compute_clusters';
export const COMPUTE_CONNECTIONS: 'compute_connections' = 'compute_connections';
export const COMPUTE_SERVICES: 'compute_services' = 'compute_services';
export const CONFIGURATION_OPTIONS: 'configuration_options' = 'configuration_options';
export const CUSTOM_DESIGNS: 'custom_designs' = 'custom_designs';
export const CUSTOM_TEMPLATES: 'custom_templates' = 'custom_templates';
export const DATA_PROVIDERS: 'data_providers' = 'data_providers';
export const DOWNLOADS: 'downloads' = 'downloads';
export const EVENT_MATCHERS = 'event_matchers';
export const EVENT_RULES = 'event_rules';
export const EXECUTION_STATES: 'execution_states' = 'execution_states';
export const EXTENSION_OPTIONS = 'extension_options';
export const FEATURES: 'features' = 'features';
export const FEATURE_SETS: 'feature_sets' = 'feature_sets';
export const FEATURE_SET_VERSIONS: 'feature_set_versions' = 'feature_set_versions';
export const FILES: 'files' = 'files';
export const DATA_CONTRACTS: 'data_contracts' = 'data_contracts';
export const FUSION_VERIFICATIONS: 'fusion_verifications' = 'fusion_verifications';
export const PIPELINE_COMPILATIONS: 'pipeline_compilations' = 'pipeline_compilations';
export const PIPELINE_PARTITIONS: 'pipeline_partitions' = 'pipeline_partitions';
export const CHANGE_PREVIEWS: 'change_previews' = 'change_previews';
export const INGESTION_SETUPS: 'ingestion_setups' = 'ingestion_setups';
export const DATASETS: 'datasets' = 'datasets';
export const PIPELINE_DOCUMENTATIONS: 'pipeline_documentations' = 'pipeline_documentations';
export const FEATURE_STORES: 'feature_stores' = 'feature_stores';
export const PIPELINE_OPENAPIS: 'pipeline_openapis' = 'pipeline_openapis';
export const PIPELINE_RUN_TIMELINES: 'pipeline_run_timelines' = 'pipeline_run_timelines';
export const PIPELINE_DEPENDENCIES: 'pipeline_dependencies' = 'pipeline_dependencies';
export const AUDIT_EVENTS: 'audit_events' = 'audit_events';
export const SERVER_HEALTH: 'server_health' = 'server_health';
export const STORAGES: 'storages' = 'storages';
export const PROJECT_ARCHIVES: 'project_archives' = 'project_archives';
export const PIPELINE_SERVICE_EXPORTS: 'pipeline_service_exports' = 'pipeline_service_exports';
export const LANGUAGE_SETUPS: 'language_setups' = 'language_setups';
export const PIPELINE_SERVICES: 'pipeline_services' = 'pipeline_services';
export const PIPELINE_SERVICE_BUILDS: 'pipeline_service_builds' = 'pipeline_service_builds';
export const PIPELINE_SERVICE_MODELS: 'pipeline_service_models' = 'pipeline_service_models';
export const LANGUAGE_ENVIRONMENTS: 'language_environments' = 'language_environments';
export const PYTHON_WORKERS: 'python_workers' = 'python_workers';
export const PYTHON_WORKER_COMBINATIONS: 'python_worker_combinations' = 'python_worker_combinations';
export const PYTHON_WORKER_AUDITS: 'python_worker_audits' = 'python_worker_audits';
export const PYTHON_WORKER_HELD_PACKAGES: 'python_worker_held_packages' =
  'python_worker_held_packages';
export const PYTHON_WORKER_UPDATES: 'python_worker_updates' = 'python_worker_updates';
export const PYTHON_WORKER_TEMPLATES: 'python_worker_templates' = 'python_worker_templates';
export const PYTHON_PACKAGES: 'python_packages' = 'python_packages';
export const STREAM_SAMPLES: 'stream_samples' = 'stream_samples';
export const STREAM_SAMPLE_RUNS: 'stream_sample_runs' = 'stream_sample_runs';
export const STREAM_RUNS: 'stream_runs' = 'stream_runs';
export const STREAM_DEAD_LETTERS: 'stream_dead_letters' = 'stream_dead_letters';
export const FILE_CONTENTS: 'file_contents' = 'file_contents';
export const FILE_VERSIONS: 'file_versions' = 'file_versions';
export const FOLDERS: 'folders' = 'folders';
export const GIT_BRANCHES: 'git_branches' = 'git_branches';
export const GIT_CUSTOM_BRANCHES: 'git_custom_branches' = 'git_custom_branches';
export const GIT_FILES: 'git_files' = 'git_files';
export const GLOBAL_DATA_PRODUCTS: 'global_data_products' = 'global_data_products';
export const GLOBAL_HOOKS: 'global_hooks' = 'global_hooks';
export const INSTANCES: 'instances' = 'instances';
export const INTEGRATION_DESTINATIONS: 'integration_destinations' = 'integration_destinations';
export const INTEGRATION_SAMPLES = 'integration_samples';
export const INTEGRATION_SOURCES = 'integration_sources';
export const INTEGRATION_SOURCE_STREAMS = 'integration_source_streams';
export const INTERACTIONS: 'interactions' = 'interactions';
export const BLOCK_RUN_APPROVALS: 'block_run_approvals' = 'block_run_approvals';
export const KERNELS: 'kernels' = 'kernels';
export const LOGS = 'logs';
export const MODEL_RELEASES: 'model_releases' = 'model_releases';
export const MONITORS: 'monitors' = 'monitors';
export const MONITOR_REPORTS: 'monitor_reports' = 'monitor_reports';
export const MONITOR_STATS = 'monitor_stats';
export const OAUTHS = 'oauths';
export const OUTPUTS = 'outputs';
export const PAGE_BLOCK_LAYOUTS: 'page_block_layouts' = 'page_block_layouts';
export const PERMISSIONS: 'permissions' = 'permissions';
export const PIPELINES: 'pipelines' = 'pipelines';
export const PIPELINE_INTERACTIONS: 'pipeline_interactions' = 'pipeline_interactions';
export const PIPELINE_RUNS: 'pipeline_runs' = 'pipeline_runs';
export const PIPELINE_SCHEDULES: 'pipeline_schedules' = 'pipeline_schedules';
export const PIPELINE_TRIGGERS: 'pipeline_triggers' = 'pipeline_triggers';
export const PULL_REQUESTS: 'pull_requests' = 'pull_requests';
export const PROJECTS: 'projects' = 'projects';
export const ROLES: 'roles' = 'roles';
export const INCIDENTS: 'incidents' = 'incidents';
export const PROMOTIONS: 'promotions' = 'promotions';
export const PROMOTION_REQUESTS: 'promotion_requests' = 'promotion_requests';
export const DATA_REPORTS: 'data_reports' = 'data_reports';
export const DATA_APPS: 'data_apps' = 'data_apps';
export const DATA_SHARES: 'data_shares' = 'data_shares';
export const RUN_RECORDS: 'run_records' = 'run_records';
export const SEARCH_RESULTS: 'search_results' = 'search_results';
export const SECRETS: 'secrets' = 'secrets';
export const SEEDS: 'seeds' = 'seeds';
export const SESSIONS: 'sessions' = 'sessions';
export const SPARK_APPLICATIONS: 'spark_applications' = 'spark_applications';
export const SPARK_ENVIRONMENTS: 'spark_environments' = 'spark_environments';
export const SPARK_EXECUTORS: 'spark_executors' = 'spark_executors';
export const SPARK_JOBS: 'spark_jobs' = 'spark_jobs';
export const SPARK_SQLS: 'spark_sqls' = 'spark_sqls';
export const SPARK_STAGES: 'spark_stages' = 'spark_stages';
export const SPARK_STAGE_ATTEMPTS: 'spark_stage_attempts' = 'spark_stage_attempts';
export const SPARK_STAGE_ATTEMPT_TASKS: 'spark_stage_attempt_tasks' = 'spark_stage_attempt_tasks';
export const SPARK_STAGE_ATTEMPT_TASK_SUMMARYS: 'spark_stage_attempt_task_summarys' =
  'spark_stage_attempt_task_summarys';
export const SPARK_THREADS: 'spark_threads' = 'spark_threads';
export const STATUSES: 'statuses' = 'statuses';
export const SYNCS: 'syncs' = 'syncs';
export const TAGS: 'tags' = 'tags';
export const TRANSFORMER_ACTIONS: 'transformer_actions' = 'transformer_actions';
export const USERS: 'users' = 'users';
export const VARIABLES: 'variables' = 'variables';
export const VERSIONS: 'versions' = 'versions';
export const VERSION_CONTROL_BRANCHES: 'version_control_branches' = 'version_control_branches';
export const VERSION_CONTROL_FILES: 'version_control_files' = 'version_control_files';
export const VERSION_CONTROL_PROJECTS: 'version_control_projects' = 'version_control_projects';
export const VERSION_CONTROL_REMOTES: 'version_control_remotes' = 'version_control_remotes';
export const WIDGETS: 'widgets' = 'widgets';
export const WORKSPACES: 'workspaces' = 'workspaces';
export const CODE_EXECUTIONS: 'code_executions' = 'code_executions';

// Update this as routes get added
const RESOURCES_PAIRS_ARRAY: any[][] = [
  [ACTION_EXECUTE, PIPELINES],
  [AUTOCOMPLETE_ITEMS],
  [BACKFILLS, PIPELINES],
  [BACKFILLS],
  [BLOCKS, PIPELINES, ANALYSES],
  [BROWSER_ITEMS],
  [BLOCKS, PIPELINES],
  [BLOCKS, PIPELINE_RUNS],
  [BLOCKS],
  [BLOCK_LAYOUT_ITEMS, PAGE_BLOCK_LAYOUTS],
  [BLOCK_OUTPUTS, PIPELINES, DOWNLOADS],
  [BLOCK_OUTPUTS, PIPELINES],
  [BLOCK_OUTPUTS],
  [BLOCK_RUNS],
  [BLOCK_TEMPLATES],
  [CACHE_ITEMS],
  [CLIENT_PAGES],
  [CLUSTERS],
  [COLUMNS, FEATURE_SETS],
  [COMMAND_CENTER_ITEMS],
  [COMPUTE_CLUSTERS, COMPUTE_SERVICES],
  [COMPUTE_CONNECTIONS, COMPUTE_SERVICES],
  [COMPUTE_SERVICES],
  [CONFIGURATION_OPTIONS, PIPELINES],
  [CUSTOM_DESIGNS],
  [CUSTOM_TEMPLATES],
  [DATA_PROVIDERS],
  [DOWNLOADS, FEATURE_SETS],
  [DOWNLOADS, FILES],
  [DOWNLOADS, PIPELINES],
  [EVENT_MATCHERS],
  [EVENT_RULES],
  [EXECUTION_STATES],
  [EXTENSION_OPTIONS],
  [FEATURE_SETS],
  [FILES],
  [DATA_CONTRACTS],
  [FUSION_VERIFICATIONS],
  [PIPELINE_COMPILATIONS],
  [PIPELINE_PARTITIONS],
  [CHANGE_PREVIEWS],
  [INGESTION_SETUPS],
  [DATASETS],
  [PIPELINE_DOCUMENTATIONS],
  [FEATURE_STORES],
  [PIPELINE_OPENAPIS],
  [PIPELINE_RUN_TIMELINES],
  [PIPELINE_DEPENDENCIES],
  [AUDIT_EVENTS],
  [SERVER_HEALTH],
  [STORAGES],
  [PROJECT_ARCHIVES],
  [PIPELINE_SERVICE_EXPORTS],
  [LANGUAGE_SETUPS],
  [PIPELINE_SERVICES],
  [PIPELINE_SERVICE_BUILDS],
  [PIPELINE_SERVICE_MODELS],
  [LANGUAGE_ENVIRONMENTS],
  [INCIDENTS],
  [PROMOTIONS],
  [PROMOTION_REQUESTS],
  [DATA_REPORTS],
  [DATA_APPS],
  [DATA_SHARES],
  [PYTHON_WORKERS],
  [PYTHON_WORKER_COMBINATIONS],
  [PYTHON_WORKER_AUDITS],
  [PYTHON_WORKER_HELD_PACKAGES],
  [PYTHON_WORKER_UPDATES],
  [PYTHON_WORKER_TEMPLATES],
  [PYTHON_PACKAGES],
  [STREAM_SAMPLES, PIPELINES],
  [STREAM_SAMPLE_RUNS, PIPELINES],
  [STREAM_RUNS, PIPELINES],
  [STREAM_DEAD_LETTERS, PIPELINES],
  [FILE_CONTENTS],
  [FILE_VERSIONS, BLOCKS],
  [FILE_VERSIONS, FILES],
  [FOLDERS],
  [GIT_BRANCHES],
  [GIT_CUSTOM_BRANCHES],
  [GIT_FILES],
  [GLOBAL_DATA_PRODUCTS],
  [GLOBAL_HOOKS],
  [INSTANCES, CLUSTERS],
  [INTEGRATION_DESTINATIONS],
  [INTEGRATION_SAMPLES, INTEGRATION_SOURCES],
  [INTEGRATION_SOURCES, PIPELINES],
  [INTEGRATION_SOURCES],
  [INTEGRATION_SOURCE_STREAMS],
  [INTERACTIONS, PIPELINE_INTERACTIONS],
  [INTERACTIONS],
  [BLOCK_RUN_APPROVALS],
  [KERNELS],
  [LOGS, PIPELINES],
  [MODEL_RELEASES],
  [MONITORS],
  [MONITOR_REPORTS],
  [MONITOR_STATS],
  [OAUTHS],
  [OUTPUTS, BLOCK_RUNS],
  [OUTPUTS, PIPELINES],
  [OUTPUTS],
  [PAGE_BLOCK_LAYOUTS],
  [PERMISSIONS],
  [PIPELINES],
  [PIPELINE_INTERACTIONS],
  [PIPELINE_RUNS, PIPELINE_SCHEDULES],
  [PIPELINE_RUNS],
  [PIPELINE_SCHEDULES, PIPELINES],
  [PIPELINE_SCHEDULES],
  [PIPELINE_TRIGGERS, PIPELINES],
  [PROJECTS],
  [PULL_REQUESTS],
  [ROLES],
  [RUN_RECORDS],
  [SEARCH_RESULTS],
  [SECRETS],
  [SEEDS],
  [CODE_EXECUTIONS],
  [SESSIONS],
  [SPARK_APPLICATIONS],
  [SPARK_ENVIRONMENTS],
  [SPARK_EXECUTORS],
  [SPARK_JOBS],
  [SPARK_SQLS],
  [SPARK_STAGES],
  [SPARK_STAGE_ATTEMPTS, SPARK_STAGES],
  [SPARK_STAGE_ATTEMPT_TASKS, SPARK_STAGES],
  [SPARK_STAGE_ATTEMPT_TASK_SUMMARYS, SPARK_STAGES],
  [SPARK_THREADS, SPARK_EXECUTORS],
  [STATUSES],
  [SYNCS],
  [TAGS],
  [USERS],
  [VARIABLES, PIPELINES],
  [VERSIONS, FEATURE_SETS],
  [VERSION_CONTROL_BRANCHES, VERSION_CONTROL_PROJECTS],
  [VERSION_CONTROL_FILES, VERSION_CONTROL_PROJECTS],
  [VERSION_CONTROL_PROJECTS],
  [VERSION_CONTROL_REMOTES, VERSION_CONTROL_PROJECTS],
  [WIDGETS, PIPELINES],
  [WORKSPACES],
];

// @ts-ignore
export const RESOURCES = RESOURCES_PAIRS_ARRAY.reduce(
  (acc, keys: string[]) => ({
    ...acc,
    [keys[0]]: keys,
  }),
  {},
);

const apis: any = {};

RESOURCES_PAIRS_ARRAY.forEach(([resource, parentResource, grandchildResource, swrOptions]) => {
  if (!apis[resource]) {
    apis[resource] = {
      deleteAsync: async (id: string) => {
        const response = await useDelete(resource, id);

        return await handle(response);
      },
      detail: (
        id: string,
        query: any = {},
        swrOptionsRuntime?: any,
        customOptions?: {
          key?: string;
        },
      ) =>
        useDetail(
          resource,
          id,
          query,
          {
            ...swrOptions,
            ...swrOptionsRuntime,
          },
          customOptions,
        ),
      detailAsync: async (id: string, query?: any, options?: FetcherOptionsType) => {
        const response = useDetailAsync(resource, id, query, options);

        return await handle(response);
      },
      detailAsyncServer: async (ctx: any, id: string, query: any = {}) => {
        const response = await fetchDetailAsync(ctx, resource, id, query);

        return await handle(response);
      },
      listAsync: async (query?: any, options?: FetcherOptionsType) => {
        const response = useListAsync(resource, query, options);

        return await handle(response);
      },
      updateAsyncServer: async (ctx: any, id: string, body: any) => {
        const response = await useUpdate(ctx, resource, id, body);

        return await handle(response);
      },
      // The approval panel, disk use and feature stores call it: undefined, their buttons
      // threw "updateAsync is not a function" (I-907).
      updateAsync: async (id: string, body: any, query: any = {}) => {
        const response = await fetchUpdate(resource, id, body, query);

        return await handle(response);
      },
      useUpdate:
        (id, query: any = {}) =>
        async (body: any) =>
          fetchUpdate(resource, id, body, query),
    };
  }

  if (grandchildResource) {
    if (!apis[resource][parentResource]) {
      apis[resource][parentResource] = {};
    }

    apis[resource][parentResource][grandchildResource] = {};
    apis[resource][parentResource][grandchildResource].detail = (
      parentId: string,
      id: string,
      query?: any,
      swrOptionsRuntime?: any,
      customOptions?: {
        key?: string;
      },
    ) =>
      useDetailWithParent(
        resource,
        id,
        parentResource,
        parentId,
        query,
        {
          ...swrOptions,
          ...swrOptionsRuntime,
        },
        grandchildResource,
        customOptions,
      );
    apis[resource][parentResource][grandchildResource].detailAsync = async (
      parentId: string,
      id: string,
      query?: any,
      options?: FetcherOptionsType,
    ) => {
      const response = useDetailWithParentAsync(
        resource,
        id,
        parentResource,
        parentId,
        query,
        options,
        grandchildResource,
      );

      return await handle(response);
    };
  } else if (parentResource) {
    if (!apis[resource][parentResource]) {
      apis[resource][parentResource] = {};
    }

    apis[resource][parentResource].useCreate = (parentId, opts?: any) => async (body: any) =>
      fetchCreateWithParent(resource, parentResource, parentId, body, opts);

    apis[resource][parentResource].useCreateWithParent =
      (parentId: string, id: string, opts?: any) => async (body: any) =>
        fetchCreateWithParentAndChild(resource, parentResource, parentId, id, body, opts);

    apis[resource][parentResource].useCreateWithParentIdLater =
      (opts?: any) => async (opts2: any) =>
        fetchCreateWithParent(resource, parentResource, opts2.parentId, opts2.body, opts);

    apis[resource][parentResource].useUpdate =
      (parentId: string, id: string, opts?: any) => async (body: any) =>
        fetchUpdateWithParent(resource, parentResource, parentId, id, body, opts);

    apis[resource][parentResource].useDelete =
      (parentId: string, id: string, query?: object) => async () => {
        const response = await useDeleteWithParent(resource, parentResource, parentId, id, query);

        return await handle(response);
      };

    apis[resource][parentResource].detailAsync = async (
      parentId: string,
      id: string,
      query?: any,
      options?: FetcherOptionsType,
    ) => {
      const response = useDetailWithParentAsync(
        resource,
        id,
        parentResource,
        parentId,
        query,
        options,
        null,
      );

      return await handle(response);
    };

    apis[resource][parentResource].listAsync = async (
      parentId: string,
      query?: any,
      options?: FetcherOptionsType,
    ) => {
      const response = useListWithParentAsync(resource, parentResource, parentId, query, options);

      return await handle(response);
    };

    apis[resource][parentResource].listAsyncServer = async (
      ctx: any,
      parentId: string,
      query: any = {},
    ) => {
      const response = await fetchListWithParentAsync(
        ctx,
        resource,
        parentResource,
        parentId,
        query,
      );

      return await handle(response);
    };

    apis[resource][parentResource].list = (
      parentId: string,
      query: any = {},
      swrOptionsRuntime?: any,
    ) =>
      useListWithParent(resource, parentResource, parentId, query, {
        ...swrOptions,
        ...swrOptionsRuntime,
      });

    apis[resource][parentResource].detail = (
      parentId: string,
      id: string,
      query?: any,
      swrOptionsRuntime?: any,
      customOptions?: {
        key?: string;
      },
    ) =>
      useDetailWithParent(
        resource,
        id,
        parentResource,
        parentId,
        query,
        {
          ...swrOptions,
          ...swrOptionsRuntime,
        },
        null,
        customOptions,
      );
  } else {
    apis[resource].create = async (body: any, opts?: any) => {
      const response = await fetchCreate(resource, body, opts);

      return await handle(response);
    };

    apis[resource].useCreate = (opts?: any) => async (body: any) =>
      fetchCreate(resource, body, opts);

    apis[resource].useDelete = (id: string, query?: object) => async () => {
      const response = await useDelete(resource, id, query);

      return await handle(response);
    };

    (apis[resource].listAsync = async (query?: any, swrOptionsRuntime?: any) => {
      const response = useListAsync(resource, query, {
        ...swrOptions,
        ...swrOptionsRuntime,
      });

      return await handle(response);
    }),
      (apis[resource].list = (query: any = {}, swrOptionsRuntime?: any, opts?: any) =>
        useList(
          resource,
          query,
          {
            ...swrOptions,
            ...swrOptionsRuntime,
          },
          opts,
        ));
  }
});

export function useCustomFetchRequest({
  endpoint,
  method,
  onSuccessCallback,
}: {
  endpoint: string;
  method: string;
  onSuccessCallback?: (any) => void;
}): [(payload?: any) => void, boolean] {
  const errorMessage = 'Request failed.';
  const successMessage = 'Request successful.';

  const [fetchData, { isLoading }] = useMutation(
    async (payload: any) =>
      fetch(`${endpoint}`, {
        body:
          method === 'GET' || method === 'DELETE'
            ? null
            : JSON.stringify({
                ...payload,
              }),
        method,
      }),
    {
      // @ts-ignore
      onError: (error: any) =>
        onError(error, {
          errorMessage,
        }),
      onSuccess: (response: any) =>
        onSuccess(response, {
          callback: res => {
            onSuccessCallback(res);
            if (!Array.isArray(res) && typeof res === 'object' && res.code && res.code >= 400) {
              console.error(errorMessage);
            } else {
              // console.log(successMessage);
            }
          },
        }),
    },
  );

  return [fetchData, isLoading];
}

export default apis;
