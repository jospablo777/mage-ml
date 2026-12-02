import { useEffect, useMemo, useRef, useState } from 'react';
import { useRouter } from 'next/router';
import { useMutation } from 'react-query';

import Button from '@oracle/elements/Button';
import FlexContainer from '@oracle/components/FlexContainer';
import ModelPromotions from './ModelPromotions';
import CheckSection from './CheckSection';
import PipelinesSection from './PipelinesSection';
import { AfterRunType } from './types';
import SecretsSection from './SecretsSection';
import { CheckRow, Section } from './Section';
import ModelsSection, {
  ModelRowType,
  modelsOf,
  newModelRow,
  registryProblem,
  rowFromModel,
  rowProblem,
} from './ModelsSection';
import PipelineType from '@interfaces/PipelineType';
import ProgressBar from '@oracle/components/ProgressBar';
import Spacing from '@oracle/elements/Spacing';
import Spinner from '@oracle/components/Spinner';
import Text from '@oracle/elements/Text';
import TextInput from '@oracle/elements/Inputs/TextInput';
import api from '@api';
import {
  AlertTriangle,
  Check,
  Close,
  CubeWithArrowDown,
} from '@oracle/icons';
import {
  CommandStyle,
  DEPLOY_URL,
  ExportedSteps,
  GUIDE_URL,
  LinkButtonStyle,
  NumberStyle,
  PillStyle,
  ProblemLines,
  ServiceExportType,
  plural,
  slugServiceName,
} from '@components/PipelineServiceExport';
import ImageSize, { ImageBuildType } from '@components/PipelineServiceExport/ImageSize';
import { UNIT } from '@oracle/styles/units/spacing';
import { initiateDownload } from '@utils/downloads';
import { onSuccess } from '@api/utils/response';
import { timeAgo } from '@utils/models/compilation';
import { useError } from '@context/Error';

export type { AfterRunType } from './types';
import {
  ChipCloseStyle,
  DescriptionInputStyle,
  EmptyStyle,
  HeaderStyle,
  NameInputStyle,
  PageStyle,
  RailItemStyle,
  RailStyle,
  SectionStyle,
  StatusPillStyle,
  StepCardStyle,
  StepsStyle,
  TwoColumnsStyle,
} from './index.style';

const CHECK_DELAY_MS = 500;
const POLL_MS = 300;

type AfterRunTriggerType = {
  id: number;
  name: string;
  pipeline_uuid: string;
  schedule_type: string;
  settings?: { after_pipeline?: string; after_status?: string };
  status: string;
};

export type ServiceDeploymentType = {
  commit?: string;
  // Whether it runs the repository's version: from the lock in its labels.
  drift: string;
  environment: string;
  image?: string;
  port?: number;
  state: string;
};

export type ServiceDefinitionType = {
  deployments?: ServiceDeploymentType[];
  description?: string;
  exported_at?: string;
  // The last image build measured on this server and the one before.
  image_builds?: ImageBuildType[];
  include: string[];
  max_runs?: number;
  model_registry?: string;
  models?: { name: string; uri: string }[];
  name: string;
  // Where it is saved: services/<name>/service.yaml, or the earlier pipeline_services.yaml.
  path?: string;
  pipelines: string[];
};

type ExportListItem = {
  download_token: string;
  exported_at: string;
  name: string;
  pipelines: string[];
};


// The settings the service itself reads, from docs/production/pipeline-services.mdx.


function emptyDefinition(name: string): ServiceDefinitionType {
  return {
    description: '',
    include: [],
    max_runs: null,
    model_registry: null,
    models: [],
    name,
    pipelines: [],
  };
}

function comparable(definition: ServiceDefinitionType) {
  if (!definition) {
    return '';
  }
  const {
    description,
    include,
    max_runs: maxRuns,
    model_registry: registry,
    models,
    name,
    pipelines,
  } = definition;

  return JSON.stringify([
    name,
    description || '',
    pipelines,
    maxRuns || null,
    include,
    (registry || '').trim() || null,
    models || [],
  ]);
}

function Workbench({
  definition: saved,
  isNew,
  onDeleted,
  onExported,
  onSaved,
  pipelinesByUUID,
  pipelinesAll,
}: {
  definition: ServiceDefinitionType;
  isNew: boolean;
  onDeleted: () => void;
  onExported: () => void;
  onSaved: (definition: ServiceDefinitionType) => void;
  pipelinesAll: PipelineType[];
  pipelinesByUUID: { [uuid: string]: PipelineType };
}) {
  const [showError] = useError(null, {}, [], { uuid: 'Services/Workbench' });
  const [draft, setDraft] = useState<ServiceDefinitionType>(saved);
  const [check, setCheck] = useState<ServiceExportType>(null);
  // The latest check without problems: its triggers stay on the rows while a change, such
  // as a loop, makes the current check fail.
  const [lastGoodCheck, setLastGoodCheck] = useState<ServiceExportType>(null);
  const [checking, setChecking] = useState<boolean>(false);
  const [includeInput, setIncludeInput] = useState<string>('');
  const [job, setJob] = useState<ServiceExportType>(null);
  const [shownProgress, setShownProgress] = useState<number>(0);
  const [exported, setExported] = useState<ServiceExportType>(null);
  const [modelRows, setModelRows] = useState<ModelRowType[]>(
    () => (saved.models || []).map(rowFromModel),
  );
  const [checkedFor, setCheckedFor] = useState<{ name: string; uri: string }[]>([]);
  const checkRequest = useRef<number>(0);

  // After-run triggers are the pipelines' own triggers: MageML runs them, and so does the
  // exported service.
  const { data: dataTriggers, mutate: mutateTriggers } = api.pipeline_schedules.list(
    { 'schedule_type[]': 'after_run', _limit: 1000 },
    { revalidateOnFocus: true },
  );
  const afterRunTriggers: AfterRunTriggerType[] = useMemo(
    () => (dataTriggers?.pipeline_schedules || []).filter(t => (
      t.schedule_type === 'after_run'
        && t.status === 'active'
        && draft.pipelines.includes(t.pipeline_uuid)
    )),
    [dataTriggers, draft.pipelines],
  );
  const fromDatabase: AfterRunType[] = useMemo(() => afterRunTriggers.map(t => ({
    after: t.settings?.after_pipeline,
    id: t.id,
    name: t.name,
    run: t.pipeline_uuid,
    when: (t.settings?.after_status || 'completed') as AfterRunType['when'],
  })), [afterRunTriggers]);
  const afterRunsKey = fromDatabase.map(a => `${a.id}:${a.after}:${a.run}:${a.when}`).join(',');

  const [createAfterRun] = useMutation(
    ({ after, run, when }: AfterRunType) => api.pipeline_schedules.pipelines.useCreate(run)({
      pipeline_schedule: {
        name: `after_${after}`,
        schedule_type: 'after_run',
        settings: { after_pipeline: after, after_status: when },
        status: 'active',
      },
    }),
    {
      onSuccess: (response: any) => onSuccess(response, {
        callback: () => mutateTriggers(),
        onErrorCallback: (response, errors) => showError({ errors, response }),
      }),
    },
  );
  const [deleteAfterRun] = useMutation(
    (id: number) => api.pipeline_schedules.useDelete(id)(),
    {
      onSuccess: (response: any) => onSuccess(response, {
        callback: () => mutateTriggers(),
        onErrorCallback: (response, errors) => showError({ errors, response }),
      }),
    },
  );

  // A refreshed list hands a new object for the same service: keep the export's result,
  // and take the saved settings only when they changed. The first save of a new service
  // keeps it too: Save and export started the export before that save named the service.
  const wasNew = useRef<boolean>(isNew);
  useEffect(() => {
    if (wasNew.current) {
      wasNew.current = isNew;
      return;
    }
    setExported(null);
    setJob(null);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [saved.name]);
  useEffect(() => {
    setDraft(saved);
    // Rows still being filled in are kept while they add nothing the saved service lacks.
    setModelRows(prev => (JSON.stringify(modelsOf(prev)) === JSON.stringify(saved.models || [])
      ? prev
      : (saved.models || []).map(rowFromModel)));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [comparable(saved)]);

  const dirty = isNew || comparable(draft) !== comparable(saved);
  const slug = slugServiceName(draft.name);
  const update = (values: Partial<ServiceDefinitionType>) => setDraft(prev => ({
    ...prev,
    ...values,
  }));
  const setRows = (rows: ModelRowType[]) => {
    setModelRows(rows);
    update({ models: modelsOf(rows) });
  };

  const [requestCheck] = useMutation(api.pipeline_service_exports.useCreate());
  useEffect(() => {
    if (!draft.pipelines.length || !slug) {
      setCheck(null);
      setChecking(false);
      return;
    }
    const request = checkRequest.current + 1;
    checkRequest.current = request;
    setChecking(true);
    const timeout = setTimeout(() => {
      // @ts-ignore
      requestCheck({
        pipeline_service_export: {
          include: draft.include,
          max_runs: draft.max_runs || null,
          model_registry: (draft.model_registry || '').trim() || null,
          models: draft.models || [],
          name: slug,
          pipeline_uuids: draft.pipelines,
          preview: true,
        },
      }).then((response: any) => {
        if (checkRequest.current !== request) {
          return;
        }
        setChecking(false);
        setCheckedFor(draft.models || []);
        const body = response?.data || response;
        if (body?.pipeline_service_export) {
          setCheck(body.pipeline_service_export);
          if (!body.pipeline_service_export.problems?.length) {
            setLastGoodCheck(body.pipeline_service_export);
          }
        } else if (body?.error) {
          setCheck({ name: slug, problems: [body.error.message] });
        }
      }).catch(() => {
        if (checkRequest.current === request) {
          setChecking(false);
        }
      });
    }, CHECK_DELAY_MS);

    return () => clearTimeout(timeout);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [comparable({ ...draft, description: '' }), slug, afterRunsKey]);

  const payload = {
    description: draft.description,
    include: draft.include,
    max_runs: draft.max_runs || null,
    model_registry: (draft.model_registry || '').trim() || null,
    models: draft.models || [],
    name: slug,
    pipelines: draft.pipelines,
  };

  const [save, { isLoading: isSaving }] = useMutation(
    () => (isNew
      ? api.pipeline_services.useCreate()({ pipeline_service: payload })
      : api.pipeline_services.useUpdate(saved.name)({ pipeline_service: payload })),
    {
      onSuccess: (response: any) => onSuccess(response, {
        callback: ({ pipeline_service: result }) => onSaved(result),
        onErrorCallback: (response, errors) => showError({ errors, response }),
      }),
    },
  );

  const [remove] = useMutation(
    () => api.pipeline_services.useDelete(saved.name)(),
    {
      onSuccess: (response: any) => onSuccess(response, {
        callback: () => onDeleted(),
        onErrorCallback: (response, errors) => showError({ errors, response }),
      }),
    },
  );

  const [startExport, { isLoading: isStarting }] = useMutation(
    api.pipeline_service_exports.useCreate(),
    {
      onSuccess: (response: any) => onSuccess(response, {
        callback: ({ pipeline_service_export: started }) => {
          setShownProgress(started?.progress || 0.05);
          setJob(started);
        },
        onErrorCallback: (response) => setJob({
          name: slug,
          problems: [response?.error?.message || 'The export did not start.'],
          state: 'failed',
        }),
      }),
    },
  );

  const running = job?.state === 'running';
  const { data: dataJob } = api.pipeline_service_exports.detail(
    running ? job?.name : null,
    {},
    { refreshInterval: running ? POLL_MS : 0 },
  );
  useEffect(() => {
    const latest: ServiceExportType = dataJob?.pipeline_service_export;
    if (!latest || !running || latest.name !== job?.name) {
      return;
    }
    if (latest.state === 'completed') {
      setShownProgress(1);
      setTimeout(() => {
        setExported(latest);
        setJob(null);
        onExported();
      }, 300);
    } else {
      setJob(latest);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [dataJob]);
  useEffect(() => {
    if (!running) {
      return;
    }
    const interval = setInterval(() => {
      setShownProgress((prev) => {
        const reported = job?.progress || 0;
        const ceiling = reported < 0.6 ? 0.55 : 0.95;
        const floor = Math.max(prev, reported);

        return floor + Math.max(0, ceiling - floor) * 0.06;
      });
    }, 120);

    return () => clearInterval(interval);
  }, [running, job?.progress]);

  const exportNow = async () => {
    if (dirty) {
      // @ts-ignore
      await save();
    }
    setExported(null);
    // @ts-ignore
    startExport({
      pipeline_service_export: {
        include: draft.include,
        max_runs: draft.max_runs || null,
        model_registry: (draft.model_registry || '').trim() || null,
        models: draft.models || [],
        name: slug,
        pipeline_uuids: draft.pipelines,
      },
    });
  };

  const problems = check?.problems || [];
  const checkPipelines = check?.pipelines || [];
  // The check lists what the service will run, triggers.yaml included; the database lists
  // the triggers that can be removed here.
  const afterRuns: AfterRunType[] = useMemo(() => {
    const merged: { [key: string]: AfterRunType } = {};
    (lastGoodCheck?.pipelines || []).forEach(p => p.triggers
      .filter(t => t.kind === 'after_run')
      .forEach((t) => {
        // @ts-ignore
        merged[`${p.uuid}:${t.name}`] = { after: t.after_pipeline, name: t.name, run: p.uuid, when: t.after_status };
      }));
    fromDatabase.forEach((t) => {
      merged[`${t.run}:${t.name}`] = t;
    });

    return Object.values(merged).filter(a => draft.pipelines.includes(a.run));
  }, [draft.pipelines, fromDatabase, lastGoodCheck]);
  const schedules = checkPipelines.reduce(
    (acc, p) => acc + p.triggers.filter(t => t.kind === 'time' && t.active).length,
    0,
  );

  let tone: 'ok' | 'bad' | 'neutral' = 'neutral';
  // Unfinished settings would be dropped on save: they hold saving and exporting.
  const unfinished = registryProblem(draft.model_registry)
    ? 'Fix the tracking server address'
    : (modelRows.some(row => rowProblem(row, modelRows)) ? 'Finish or remove the model rows' : null);
  let statusText = 'Add pipelines';
  if (unfinished) {
    tone = 'bad';
    statusText = unfinished;
  } else if (draft.pipelines.length) {
    if (checking && !check) {
      statusText = 'Checking';
    } else if (problems.length) {
      tone = 'bad';
      statusText = plural(problems.length, 'problem');
    } else if (check) {
      tone = 'ok';
      statusText = checking ? 'Checking' : 'Ready to export';
    }
  }



  // @ts-ignore
  const addAfterRun = (run: string, after: string, when: AfterRunType['when']) => createAfterRun({
    after,
    run,
    when,
  });

  return (
    <div>
      <HeaderStyle>
        <div style={{ flex: '1 1 360px', minWidth: 0 }}>
          <NameInputStyle
            aria-label="Service name"
            onChange={e => update({ name: e.target.value })}
            spellCheck={false}
            value={draft.name}
          />
          <DescriptionInputStyle
            aria-label="Description"
            onChange={e => update({ description: e.target.value })}
            placeholder="What this service does, for the people who run it"
            value={draft.description || ''}
          />
          {slug !== draft.name && slug && (
            <Text muted xsmall>Saved and exported as {slug}</Text>
          )}
        </div>
        <FlexContainer alignItems="center">
          <StatusPillStyle tone={tone}>
            {tone === 'ok' && !checking && <Check size={UNIT * 1.5} success />}
            {tone === 'bad' && <AlertTriangle danger size={UNIT * 1.5} />}
            {checking && <Spinner inverted size={UNIT * 1.5} />}
            {statusText}
          </StatusPillStyle>
          <Spacing ml={1.5} />
          {!isNew && (
            <>
              <Button
                compact
                noBackground
                onClick={() => {
                  if (typeof window !== 'undefined'
                    && window.confirm(`Delete service ${saved.name}? Its exports stay.`)) {
                    // @ts-ignore
                    remove();
                  }
                }}
              >
                Delete
              </Button>
              <Spacing ml={1} />
            </>
          )}
          <Button
            disabled={!dirty || !slug || !!unfinished}
            loading={isSaving}
            onClick={() => save()}
          >
            {dirty ? 'Save' : 'Saved'}
          </Button>
          <Spacing ml={1} />
          <Button
            beforeIcon={<CubeWithArrowDown />}
            disabled={!draft.pipelines.length || !slug || problems.length > 0 || running
              || !!unfinished}
            loading={running || isStarting}
            onClick={exportNow}
            primary
          >
            {dirty ? 'Save and export' : 'Export'}
          </Button>
        </FlexContainer>
      </HeaderStyle>

      {(running || job?.state === 'failed' || exported) && (
        <Spacing mt={2}>
          <SectionStyle>
            {running && (
              <>
                <FlexContainer justifyContent="space-between">
                  <Text>{job?.stage}</Text>
                  <Text monospace muted small>{Math.round(shownProgress * 100)}%</Text>
                </FlexContainer>
                <Spacing mt={1}><ProgressBar progress={shownProgress * 100} /></Spacing>
              </>
            )}
            {job?.state === 'failed' && (
              <CheckRow title="The export stopped" tone="bad">
                <ProblemLines problems={job.problems} />
              </CheckRow>
            )}
            {exported && (
              <>
                <FlexContainer alignItems="center" justifyContent="space-between">
                  <FlexContainer alignItems="center">
                    <Check size={UNIT * 2} success />
                    <Spacing ml={1} />
                    <Text bold large>{exported.name} is ready to build</Text>
                  </FlexContainer>
                  <LinkButtonStyle onClick={() => setExported(null)} type="button">
                    Hide
                  </LinkButtonStyle>
                </FlexContainer>
                <ExportedSteps service={exported} />
              </>
            )}
          </SectionStyle>
        </Spacing>
      )}

      <Spacing mt={2}>
        <PipelinesSection
          afterRuns={afterRuns}
          lastGoodCheck={lastGoodCheck}
          onAddAfterRun={addAfterRun}
          onChange={pipelines => update({ pipelines })}
          // @ts-ignore
          onDeleteAfterRun={id => deleteAfterRun(id)}
          pipelines={draft.pipelines}
          pipelinesAll={pipelinesAll}
          pipelinesByUUID={pipelinesByUUID}
        />
      </Spacing>

      <Spacing mt={2}>
        <TwoColumnsStyle>
          <CheckSection
            afterRuns={afterRuns.length}
            check={check}
            checking={checking}
            pipelines={draft.pipelines.length}
            problems={problems}
            schedules={schedules}
          />

          <SecretsSection
            check={check}
            checking={checking}
            pipelines={draft.pipelines.length}
            problems={problems}
            schedules={schedules}
          />
        </TwoColumnsStyle>
      </Spacing>

      {!isNew && (saved.image_builds || []).length > 0 && (
        <Spacing mt={2}>
          <Section
            subtitle="Measured from the image's layers after each build on this server. Next to it, the build before."
            title="Image size"
          >
            <ImageSize latest={saved.image_builds[0]} previous={saved.image_builds[1]} />
          </Section>
        </Spacing>
      )}

      <Spacing mt={2}>
        <Section
          right={(
            <Button compact onClick={() => setRows([...modelRows, newModelRow()])}>
              Add a model
            </Button>
          )}
          subtitle="Pulled from the registry when you export and kept in the image: blocks load the embedded copy, so the service runs the exact version it was exported with and needs no registry at run time."
          title="Models in the image"
        >
          <ModelsSection
            check={check}
            checkedFor={checkedFor}
            checking={checking}
            registry={draft.model_registry}
            rows={modelRows}
            setRegistry={value => update({ model_registry: value })}
            setRows={setRows}
          />
        </Section>
      </Spacing>

      {!isNew && (saved.models || []).some(model => model.uri.startsWith('models:/')) && (
        <Spacing mt={2}>
          <Section
            subtitle="Promote the version the registry's alias names now, or a challenger that did better. service.yaml pins the version and promotions.yaml records who promoted it and why; build and ship the image to put it in the service."
            title="Promote a model version"
          >
            <ModelPromotions serviceName={saved.name} />
          </Section>
        </Spacing>
      )}

      <Spacing mt={2}>
        <TwoColumnsStyle>
          <Section
            subtitle="The service keeps them in its data folder; give that folder a volume so they outlive the container."
            title="Keep run history, logs and metrics"
          >
            <CheckRow
              detail="Runs, block logs and outputs live in /var/lib/mage-service. Mount a volume there:"
              title="Run history and logs"
              tone="note"
            >
              <Spacing mt={1}>
                <CommandStyle>
                  {`docker run -v ${slug || 'service'}-data:/var/lib/mage-service ...`}
                </CommandStyle>
              </Spacing>
              <Spacing mt={1}>
                <Text muted small>
                  Kubernetes: deploy/kubernetes.yaml in the build context claims a volume. ECS:
                  an EFS volume. Cloud Run and Code Engine without a volume keep history as long
                  as the instance. MAGE_SERVICE_RETENTION_DAYS sets how long runs are kept.
                </Text>
              </Spacing>
            </CheckRow>
            <CheckRow
              detail="Every line goes to stdout. With MAGE_SERVICE_LOG_FORMAT=json, CloudWatch, Cloud Logging, Loki or IBM Log Analysis keep and search them."
              title="Logs in your platform"
              tone="note"
            />
            <CheckRow
              detail="GET /metrics serves Prometheus metrics without a token. Runs by pipeline and status come from the run history, so they outlive restarts with the volume; block durations and failures restart with the service, and Prometheus keeps their history."
              title="Metrics"
              tone="note"
            >
              <Spacing mt={1}>
                <CommandStyle>
                  {`scrape_configs:\n  - job_name: ${slug || 'service'}\n    static_configs:\n      - targets: ['${slug || 'service'}:8080']`}
                </CommandStyle>
              </Spacing>
            </CheckRow>
          </Section>

          <Section title="Settings">
            <Text bold small>Runs of one pipeline at the same time</Text>
            <Text muted small>
              The most runs of each pipeline the service runs together. A run that starts
              while that many are running waits in the queue and starts when one finishes.
              Raise it for pipelines called often through the API; keep 1 for pipelines that
              must not overlap, such as an incremental load that moves a cursor.
            </Text>
            <Spacing mt={1}>
              <TextInput
                aria-label="Runs of one pipeline at the same time"
                compact
                fullWidth
                monospace
                onChange={(e) => {
                  const value = e.target.value.replace(/[^0-9]/g, '');
                  update({ max_runs: value ? Number(value) : null });
                }}
                placeholder="Empty: each pipeline's own limit, 1 when it sets none"
                value={draft.max_runs ? String(draft.max_runs) : ''}
              />
            </Spacing>
            <Spacing mt={2}>
              <Text bold small>Extra files in the image</Text>
              <Text muted small>
                Files the blocks reach by a computed path, such as a model chosen at run time.
                Paths the blocks name are found without this.
              </Text>
              <Spacing mt={1}>
                {draft.include.map(path => (
                  <PillStyle key={path}>
                    {path}{' '}
                    <ChipCloseStyle
                      aria-label={`Remove ${path}`}
                      onClick={() => update({ include: draft.include.filter(p => p !== path) })}
                      type="button"
                    >
                      <Close muted size={UNIT * 1.25} />
                    </ChipCloseStyle>
                  </PillStyle>
                ))}
              </Spacing>
              <FlexContainer>
                <div style={{ flex: 1 }}>
                  <TextInput
                    compact
                    fullWidth
                    monospace
                    onChange={e => setIncludeInput(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter' && includeInput.trim()) {
                        update({ include: [...draft.include, includeInput.trim()] });
                        setIncludeInput('');
                      }
                    }}
                    placeholder="models/churn.onnx"
                    value={includeInput}
                  />
                </div>
                <Spacing ml={1} />
                <Button
                  compact
                  disabled={!includeInput.trim()}
                  onClick={() => {
                    update({ include: [...draft.include, includeInput.trim()] });
                    setIncludeInput('');
                  }}
                >
                  Add
                </Button>
              </FlexContainer>
            </Spacing>
            <Spacing mt={2}>
              <Text muted small>
                Saved in {saved.path || `services/${slug || 'name'}/service.yaml`} in the
                project, so it goes to Git with your pipelines.
                {saved.path === 'pipeline_services.yaml'
                  && ' Saving it moves it to its own folder, services/'
                  + `${slug || 'name'}/.`}
                {' '}The same from the command line:
              </Text>
              <Spacing mt={1}>
                <CommandStyle>
                  {`mage service check ${slug || 'name'}\nmage service build ${slug || 'name'}`}
                </CommandStyle>
              </Spacing>
            </Spacing>
          </Section>
        </TwoColumnsStyle>
      </Spacing>

      {draft.pipelines.length >= 1 && (
        <Spacing mt={2}>
          <Section
            subtitle="Airflow schedules the run and the service runs it, with its own packages: they never share a Python environment."
            title="Run it from Airflow"
          >
            <CheckRow
              detail="Install mageml-airflow in Airflow and add a MageML service connection: the service URL as its host, MAGE_SERVICE_TOKEN as its password. Retries never start a second run, the run's log lines go to the task log, and clearing the task cancels the run."
              title="A DAG task per pipeline"
              tone="note"
            >
              <Spacing mt={1}>
                <CommandStyle>
                  {airflowSnippet(draft.pipelines[0], slug)}
                </CommandStyle>
              </Spacing>
            </CheckRow>
          </Section>
        </Spacing>
      )}
    </div>
  );
}

// The DAG that runs a pipeline of the service from Airflow (packages/mageml-airflow).
export function airflowSnippet(pipeline: string, slug: string): string {
  const name = slug || 'service';
  return [
    '# AIRFLOW_CONN_MAGEML_DEFAULT=\'{"conn_type": "mageml_service", '
      + `"host": "http://${name}:8080", "password": "<MAGE_SERVICE_TOKEN>"}'`,
    'from airflow.sdk import DAG',
    'from mageml_airflow.operators import MageMLServiceRunOperator',
    '',
    `with DAG('${pipeline}', schedule='@daily'):`,
    '    MageMLServiceRunOperator(',
    `        task_id='${pipeline}',`,
    `        pipeline='${pipeline}',`,
    '        variables={\'day\': \'{{ ds }}\'},',
    '        deferrable=True,',
    '    )',
  ].join('\n');
}

// Services saved in the project, and a workbench to check, change and export one.
function Services() {
  const { data, mutate } = api.pipeline_services.list({}, { revalidateOnFocus: false });
  const { data: dataExports, mutate: mutateExports } = api.pipeline_service_exports.list(
    {},
    { revalidateOnFocus: false },
  );
  const { data: dataPipelines } = api.pipelines.list(
    { _limit: 1000, include_schedules: 1 },
    { revalidateOnFocus: false },
  );
  const services: ServiceDefinitionType[] = useMemo(
    () => data?.pipeline_services || [],
    [data],
  );
  const exportsList: ExportListItem[] = useMemo(
    () => dataExports?.pipeline_service_exports || [],
    [dataExports],
  );
  const pipelinesAll: PipelineType[] = useMemo(
    () => dataPipelines?.pipelines || [],
    [dataPipelines],
  );
  const pipelinesByUUID = useMemo(
    () => pipelinesAll.reduce((acc, p) => ({ ...acc, [p.uuid]: p }), {}),
    [pipelinesAll],
  );
  const [selectedName, setSelectedName] = useState<string>(null);
  const [newDraft, setNewDraft] = useState<ServiceDefinitionType>(null);
  // A new service keeps its editor when it is first saved, until another one is chosen: its
  // Save and export goes on showing the export it started.
  const [editorKey, setEditorKey] = useState<string>(null);
  const [savedNow, setSavedNow] = useState<ServiceDefinitionType>(null);

  useEffect(() => {
    if (!selectedName && !newDraft && services.length) {
      setSelectedName(services[0].name);
    }
  }, [newDraft, selectedName, services]);

  const selected = newDraft
    || services.find(s => s.name === selectedName)
    || (savedNow?.name === selectedName ? savedNow : null);
  const unsavedExports = exportsList.filter(e => !services.some(s => s.name === e.name));

  const startNew = (pipelines: string[] = [], base: string = 'new-service') => {
    const taken = new Set(services.map(s => s.name));
    let name = base;
    let index = 2;
    while (taken.has(name)) {
      name = `${base}-${index}`;
      index += 1;
    }
    setNewDraft({ ...emptyDefinition(name), pipelines });
    setSelectedName(null);
    setEditorKey(`new-${Date.now()}`);
  };

  // /services?service=<name> opens a service; /services?new=<pipeline> starts one with that
  // pipeline, from the pipeline's settings ("Make it a service").
  const router = useRouter();
  const fromUrl = useRef(false);
  useEffect(() => {
    if (fromUrl.current || !data) {
      return;
    }
    fromUrl.current = true;
    const { new: newPipeline, service } = router?.query || {};
    if (typeof service === 'string' && services.some(s => s.name === service)) {
      setSelectedName(service);
    } else if (typeof newPipeline === 'string' && newPipeline) {
      const base = newPipeline.toLowerCase().replace(/[^a-z0-9-]+/g, '-')
        .replace(/^-+|-+$/g, '') || 'new-service';
      startNew([newPipeline], base);
    }
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [data]);

  return (
    <PageStyle>
      <div>
        <RailStyle>
          <Spacing p={1.5}>
            <FlexContainer alignItems="center" justifyContent="space-between">
              <Text bold>Services</Text>
              <Button compact onClick={() => startNew()} primary>New service</Button>
            </FlexContainer>
          </Spacing>
          {newDraft && (
            <RailItemStyle selected type="button">
              <Text monospace>{newDraft.name}</Text>
              <Text muted xsmall>Not saved yet</Text>
            </RailItemStyle>
          )}
          {services.map(service => (
            <RailItemStyle
              key={service.name}
              onClick={() => {
                setNewDraft(null);
                setSelectedName(service.name);
                setEditorKey(null);
              }}
              selected={!newDraft && service.name === selectedName}
              type="button"
            >
              <Text monospace>{service.name}</Text>
              <Text muted xsmall>
                {plural(service.pipelines.length, 'pipeline')}
                {' · '}
                {service.exported_at
                  ? `exported ${timeAgo(new Date(service.exported_at).getTime() / 1000)}`
                  : 'not exported'}
              </Text>
              {(service.deployments || []).map(deployment => (
                <Text
                  danger={deployment.state !== 'running'}
                  key={deployment.environment}
                  muted={deployment.state === 'running'}
                  title={[deployment.image, deployment.commit].filter(Boolean).join(' · ')}
                  warning={deployment.drift === 'behind the repository'}
                  xsmall
                >
                  {deployment.environment}: {deployment.drift}
                </Text>
              ))}
            </RailItemStyle>
          ))}
          {data && !services.length && !newDraft && (
            <Spacing p={1.5}><Text muted small>No saved services yet.</Text></Spacing>
          )}
          {unsavedExports.length >= 1 && (
            <Spacing p={1.5}>
              <Text muted xsmall>Exported from the pipelines list</Text>
              {unsavedExports.map(e => (
                <Spacing key={e.name} mt={1}>
                  <FlexContainer alignItems="center" justifyContent="space-between">
                    <div style={{ minWidth: 0 }}>
                      <Text monospace small>{e.name}</Text>
                      <Text muted xsmall>
                        {timeAgo(new Date(e.exported_at).getTime() / 1000)}
                      </Text>
                    </div>
                    <FlexContainer>
                      <LinkButtonStyle
                        onClick={() => initiateDownload(e.download_token)}
                        type="button"
                      >
                        .zip
                      </LinkButtonStyle>
                      <Spacing ml={1} />
                      <LinkButtonStyle
                        onClick={() => {
                          setNewDraft({ ...emptyDefinition(e.name), pipelines: e.pipelines });
                          setSelectedName(null);
                          setEditorKey(`new-${Date.now()}`);
                        }}
                        type="button"
                      >
                        Save
                      </LinkButtonStyle>
                    </FlexContainer>
                  </FlexContainer>
                </Spacing>
              ))}
            </Spacing>
          )}
        </RailStyle>
        <Spacing mt={1.5} px={0.5}>
          <a href={GUIDE_URL} rel="noreferrer" target="_blank">
            <Text muted small>How services work</Text>
          </a>
          <Spacing mt={0.5} />
          <a href={DEPLOY_URL} rel="noreferrer" target="_blank">
            <Text muted small>Where to deploy them</Text>
          </a>
        </Spacing>
      </div>

      <div>
        {!selected && data && (
          <EmptyStyle>
            <Text bold large>Package pipelines as a service</Text>
            <Spacing mt={1}>
              <Text muted>
                One Docker image that runs your pipelines without MageML: an HTTP API to start
                runs, their schedules, runs that start after other runs, run history, logs and
                metrics.
              </Text>
            </Spacing>
            <Spacing mt={3}>
              <StepsStyle>
                {[
                  ['1', 'Pick the pipelines', 'Features and scoring, ETL and its checks: any mix of Python, R, Rust and SQL.'],
                  ['2', 'Check it here', 'Blocks, packages, secrets and run flow, checked as you change them.'],
                  ['3', 'Export and deploy', 'Download the build context; run it on Kubernetes, Cloud Run, Code Engine, Container Apps or ECS.'],
                ].map(([number, title, detail]) => (
                  <StepCardStyle key={number}>
                    <NumberStyle>{number}</NumberStyle>
                    <Spacing mt={1}><Text bold>{title}</Text></Spacing>
                    <Spacing mt={0.5}><Text muted small>{detail}</Text></Spacing>
                  </StepCardStyle>
                ))}
              </StepsStyle>
            </Spacing>
            <Spacing mt={3}>
              <Button onClick={() => startNew()} primary>New service</Button>
            </Spacing>
          </EmptyStyle>
        )}
        {selected && (
          <Workbench
            definition={selected}
            isNew={!!newDraft}
            key={editorKey || (newDraft ? `new-${newDraft.name}` : selected.name)}
            onDeleted={() => {
              setSelectedName(null);
              setEditorKey(null);
              mutate();
            }}
            onExported={() => {
              mutate();
              mutateExports();
            }}
            onSaved={(result) => {
              setNewDraft(null);
              setSavedNow(result);
              setSelectedName(result.name);
              mutate();
              mutateExports();
            }}
            pipelinesAll={pipelinesAll}
            pipelinesByUUID={pipelinesByUUID}
          />
        )}
      </div>
    </PageStyle>
  );
}

export default Services;
