import styled from 'styled-components';
import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react';

import Button from '@oracle/elements/Button';
import Checkbox from '@oracle/elements/Checkbox';
import FlexContainer from '@oracle/components/FlexContainer';
import FusionVerification from './FusionVerification';
import Headline from '@oracle/elements/Headline';
import Link from '@oracle/elements/Link';
import PipelineType, { ConcurrencyConfigRunLimitReachedActionEnum } from '@interfaces/PipelineType';
import BlockWorkers from './BlockWorkers';
import NewPythonWorker from './NewPythonWorker';
import WorkerCombination from './WorkerCombination';
import PythonWorkerStatus, { PythonWorkerType, workerLabel } from './PythonWorker';
import RunVariableTypes from './RunVariableTypes';
import Select from '@oracle/elements/Inputs/Select';
import SetupSection, { SetupSectionRow } from '@components/shared/SetupSection';
import Spacing from '@oracle/elements/Spacing';
import TagType from '@interfaces/TagType';
import TagsAutocompleteInputField from '@components/Tags/TagsAutocompleteInputField';
import Text from '@oracle/elements/Text';
import TextInput from '@oracle/elements/Inputs/TextInput';
import api from '@api';
import usePrevious from '@utils/usePrevious';
import useProject from '@utils/models/project/useProject';
import { EXECUTOR_TYPES } from '@interfaces/ExecutorType';
import {
  LOCAL_STORAGE_KEY_PIPELINE_EDIT_BLOCK_OUTPUT_LOGS,
  LOCAL_STORAGE_KEY_PIPELINE_EDIT_HIDDEN_BLOCKS,
} from '@storage/constants';
import {
  PADDING_UNITS,
  UNIT,
  UNITS_BETWEEN_ITEMS_IN_SECTIONS,
  UNITS_BETWEEN_SECTIONS,
} from '@oracle/styles/units/spacing';
import { get, set } from '@storage/localStorage';
import { isEqual } from '@utils/hash';
import { capitalize, isJsonString } from '@utils/string';
import { BLOCK_FUSION_CHAINS, BLOCK_FUSION_OFF, blockFusionOn } from '@utils/models/fusion';
import { neverRetryText, retryConfigToSave } from '@utils/retries';
import { pushUnique } from '@utils/array';

type PipelineSettingsProps = {
  isPipelineUpdating?: boolean;
  pipeline: PipelineType;
  updatePipeline: (pipeline: PipelineType) => void;
};

// The section's tools under its row: wider than the description column, narrower than
// the page.
const FooterStyle = styled.div`
  margin-top: ${UNIT}px;
  max-width: ${UNIT * 100}px;
`;

function PipelineSettings({
  isPipelineUpdating,
  pipeline,
  updatePipeline,
}: PipelineSettingsProps) {
  const {
    project,
  } = useProject();
  const refExecutorTypeSelect = useRef(null);
  const refExecutorTypeTextInput = useRef(null);

  const pipelineUUID = pipeline?.uuid;
  const blocks = useMemo(() => pipeline?.blocks || [], [pipeline]);
  // The services that run this pipeline: an edit here changes them.
  const { data: dataServices } = api.pipeline_services.list(
    { pipeline: pipelineUUID },
    { revalidateOnFocus: false },
    { pauseFetch: !pipelineUUID },
  );
  const services: { name: string; path?: string }[] = useMemo(
    () => dataServices?.pipeline_services || [],
    [dataServices],
  );

  // The project's Python workers (python_workers/<name>/), for the pipeline's Python blocks.
  const { data: dataWorkers, mutate: reloadWorkers } = api.python_workers.list(
    {},
    { revalidateOnFocus: false },
  );
  const workers: PythonWorkerType[] = useMemo(
    () => dataWorkers?.python_workers || [],
    [dataWorkers],
  );
  // The named workers the saved pipeline's Python blocks run in.
  const usedWorkers: string[] = useMemo(() => {
    const names = new Set<string>();
    const fallback = pipeline?.environment?.worker;
    blocks.forEach((block) => {
      if (block?.language !== 'python') {
        return;
      }
      const chosen = block?.configuration?.python_worker || fallback;
      if (chosen && chosen !== 'mage' && workers.some(w => w.name === chosen)) {
        names.add(chosen);
      }
    });

    return Array.from(names);
  }, [blocks, pipeline, workers]);

  const [pipelineAttributesTouched, setPipelineAttributesTouched] = useState<boolean>(false);
  // Where Python blocks run, chosen in the blocks' table and saved with the settings:
  // block UUID to its python_worker ('' for the pipeline's default).
  const [blockWorkers, setBlockWorkers] = useState<{ [block: string]: string }>({});

  const [editCustomExecutorType, setEditCustomExecutorType] = useState<boolean>(false);
  const [pipelineAttributes, setPipelineAttributesState] = useState<PipelineType>(null);

  const pipelinePrev = usePrevious(pipeline);
  useEffect(() => {
    if (!isEqual(pipeline, pipelinePrev)) {
      setPipelineAttributesState(pipeline);
    }
  }, [
    pipeline,
    pipelinePrev,
  ]);

  const setPipelineAttributes = useCallback((handlePrevious) => {
    setPipelineAttributesTouched(true);
    setPipelineAttributesState(handlePrevious);
  }, []);

  const localStorageHiddenBlocksKey =
    `${LOCAL_STORAGE_KEY_PIPELINE_EDIT_HIDDEN_BLOCKS}_${pipelineUUID}`;
  const [hiddenBlocks, setHiddenBlocksState] = useState<{
    [uuid: string]: boolean;
  }>({});

  const localStorageBlockOutputLogsKey =
    `${LOCAL_STORAGE_KEY_PIPELINE_EDIT_BLOCK_OUTPUT_LOGS}_${pipelineUUID}`;
  const [blockOutputLogs, setBlockOutputLogsState] = useState<boolean>(false);

  const setHiddenBlocks = useCallback((callback) => {
    setHiddenBlocksState((prev) => {
      const data = callback(prev);
      set(localStorageHiddenBlocksKey, JSON.stringify(data));

      return data;
    });
  }, [
    localStorageHiddenBlocksKey,
    setHiddenBlocksState,
  ]);

  const setBlockOutputLogs = useCallback((callback) => {
    setBlockOutputLogsState((prev) => {
      const data = callback(prev);
      set(localStorageBlockOutputLogsKey, data);

      return data;
    });
  }, [
    localStorageBlockOutputLogsKey,
    setBlockOutputLogsState,
  ]);

  useEffect(() => {
    const hiddenBlocksInitString = get(localStorageHiddenBlocksKey);
    if (hiddenBlocksInitString && isJsonString(hiddenBlocksInitString)) {
      setHiddenBlocksState(JSON.parse(hiddenBlocksInitString));
    }
  }, [
    localStorageHiddenBlocksKey,
    setHiddenBlocksState,
  ]);

  useEffect(() => {
    const initValue = get(localStorageBlockOutputLogsKey);
    if (initValue) {
      setBlockOutputLogsState(initValue);
    }
  }, [
    localStorageBlockOutputLogsKey,
    setBlockOutputLogsState,
  ]);

  const executorType = useMemo(() => pipelineAttributes?.executor_type, [pipelineAttributes]);
  useEffect(() => {
    if (!editCustomExecutorType
      && executorType
      && !EXECUTOR_TYPES.find(et => et === executorType)
    ) {
      setEditCustomExecutorType(true);
    }
  }, [
    editCustomExecutorType,
    executorType,
  ]);

  const allBlocksHidden = useMemo(() => {
    const arr = blocks?.filter(({ uuid }) => !!hiddenBlocks?.[uuid]);

    return arr.length === blocks.length;
  }, [
    blocks,
    hiddenBlocks,
  ]);

  const noBlocks = useMemo(() => !blocks?.length, [blocks]);

  // The chains of the saved pipeline that run as stages, from the server.
  const fusionStages = useMemo(
    () => (pipeline?.fusion_plan || []).filter(stage => stage?.length > 1),
    [pipeline],
  );

  const pipelineTags = useMemo(() => pipelineAttributes?.tags || [], [pipelineAttributes]);
  const { data: dataTags } = api.tags.list();
  const unselectedTags =
    useMemo(() => (dataTags?.tags || []).filter(({ uuid }) => !pipelineTags.includes(uuid)), [
      dataTags,
      pipelineTags,
    ]);

  const projectPipelineSettings = useMemo(() => project?.pipelines?.settings, [project]);
  const saveInCodeAutomaticallyToggled =
    useMemo(() => projectPipelineSettings?.triggers?.save_in_code_automatically
      && typeof pipelineAttributes?.settings?.triggers?.save_in_code_automatically === 'undefined',
    [
      pipelineAttributes,
      projectPipelineSettings,
    ]);

  return (
    <Spacing p={PADDING_UNITS}>
      <SetupSection
        description={services.length
          ? 'Changes to this pipeline change these services when they are built again.'
          : 'Run this pipeline without MageML: as an HTTP API, on a schedule or as a stream.'}
        title="Services"
      >
        <Spacing p={PADDING_UNITS}>
          {services.length > 0 && (
            <FlexContainer alignItems="center" flexWrap="wrap">
              <Text muted>Used by</Text>
              {services.map(({ name, path }) => (
                <Spacing key={name} ml={1}>
                  <Link
                    href={`/services?service=${encodeURIComponent(name)}`}
                    monospace
                    title={path}
                  >
                    {name}
                  </Link>
                </Spacing>
              ))}
            </FlexContainer>
          )}
          {dataServices && services.length === 0 && (
            <Link href={`/services?new=${encodeURIComponent(pipelineUUID)}`}>
              Make it a service
            </Link>
          )}
        </Spacing>
      </SetupSection>

      <Spacing mt={UNITS_BETWEEN_SECTIONS} />

      <SetupSection title="Details">
        <SetupSectionRow
          invalid={pipelineAttributesTouched && !pipelineAttributes?.name}
          textInput={{
            onChange: e => setPipelineAttributes(prev => ({
              ...prev,
              name: e.target.value,
            })),
            value: pipelineAttributes?.name,
          }}
          title="Pipeline name"
        />

        <SetupSectionRow
          textInput={{
            onChange: e => setPipelineAttributes(prev => ({
              ...prev,
              description: e.target.value,
            })),
            placeholder: 'Enter description...',
            value: pipelineAttributes?.description || '',
          }}
          title="Pipeline description"
        />

        <SetupSectionRow
          description="When enabled, this setting allows sharing of objects and memory space across blocks within a single pipeline."
          title="Run pipeline in a single process"
          toggleSwitch={{
            checked: !!pipelineAttributes?.run_pipeline_in_one_process,
            onCheck: (valFunc: (val: boolean) => boolean) => setPipelineAttributes(prev => ({
              ...prev,
              run_pipeline_in_one_process: valFunc(prev?.run_pipeline_in_one_process),
            })),
          }}
        />

        <SetupSectionRow
          description={(
            <>
              <Text muted small>
                On by default. In runs from triggers, schedules, backfills and the API, blocks
                that form a chain run in one process and pass their outputs in memory.
                Consecutive Rust blocks compile into one optimized plan, and consecutive R
                blocks share one R session. Each block keeps its run, logs and retries, and
                branches still run in parallel. Running a block in the editor is unchanged.
              </Text>
              <Text muted small>
                Turn it off only to debug a pipeline one block at a time; runs take longer.
              </Text>

              {pipelineAttributes?.run_pipeline_in_one_process && (
                <Text small warning>
                  Running the pipeline in a single process takes precedence over this setting.
                </Text>
              )}

              {blockFusionOn({ ...pipeline, ...pipelineAttributes }) && (
                <Spacing mt={1}>
                  {fusionStages?.length ? fusionStages.map((stage, stageIndex) => (
                    <FlexContainer alignItems="center" flexWrap="wrap" key={stage.join('>')}>
                      <Text muted small>
                        Stage {stageIndex + 1}:&nbsp;
                      </Text>
                      {stage.map((uuid, index) => (
                        <Text key={uuid} monospace small>
                          {index ? `→ ${uuid}` : uuid}&nbsp;
                        </Text>
                      ))}
                    </FlexContainer>
                  )) : (
                    <Text muted small>
                      No chains in the saved pipeline: each block runs alone.
                    </Text>
                  )}
                </Spacing>
              )}

              {pipeline?.uuid && (
                <Spacing mt={2}>
                  <FusionVerification pipelineUUID={pipeline.uuid} />
                </Spacing>
              )}
            </>
          )}
          title="Run chains of blocks together (recommended)"
          toggleSwitch={{
            checked: blockFusionOn({ ...pipeline, ...pipelineAttributes }),
            onCheck: (valFunc: (val: boolean) => boolean) => setPipelineAttributes(prev => ({
              ...prev,
              block_fusion: valFunc(blockFusionOn({ ...pipeline, ...prev }))
                ? BLOCK_FUSION_CHAINS
                : BLOCK_FUSION_OFF,
            })),
          }}
        />

        <SetupSectionRow
          description={(
            <Text muted small>
              Stores the output of every block in production runs, so you can open each one
              after the run. A compiled chain then computes each block&apos;s output instead
              of only the last one&apos;s, which is slower. Use it to debug.
            </Text>
          )}
          title="Keep every block's output"
          toggleSwitch={{
            checked: !!pipelineAttributes?.keep_block_outputs,
            onCheck: (valFunc: (val: boolean) => boolean) => setPipelineAttributes(prev => ({
              ...prev,
              keep_block_outputs: valFunc(!!prev?.keep_block_outputs),
            })),
          }}
        />

        <SetupSectionRow
          description={(
            <Text muted small>
              Removes the outputs a run stored once every block completes; a failed run keeps
              its own. It saves disk, and pipelines, reports and datasets that read this
              pipeline&apos;s outputs find nothing.
            </Text>
          )}
          title="Remove the outputs of runs that succeed"
          toggleSwitch={{
            checked: !!pipelineAttributes?.clean_after_success,
            onCheck: (valFunc: (val: boolean) => boolean) => setPipelineAttributes(prev => ({
              ...prev,
              clean_after_success: valFunc(!!prev?.clean_after_success),
            })),
          }}
        />

        <SetupSectionRow
          description={(
            <>
              <Text muted small>
                A block that needs packages MageML&apos;s Python does not have, or other
                versions of them, runs in a Python worker: an environment of its own.
                Choose the default for this pipeline&apos;s Python blocks here; a block can
                choose its own in its settings. A block whose worker is not prepared fails
                until it is.
              </Text>
              {!workers.length && (
                <Text muted small>
                  This project has no Python workers yet: add one from a template below.
                </Text>
              )}
            </>
          )}
          footer={(
            <FooterStyle>
              <BlockWorkers
                blocks={blocks}
                choices={blockWorkers}
                defaultWorker={pipelineAttributes?.environment?.worker}
                onChoose={(block, worker) => {
                  setPipelineAttributesTouched(true);
                  setBlockWorkers(prev => ({ ...prev, [block]: worker }));
                }}
                workers={workers}
              />
              {!!pipelineAttributes?.environment?.worker && (
                <PythonWorkerStatus
                  key={pipelineAttributes?.environment?.worker}
                  onPrepared={() => reloadWorkers()}
                  worker={workers.find(w => w.name === pipelineAttributes?.environment?.worker)}
                />
              )}
              {/* The blocks' own workers that are not prepared, prepared from here too. */}
              {workers
                .filter(worker => !worker.prepared && !worker.broken
                  && usedWorkers.includes(worker.name)
                  && worker.name !== pipelineAttributes?.environment?.worker)
                .map(worker => (
                  <PythonWorkerStatus
                    compact
                    key={worker.name}
                    onPrepared={() => reloadWorkers()}
                    worker={worker}
                  />
                ))}
              <WorkerCombination
                labels={Object.fromEntries(workers.map(worker => [worker.name, worker.label]))}
                mergeOn={(pipelineAttributes && 'worker_merge' in pipelineAttributes
                  ? pipelineAttributes.worker_merge : pipeline?.worker_merge) !== false}
                onMergeChange={on => setPipelineAttributes(prev => ({
                  ...prev,
                  worker_merge: on ? null : false,
                }))}
                pipelineUUID={pipelineUUID}
                workers={usedWorkers}
              />
              <NewPythonWorker
                onAdded={(name) => {
                  reloadWorkers();
                  setPipelineAttributes(prev => ({
                    ...prev,
                    environment: { ...prev?.environment, worker: name },
                  }));
                }}
              />
            </FooterStyle>
          )}
          selectInput={{
            labelFixed: 'Default for this pipeline',
            onChange: e => setPipelineAttributes(prev => ({
              ...prev,
              environment: e.target.value
                ? { worker: e.target.value }
                : { ...prev?.environment, worker: undefined },
            })),
            options: [
              { label: 'MageML\'s Python (built in)', value: '' },
              ...workers.map(worker => ({
                label: worker.broken ? `${workerLabel(worker)} · broken`
                  : worker.prepared ? workerLabel(worker) : `${workerLabel(worker)} · not prepared`,
                value: worker.name,
              })),
            ],
            value: pipelineAttributes?.environment?.worker || '',
          }}
          title="Where Python blocks run"
        />

        {!pipelineAttributes?.environment?.worker && (
        <SetupSectionRow
          description={(
            <>
              <Text muted small>
                The older way to give this pipeline&apos;s Python blocks other packages:
                every block shares the environment. A Python worker (above) is chosen block
                by block, prepared ahead and exported with services.
              </Text>
              <Text muted small>
                The Python data loaders, transformers, data exporters and custom blocks run
                in a virtual environment with the packages this file lists, instead of
                MageML&apos;s. The path is relative to the pipeline&apos;s folder. uv builds the
                environment on the first run that needs it, and later runs reuse it.
              </Text>
              {Array.isArray(pipelineAttributes?.environment?.requirements) && (
                <Text small warning>
                  The requirements are listed in metadata.yaml; edit them there.
                </Text>
              )}
            </>
          )}
          textInput={Array.isArray(pipelineAttributes?.environment?.requirements) ? null : {
            monospace: true,
            onChange: e => setPipelineAttributes(prev => ({
              ...prev,
              environment: {
                ...prev?.environment,
                requirements: e.target.value,
              },
            })),
            placeholder: 'requirements.txt',
            value: (pipelineAttributes?.environment?.requirements as string) || '',
          }}
          title="Pipeline environment requirements"
        />
        )}

        {!!pipelineAttributes?.environment?.requirements && (
          <SetupSectionRow
            description={(
              <Text muted small>
                The Python version of the environment; the server&apos;s when empty.
              </Text>
            )}
            textInput={{
              monospace: true,
              onChange: e => setPipelineAttributes(prev => ({
                ...prev,
                environment: {
                  ...prev?.environment,
                  python: e.target.value,
                },
              })),
              placeholder: '3.12',
              value: pipelineAttributes?.environment?.python || '',
            }}
            title="Pipeline environment Python version"
          />
        )}

        <SetupSectionRow
          description={(
            <>
              <Text muted small>
                Every time a trigger is created or updated in this pipeline,
                it’ll be automatically be persisted it in code.
              </Text>

              {projectPipelineSettings?.triggers?.save_in_code_automatically && (
                <Text small warning>
                  This settings is enabled at the project level.
                  Changing the value here will only affect this pipeline.
                </Text>
              )}
            </>
          )}
          title="Save triggers in code automatically"
          toggleSwitch={{
            checked: saveInCodeAutomaticallyToggled || !!pipelineAttributes?.settings?.triggers?.save_in_code_automatically,
            onCheck: (valFunc: (val: boolean) => boolean) => setPipelineAttributes(prev => ({
              ...prev,
              settings: {
                ...prev?.settings,
                triggers: {
                  ...prev?.settings?.triggers,
                  save_in_code_automatically: valFunc(
                    saveInCodeAutomaticallyToggled ||  prev?.settings?.triggers?.save_in_code_automatically,
                  ),
                },
              },
            })),
          }}
        />
      </SetupSection>

      <Spacing mt={UNITS_BETWEEN_SECTIONS}>
        <SetupSection title="Pipeline level concurrency">
          <SetupSectionRow
            description={(
              <>
                <Text muted small>
                  Limit the concurrent pipeline runs across all triggers in this pipeline.
                </Text>
              </>
            )}
            textInput={{
              monospace: true,
              onChange: e => setPipelineAttributes(prev => ({
                ...prev,
                concurrency_config: {
                  ...prev?.concurrency_config,
                  pipeline_run_limit_all_triggers: Number(e.target.value),
                },
              })),
              placeholder: 'e.g. 40',
              type: 'number',
              value: String(pipelineAttributes?.concurrency_config?.pipeline_run_limit_all_triggers || ''),
            }}
            title="Pipeline run limit across all triggers"
          />

          <SetupSectionRow
            description={(
              <>
                <Text muted small>
                  Limit the concurrent pipeline runs in a single trigger for this pipeline.
                </Text>
              </>
            )}
            textInput={{
              monospace: true,
              onChange: e => setPipelineAttributes(prev => ({
                ...prev,
                concurrency_config: {
                  ...prev?.concurrency_config,
                  pipeline_run_limit: Number(e.target.value),
                },
              })),
              placeholder: 'e.g. 10',
              type: 'number',
              value: String(pipelineAttributes?.concurrency_config?.pipeline_run_limit || ''),
            }}
            title="Pipeline run limit in 1 trigger"
          />

          <SetupSectionRow
            description={(
              <>
                <Text muted small>
                  Limit the concurrent blocks runs in one pipeline run.
                </Text>
              </>
            )}
            textInput={{
              monospace: true,
              onChange: e => setPipelineAttributes(prev => ({
                ...prev,
                concurrency_config: {
                  ...prev?.concurrency_config,
                  block_run_limit: Number(e.target.value),
                },
              })),
              placeholder: 'e.g. 20',
              type: 'number',
              value: String(pipelineAttributes?.concurrency_config?.block_run_limit || ''),
            }}
            title="Block run limit"
          />

          <SetupSectionRow
            description={(
              <>
                <Text muted small>
                  Choose whether to wait or skip when the pipeline run limit is reached.
                </Text>
              </>
            )}
            selectInput={{
              onChange: e => setPipelineAttributes(prev => ({
                ...prev,
                concurrency_config: {
                  ...prev?.concurrency_config,
                    on_pipeline_run_limit_reached: e.target.value,
                },
              })),
              options: Object.values(ConcurrencyConfigRunLimitReachedActionEnum)?.map(key => ({
                label: capitalize(key),
                value: key,
              })),
              placeholder: 'Select an option',
              value: pipelineAttributes?.concurrency_config?.on_pipeline_run_limit_reached || '',
            }}
            title="How to handle new pipeline runs when limit reached"
          />
        </SetupSection>
      </Spacing>

      <Spacing mt={UNITS_BETWEEN_SECTIONS}>
        <Headline>
          Run variables
        </Headline>

        <Text muted>
          Typed variables are checked before a run starts: Run@once, triggers, the API and
          mage run refuse a wrong or missing value and name it. Defaults are the
          pipeline&apos;s global variables.
        </Text>

        <Spacing mt={1}>
          <RunVariableTypes
            onChange={variableTypes => setPipelineAttributes(prev => ({
              ...prev,
              variable_types: variableTypes,
            }))}
            types={pipelineAttributes?.variable_types}
            variables={pipeline?.variables}
          />
        </Spacing>
      </Spacing>

      <Spacing mt={UNITS_BETWEEN_SECTIONS}>
        <Headline>
          Executor type
        </Headline>

        <Text muted>
          For more information on this setting, please read the <Link
            href="https://github.com/jospablo777/mage-ml/blob/main/docs-md/production/configuring-production-settings/compute-resource.md#pipeline-executor"
            openNewWindow
          >
            documentation
          </Link>.
        </Text>

        <Spacing mt={1}>
          {!editCustomExecutorType && (
            <Select
              label="Executor type"
              onChange={e => setPipelineAttributes(prev => ({
                ...prev,
                executor_type: e.target.value,
              }))}
              primary
              ref={refExecutorTypeSelect}
              value={pipelineAttributes?.executor_type || ''}
            >
              {EXECUTOR_TYPES.map(executorTypeOption => (
                <option key={executorTypeOption} value={executorTypeOption}>
                  {executorTypeOption}
                </option>
              ))}
            </Select>
          )}
          {editCustomExecutorType && (
            <TextInput
              label="Executor type"
              monospace
              onChange={e => setPipelineAttributes(prev => ({
                ...prev,
                executor_type: e.target.value,
              }))}
              ref={refExecutorTypeTextInput}
              setContentOnMount
              value={pipelineAttributes?.executor_type || ''}
            />
          )}

          <Spacing mt={1}>
            <Link
              muted
              onClick={() => {
                if (editCustomExecutorType) {
                  setPipelineAttributes(prev => ({
                    ...prev,
                    executor_type: pipeline?.executor_type,
                  }));

                  setTimeout(() => refExecutorTypeSelect?.current?.focus(), 1);
                } else {
                  setTimeout(() => refExecutorTypeTextInput?.current?.focus(), 1);
                }
                setEditCustomExecutorType(!editCustomExecutorType);
              }}
              preventDefault
              small
            >
              {editCustomExecutorType
                ? 'Select a preset executor type'
                : 'Enter a custom executor type'
              }
            </Link>
          </Spacing>
        </Spacing>
      </Spacing>

      <Spacing mt={UNITS_BETWEEN_SECTIONS}>
        <Headline>
          Retry configuration
        </Headline>

        <Text muted>
          For more information on this setting, please read the <Link
            href="https://github.com/jospablo777/mage-ml/blob/main/docs-md/orchestration/pipeline-runs/retrying-block-runs.md"
            openNewWindow
          >
            documentation
          </Link>.
        </Text>

        <Spacing mt={1}>
          <FlexContainer>
            <TextInput
              label="Retries"
              monospace
              onChange={e => setPipelineAttributes(prev => ({
                ...prev,
                retry_config: {
                  ...prev?.retry_config,
                  retries: typeof e.target.value !== 'undefined' && e.target.value !== null
                    ? Number(e.target.value)
                    : e.target.value,
                },
              }))}
              setContentOnMount
              type="number"
              value={pipelineAttributes?.retry_config?.retries || ''}
            />

            <Spacing mr={1} />

            <TextInput
              label="Delay"
              monospace
              onChange={e => setPipelineAttributes(prev => ({
                ...prev,
                retry_config: {
                  ...prev?.retry_config,
                  delay: typeof e.target.value !== 'undefined' && e.target.value !== null
                    ? Number(e.target.value)
                    : e.target.value,
                },
              }))}
              setContentOnMount
              type="number"
              value={pipelineAttributes?.retry_config?.delay || ''}
            />

            <Spacing mr={1} />

            <TextInput
              label="Max delay"
              monospace
              onChange={e => setPipelineAttributes(prev => ({
                ...prev,
                retry_config: {
                  ...prev?.retry_config,
                  max_delay: typeof e.target.value !== 'undefined' && e.target.value !== null
                    ? Number(e.target.value)
                    : e.target.value,
                },
              }))}
              setContentOnMount
              type="number"
              value={pipelineAttributes?.retry_config?.max_delay || ''}
            />

            <Spacing mr={1} />

            <Checkbox
              checked={!!pipelineAttributes?.retry_config?.exponential_backoff}
              label="Exponential backoff"
              onClick={() => setPipelineAttributes(prev => ({
                ...prev,
                retry_config: {
                  ...prev?.retry_config,
                  exponential_backoff: !prev?.retry_config?.exponential_backoff,
                },
              }))}
            />
          </FlexContainer>

          <Spacing mt={PADDING_UNITS}>
            <TextInput
              label="Never retry (error types or texts, such as 404, FileNotFoundError)"
              monospace
              onChange={e => setPipelineAttributes(prev => ({
                ...prev,
                retry_config: {
                  ...prev?.retry_config,
                  never_retry: e.target.value,
                },
              }))}
              setContentOnMount
              value={neverRetryText(pipelineAttributes?.retry_config?.never_retry)}
            />
          </Spacing>
        </Spacing>
      </Spacing>

      <Spacing mt={UNITS_BETWEEN_SECTIONS}>
        <Headline>
          Tags
        </Headline>

        <Spacing mt={1}>
          <TagsAutocompleteInputField
            removeTag={(tag: TagType) => {
              setPipelineAttributes(prev => ({
                ...prev,
                tags: pipelineTags.filter(uuid => uuid !== tag.uuid),
              }));
            }}
            selectTag={(tag: TagType) => {
              setPipelineAttributes(prev => ({
                ...prev,
                tags: pushUnique(tag.uuid, pipelineTags, uuid => uuid === tag.uuid),
              }));
            }}
            selectedTags={pipelineTags?.map(tag => ({ uuid: tag }))}
            tags={unselectedTags}
            uuid={`TagsAutocompleteInputField-${pipeline?.uuid}`}
          />
        </Spacing>
      </Spacing>

      <Spacing mt={UNITS_BETWEEN_SECTIONS}>
        <FlexContainer>
          <Button
            disabled={!pipelineAttributesTouched}
            loading={isPipelineUpdating}
            // @ts-ignore
            onClick={() => updatePipeline({
              concurrency_config: pipelineAttributes?.concurrency_config,
              description: pipelineAttributes?.description,
              environment: pipelineAttributes?.environment || null,
              executor_type: pipelineAttributes?.executor_type,
              name: pipelineAttributes?.name,
              retry_config: retryConfigToSave(pipelineAttributes?.retry_config),
              block_fusion: pipelineAttributes?.block_fusion || null,
              ...(pipelineAttributes && 'worker_merge' in pipelineAttributes
                ? { worker_merge: pipelineAttributes.worker_merge } : {}),
              // Only the blocks whose worker changed. null, not a missing key: an empty
              // configuration would not be saved.
              blocks: blocks
                .filter(block => block.uuid in blockWorkers
                  && (blockWorkers[block.uuid] || null)
                    !== (block?.configuration?.python_worker || null))
                .map(block => ({
                  configuration: {
                    ...block?.configuration,
                    python_worker: blockWorkers[block.uuid] || null,
                  },
                  uuid: block.uuid,
                })),
              clean_after_success: !!pipelineAttributes?.clean_after_success,
              keep_block_outputs: !!pipelineAttributes?.keep_block_outputs,
              run_pipeline_in_one_process: pipelineAttributes?.run_pipeline_in_one_process,
              settings: pipelineAttributes?.settings,
              tags: pipelineAttributes?.tags,
              variable_types: pipelineAttributes?.variable_types || null,
              // @ts-ignore
            }).then(() => setPipelineAttributesTouched(false))}
            primary
          >
            Save pipeline settings
          </Button>
        </FlexContainer>
      </Spacing>

      <Spacing mt={UNITS_BETWEEN_SECTIONS}>
        <Checkbox
          checked={allBlocksHidden && !noBlocks}
          disabled={noBlocks}
          label="Hide all blocks in notebook"
          onClick={() => setHiddenBlocks(() => {
            if (allBlocksHidden) {
              return {};
            }

            return blocks?.reduce((acc, { uuid }) => ({
              ...acc,
              [uuid]: true,
            }), {});
          })}
        />
      </Spacing>

      <Spacing mt={UNITS_BETWEEN_ITEMS_IN_SECTIONS}>
        <Checkbox
          checked={blockOutputLogs}
          label="When running a block while editing a pipeline, output the block messages to the logs"
          // @ts-ignore
          onClick={() => setBlockOutputLogs(prev => !prev)}
        />
      </Spacing>
    </Spacing>
  );
}

export default PipelineSettings;
