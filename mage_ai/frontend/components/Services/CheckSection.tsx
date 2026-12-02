import FlexContainer from '@oracle/components/FlexContainer';
import Spacing from '@oracle/elements/Spacing';
import Spinner from '@oracle/components/Spinner';
import Text from '@oracle/elements/Text';
import { CheckRow, Expandable, Section } from './Section';
import {
  NumberStyle,
  ServiceExportType,
  TileStyle,
  TilesStyle,
  languagesOf,
  modelProblem,
  plural,
} from '@components/PipelineServiceExport';
import { connectorLabel } from './utils';

// The checks the export runs on the service as it is now: what would stop it, and what
// it holds when nothing does.
export default function CheckSection({
  afterRuns,
  check,
  checking,
  pipelines,
  problems,
  schedules,
}: {
  afterRuns: number;
  check: ServiceExportType;
  checking: boolean;
  pipelines: number;
  problems: string[];
  schedules: number;
}) {
  const checkPipelines = check?.pipelines || [];
  const blocksTotal = checkPipelines.reduce((acc, p) => acc + p.blocks.length, 0);
  const guarded = checkPipelines.flatMap(p => p.blocks.filter(b => b.conditions?.length));
  const languages = languagesOf(checkPipelines.reduce((acc, p) => acc.concat(p.blocks), []));

  return (
    <Section
      subtitle="The same checks the export runs, updated as you change the service."
      title="Configuration check"
    >
      {!pipelines && <Text muted>Add pipelines to check the service.</Text>}
      {pipelines >= 1 && !check && checking && (
        <FlexContainer alignItems="center">
          <Spinner inverted small />
          <Spacing ml={1} />
          <Text muted>Checking the pipelines</Text>
        </FlexContainer>
      )}
      {problems.map((problem) => {
        const model = modelProblem(problem);

        return model ? (
          <CheckRow
            detail={model.reason}
            key={problem}
            title={`The model ${model.model} could not be ${model.action}`}
            tone="bad"
          />
        ) : <CheckRow key={problem} title={problem} tone="bad" />;
      })}
      {check && !problems.length && (
        <>
          <TilesStyle>
            {[
              ['Pipelines', checkPipelines.length],
              ['Blocks', blocksTotal],
              ['Schedules', schedules],
              ['After-run', afterRuns],
            ].map(([label, value]) => (
              <TileStyle key={label as string}>
                <NumberStyle>{value}</NumberStyle>
                <Text muted xsmall>{label}</Text>
              </TileStyle>
            ))}
          </TilesStyle>
          <Spacing mt={1} />
          <CheckRow
            detail={`${languages.join(', ')}: every block runs in the service.`}
            title={`${plural(blocksTotal, 'block')} supported`}
            tone="ok"
          />
          {guarded.length >= 1 && (
            <CheckRow
              detail={'When a condition returns False the block and the blocks after it '
                + 'are skipped, and the run still completes, as in MageML.'}
              title={`${plural(guarded.length, 'block')} ${guarded.length === 1 ? 'runs' : 'run'} only when ${guarded.length === 1 ? 'its condition holds' : 'their conditions hold'}`}
              tone="ok"
            >
              <Expandable label="Show conditions">
                {guarded.map(b => (
                  <Text key={b.uuid} monospace xsmall>
                    {b.uuid}: {b.conditions.join(', ')}
                  </Text>
                ))}
              </Expandable>
            </CheckRow>
          )}
          <CheckRow
            detail="Modules the blocks import and files they name, copied into the image."
            title={plural(check.files?.length || 0, 'project file')}
            tone="ok"
          >
            {check.files?.length >= 1 && (
              <Expandable label="Show files">
                {check.files.map(f => <Text key={f} monospace xsmall>{f}</Text>)}
              </Expandable>
            )}
          </CheckRow>
          <CheckRow
            detail="Only what the blocks import, pinned to the versions MageML runs with."
            title={plural(Object.keys(check.packages || {}).length, 'Python package')}
            tone="ok"
          >
            {Object.keys(check.packages || {}).length >= 1 && (
              <Expandable label="Show packages">
                {Object.entries(check.packages).map(([n, v]) => (
                  <Text key={n} monospace xsmall>{n}=={v}</Text>
                ))}
              </Expandable>
            )}
          </CheckRow>
          <CheckRow
            detail={afterRuns
              ? 'No loops: every flow ends.'
              : 'Every pipeline also starts from the API: POST /v1/pipelines/<name>/runs.'}
            title={schedules
              ? `${plural(schedules, 'schedule')} ${schedules === 1 ? 'runs' : 'run'} when MAGE_SERVICE_SCHEDULES=on`
              : 'Runs start from the API'}
            tone="ok"
          />
          {checkPipelines.some(p => p.stream) && (
            <CheckRow
              detail={checkPipelines.filter(p => p.stream).map(p => (
                `${p.uuid}: ${connectorLabel(p.stream.source)} to `
                  + p.stream.sinks.map(connectorLabel).join(', ')
              )).join('; ')}
              title={`${plural(checkPipelines.filter(p => p.stream).length, 'stream')} run from the service's start`}
              tone="ok"
            />
          )}
          {(check.notes || []).map(note => (
            <CheckRow key={note} title={note} tone="note" />
          ))}
        </>
      )}
    </Section>
  );
}
