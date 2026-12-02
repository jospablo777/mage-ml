import BuildAndShip from './BuildAndShip';
import Button from '@oracle/elements/Button';
import CopyToClipboard from '@oracle/components/CopyToClipboard';
import FlexContainer from '@oracle/components/FlexContainer';
import Spacing from '@oracle/elements/Spacing';
import Text from '@oracle/elements/Text';
import { Check, CubeWithArrowDown } from '@oracle/icons';
import { UNIT } from '@oracle/styles/units/spacing';
import { initiateDownload } from '@utils/downloads';
import { DEPLOY_TARGETS, DEPLOY_URL, ServiceExportType, ServiceModelType } from './types';
import { CommandStyle, PillStyle, StepNumberStyle, StepStyle } from './index.style';
import { callCommand, describeModelVersion, formatBytes, modelProblem, runCommands } from './utils';

export function ProblemLines({ problems }: { problems: string[] }) {
  return (
    <>
      {(problems || []).map((problem) => {
        const parsed = modelProblem(problem);

        return (
          <Spacing key={problem} mt={1}>
            {parsed ? (
              <>
                <Text bold danger small>
                  Error: the model {parsed.model} could not be {parsed.action}
                </Text>
                <Text muted small>{parsed.reason}</Text>
              </>
            ) : <Text small>{problem}</Text>}
          </Spacing>
        );
      })}
    </>
  );
}

export function EmbeddedModels({ models }: { models: ServiceModelType[] }) {
  if (!models?.length) {
    return null;
  }

  return (
    <Spacing mb={1}>
      {models.map(model => (
        <Spacing key={model.name} mt={1}>
          <FlexContainer alignItems="flex-start">
            <div style={{ paddingTop: 2 }}><Check size={UNIT * 2} success /></div>
            <Spacing ml={1} />
            <div>
              <Text>
                The model <Text bold inline monospace>{model.name}</Text> was embedded
              </Text>
              <Text muted small>
                {[
                  describeModelVersion(model),
                  formatBytes(model.size_bytes),
                  model.feature_service ? `Feast feature service ${model.feature_service}` : null,
                ].filter(Boolean).join(' · ') || model.uri}
              </Text>
            </div>
          </FlexContainer>
        </Spacing>
      ))}
    </Spacing>
  );
}

export function ExportedSteps({ service }: { service: ServiceExportType }) {
  const run = runCommands(service);
  const call = callCommand(service);

  return (
    <>
      <EmbeddedModels models={service.models} />
      <StepStyle>
        <StepNumberStyle>1</StepNumberStyle>
        <div>
          <Text bold>Download the build context</Text>
          <Spacing mt={1}>
            <Button
              beforeIcon={<CubeWithArrowDown />}
              onClick={() => initiateDownload(service.download_token)}
              primary
            >
              Download {service.name}.zip
            </Button>
          </Spacing>
          {service.path && (
            <Spacing mt={1}>
              <Text muted small>
                Also on the server in <Text inline monospace small>{service.path}</Text>
              </Text>
            </Spacing>
          )}
        </div>
      </StepStyle>

      <StepStyle>
        <StepNumberStyle>2</StepNumberStyle>
        <div>
          <Text bold>Build and ship the image</Text>
          <Spacing mt={0.5}>
            <Text muted small>
              Unzip it and build for the chips you run on, here or in your CI; push it to your
              registry.
            </Text>
          </Spacing>
          <Spacing mt={1.5}><BuildAndShip name={service.name} /></Spacing>
        </div>
      </StepStyle>

      <StepStyle>
        <StepNumberStyle>3</StepNumberStyle>
        <div>
          <FlexContainer alignItems="center" justifyContent="space-between">
            <Text bold>Run it and start a run</Text>
            <CopyToClipboard copiedText={`${run}\n\n${call}`} linkText="Copy" small withCopyIcon />
          </FlexContainer>
          <Spacing mt={1}><CommandStyle>{run}</CommandStyle></Spacing>
          {service.environment?.length >= 1 && (
            <Spacing mt={1}>
              <Text muted small>Set in .env:</Text>
              <Spacing mt={0.5}>
                {service.environment.map(variable => (
                  <PillStyle key={variable.name}>
                    {variable.name}{variable.secret ? ' · secret' : ''}
                  </PillStyle>
                ))}
              </Spacing>
            </Spacing>
          )}
          <Spacing mt={1}><CommandStyle>{call}</CommandStyle></Spacing>
          <Spacing mt={1}>
            <Text muted small>
              Schedules run with MAGE_SERVICE_SCHEDULES=on.{' '}
              <Text inline monospace small>mage-console</Text> inside the container opens a
              live dashboard.
            </Text>
          </Spacing>
        </div>
      </StepStyle>

      <StepStyle>
        <StepNumberStyle>4</StepNumberStyle>
        <div>
          <Text bold>Deploy it</Text>
          <Spacing mt={1}>
            {DEPLOY_TARGETS.map(target => (
              <a href={DEPLOY_URL} key={target} rel="noreferrer" target="_blank">
                <PillStyle>{target}</PillStyle>
              </a>
            ))}
          </Spacing>
          <Spacing mt={0.5}>
            <Text muted small>
              The build context holds a Kubernetes manifest. Other platforms run the image as it
              is.
            </Text>
          </Spacing>
        </div>
      </StepStyle>
    </>
  );
}
