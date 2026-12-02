import CopyToClipboard from '@oracle/components/CopyToClipboard';
import FlexContainer from '@oracle/components/FlexContainer';
import Spacing from '@oracle/elements/Spacing';
import Spinner from '@oracle/components/Spinner';
import Text from '@oracle/elements/Text';
import { Section } from './Section';
import { ServiceExportType, plural } from '@components/PipelineServiceExport';
import { TableStyle } from './index.style';

const SERVICE_VARIABLES = [
  {
    name: 'MAGE_SERVICE_TOKEN',
    secret: true,
    what: 'Token for every API call. Without it the service makes one at start and prints it in its log.',
  },
  {
    name: 'MAGE_SERVICE_READ_TOKEN',
    secret: true,
    what: 'Optional read-only token, for dashboards and clients that only read.',
  },
  {
    name: 'MAGE_SERVICE_SCHEDULES',
    what: 'Set to on to run the schedules. Off by default, so a service and MageML never both run them.',
  },
  {
    name: 'MAGE_SERVICE_LOG_FORMAT',
    what: 'Set to json for log collectors.',
  },
  {
    name: 'MAGE_SERVICE_RETENTION_DAYS',
    what: 'Days runs, logs and outputs are kept. 30 by default.',
  },
  {
    name: 'MAGE_SERVICE_STRICT_ENV',
    what: 'Set to on to refuse to start while a variable the code requires is missing.',
  },
];

const SECRET_SOURCES = [
  ['Environment', '-e NAME=value, --env-file .env, Kubernetes secretKeyRef, ECS secrets'],
  ['A file per secret', 'NAME_FILE=/run/secrets/name sets NAME from the file'],
  ['A folder of files', 'MAGE_SERVICE_SECRETS_DIR=/run/secrets, one variable per file'],
  ['A secrets manager', 'MAGE_SERVICE_SECRETS with ibm:, aws:, aws-ssm: or file: references'],
];

function envTemplate(
  service: ServiceExportType,
  hasSchedules: boolean,
): string {
  const lines = [
    '# Settings of the service',
    'MAGE_SERVICE_TOKEN=change-me',
    ...(hasSchedules ? ['MAGE_SERVICE_SCHEDULES=on'] : []),
    'MAGE_SERVICE_LOG_FORMAT=json',
  ];
  if (service?.environment?.length) {
    lines.push('', '# What the pipelines read');
    service.environment.forEach(({ name, required, secret }) => {
      lines.push(`${name}=${secret ? '   # secret' : ''}${required && !secret ? '   # required' : ''}`);
    });
  }

  return lines.join('\n');
}


// What the pipelines and the service read from the environment, and where secrets can
// come from.
export default function SecretsSection({
  check,
  checking,
  pipelines,
  problems,
  schedules,
}: {
  check: ServiceExportType;
  checking: boolean;
  pipelines: number;
  problems: string[];
  schedules: number;
}) {
  return (
    <Section
      right={check && !problems.length ? (
        <CopyToClipboard
          copiedText={envTemplate(check, schedules > 0)}
          linkText="Copy .env"
          small
          withCopyIcon
        />
      ) : null}
      subtitle="Found in io_config.yaml (env_var) and in the blocks (os.getenv, os.environ, mage_secret_var). Give them to the container; values are never exported."
      title="Secrets and environment variables"
    >
      <Text bold small>What the pipelines read</Text>
      <Spacing mt={0.5}>
        {!pipelines && (
          <Text muted small>Add pipelines to see the variables they read.</Text>
        )}
        {pipelines >= 1 && !check && checking && (
          <FlexContainer alignItems="center">
            <Spinner inverted small />
            <Spacing ml={1} />
            <Text muted small>Checking the pipelines</Text>
          </FlexContainer>
        )}
        {pipelines >= 1 && problems.length >= 1 && !check?.environment && (
          <Text muted small>
            Fix the problems in the configuration check to see them.
          </Text>
        )}
        {pipelines >= 1 && check?.environment && !check.environment.length && (
          <Text muted small>
            Nothing: the pipelines read no environment variable.
          </Text>
        )}
        {check?.environment?.length >= 1 && (
          <TableStyle>
            <tbody>
              {check.environment.map(v => (
                <tr key={v.name}>
                  <td><Text monospace small>{v.name}</Text></td>
                  <td>
                    <Text muted small>
                      {[v.secret ? 'secret' : null, v.required ? 'required' : 'optional']
                        .filter(Boolean).join(', ')}
                    </Text>
                  </td>
                </tr>
              ))}
            </tbody>
          </TableStyle>
        )}
      </Spacing>

      <Spacing mt={2}>
        <Text bold small>What the service reads</Text>
        <Spacing mt={0.5}>
          <TableStyle>
            <tbody>
              {SERVICE_VARIABLES.map(v => (
                <tr key={v.name}>
                  <td style={{ whiteSpace: 'nowrap', width: '1%' }}>
                    <Text monospace small>{v.name}</Text>
                    {v.secret && <Text muted xsmall>secret</Text>}
                  </td>
                  <td>
                    <Text muted small>
                      {v.name === 'MAGE_SERVICE_SCHEDULES' && schedules > 0
                        ? `Set to on: this service has ${plural(schedules, 'schedule')}.`
                        : v.what}
                    </Text>
                  </td>
                </tr>
              ))}
            </tbody>
          </TableStyle>
        </Spacing>
      </Spacing>

      <Spacing mt={2}>
        <Text bold small>Where secrets can come from</Text>
        {SECRET_SOURCES.map(([title, how]) => (
          <Spacing key={title} mt={0.75}>
            <Text small>{title}</Text>
            <Text monospace muted xsmall>{how}</Text>
          </Spacing>
        ))}
      </Spacing>
    </Section>
  );
}
