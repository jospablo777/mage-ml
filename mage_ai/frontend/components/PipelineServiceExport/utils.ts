import { LANGUAGE_NAMES, ServiceExportType, ServiceModelType } from './types';

export function defaultServiceName(pipelineUUIDs: string[], projectName?: string): string {
  const raw = pipelineUUIDs?.length === 1 ? pipelineUUIDs[0] : (projectName || 'pipelines');

  return slugServiceName(raw) || 'pipelines';
}

export function slugServiceName(name: string): string {
  return (name || '').toLowerCase().replace(/[^a-z0-9-]+/g, '-').replace(/^-+|-+$/g, '');
}

export function runCommands(service: ServiceExportType): string {
  const hasEnvironment = service?.environment?.length >= 1;

  return [
    ...(hasEnvironment ? ['cp .env.example .env   # then fill in the variables'] : []),
    'docker run -d -p 8080:8080 -e MAGE_SERVICE_TOKEN=change-me \\',
    `  -v ${service.name}-data:/var/lib/mage-service \\`,
    `  ${hasEnvironment ? '--env-file .env ' : ''}${service.name}:1.0`,
  ].join('\n');
}

export function callCommand(service: ServiceExportType): string {
  const pipelineUUID = service?.pipelines?.[0]?.uuid;

  return [
    'curl -X POST -H "Authorization: Bearer change-me" \\',
    `  "http://localhost:8080/v1/pipelines/${pipelineUUID}/runs?wait=60"`,
  ].join('\n');
}

export function plural(count: number, word: string): string {
  return `${count} ${word}${count === 1 ? '' : 's'}`;
}

export function languagesOf(blocks: { language?: string }[]): string[] {
  return Array.from(new Set((blocks || []).map(b => b.language).filter(Boolean)))
    .map(language => LANGUAGE_NAMES[language] || language);
}

export function formatBytes(bytes: number): string {
  if (!bytes && bytes !== 0) {
    return null;
  }
  const units = ['bytes', 'KB', 'MB', 'GB'];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }

  return `${unit ? value.toFixed(1) : value} ${units[unit]}`;
}

// The registry version a model resolved to, as one line: churn-classifier version 10
// (champion), run 3f2a91c0.
export function describeModelVersion(model: ServiceModelType): string {
  return [
    [
      model.registered_name || null,
      model.version ? `version ${model.version}` : null,
      model.aliases?.length ? `(${model.aliases.join(', ')})` : null,
    ].filter(Boolean).join(' '),
    model.run_id ? `run ${model.run_id.slice(0, 8)}` : null,
  ].filter(Boolean).join(', ');
}

// "Model churn (models:/x@champion) could not be downloaded and embedded: reason", from the
// export and the check, split so the app can name the model.
export function modelProblem(problem: string): { action: string; model: string; reason: string } {
  const match = problem.match(
    /^Model (\S+) \((.+?)\) could not be (downloaded and embedded|read from the registry): ([\s\S]*)$/,
  );

  return match ? { action: match[3], model: match[1], reason: match[4] } : null;
}
