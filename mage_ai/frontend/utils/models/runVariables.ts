// Typed run variables (orchestration/run_variables.py): the same checks as the server, so
// a run form names wrong values before it is sent. The server checks again.

export const RUN_VARIABLE_TYPES = [
  'string',
  'integer',
  'number',
  'boolean',
  'date',
  'datetime',
  'choice',
  'list',
  'json',
] as const;

export type RunVariableTypeName = typeof RUN_VARIABLE_TYPES[number];

export const LIST_ITEM_TYPES: RunVariableTypeName[] = [
  'string',
  'integer',
  'number',
  'boolean',
  'date',
  'datetime',
];

export interface RunVariableSpec {
  description?: string;
  items?: RunVariableTypeName;
  max?: number;
  max_length?: number;
  min?: number;
  min_length?: number;
  pattern?: string;
  required?: boolean;
  type: RunVariableTypeName;
  values?: (string | number | boolean)[];
}

export type RunVariableTypes = { [name: string]: RunVariableTypeName | RunVariableSpec };

export function normalizedTypes(types?: RunVariableTypes): { [name: string]: RunVariableSpec } {
  return Object.entries(types || {}).reduce((acc, [name, spec]) => ({
    ...acc,
    [name]: typeof spec === 'string' ? { type: spec } : spec,
  }), {});
}

function isEmpty(value: any): boolean {
  return value === null || typeof value === 'undefined'
    || (typeof value === 'string' && value.trim() === '');
}

function numberOf(value: any): number | null {
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : null;
  }
  if (typeof value !== 'string' || value.trim() === '') {
    return null;
  }
  const parsed = Number(value.trim());
  return Number.isFinite(parsed) ? parsed : null;
}

// Why the value is not of its type, or null.
export function valueProblem(spec: RunVariableSpec, value: any): string | null {
  const kind = spec.type;
  if (kind === 'list') {
    let items = value;
    if (typeof value === 'string') {
      const text = value.trim();
      try {
        items = text.startsWith('[')
          ? JSON.parse(text)
          : text.split(',').map(part => part.trim()).filter(Boolean);
      } catch {
        return 'is not a list';
      }
    }
    if (!Array.isArray(items)) {
      return 'is not a list';
    }
    for (let position = 0; position < items.length; position += 1) {
      const problem = valueProblem({ type: spec.items || 'string' }, items[position]);
      if (problem) {
        return `item ${position} ${problem}`;
      }
    }
    return null;
  }
  if (kind === 'json') {
    let parsed = value;
    if (typeof value === 'string') {
      try {
        parsed = JSON.parse(value);
      } catch {
        return 'is not JSON';
      }
    }
    return parsed !== null && typeof parsed === 'object' ? null : 'is not a JSON object or list';
  }
  if (value !== null && typeof value === 'object') {
    return `is not ${kind === 'integer' ? 'an' : 'a'} ${kind}`;
  }
  const text = String(value);
  if (kind === 'string') {
    if (typeof spec.min_length === 'number' && text.length < spec.min_length) {
      return `is shorter than ${spec.min_length} characters`;
    }
    if (typeof spec.max_length === 'number' && text.length > spec.max_length) {
      return `is longer than ${spec.max_length} characters`;
    }
    if (spec.pattern) {
      try {
        if (!new RegExp(`^(?:${spec.pattern})$`).test(text)) {
          return `does not match ${spec.pattern}`;
        }
      } catch {
        // Python's regular expressions differ in places; the server decides.
      }
    }
    return null;
  }
  if (kind === 'boolean') {
    if (typeof value === 'boolean') {
      return null;
    }
    return ['true', 'false', 'yes', 'no', '1', '0', 'on', 'off'].includes(text.trim().toLowerCase())
      ? null
      : 'is not true or false';
  }
  if (kind === 'integer' || kind === 'number') {
    const number = typeof value === 'boolean' ? null : numberOf(value);
    if (number === null) {
      return kind === 'integer' ? 'is not an integer' : 'is not a number';
    }
    if (kind === 'integer' && !Number.isInteger(number)) {
      return 'is not an integer';
    }
    if (typeof spec.min === 'number' && number < spec.min) {
      return `is less than ${spec.min}`;
    }
    if (typeof spec.max === 'number' && number > spec.max) {
      return `is more than ${spec.max}`;
    }
    return null;
  }
  if (kind === 'date') {
    const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(text.trim());
    if (!match) {
      return 'is not a date (YYYY-MM-DD)';
    }
    const day = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])));
    return day.getUTCDate() === Number(match[3]) ? null : 'is not a date (YYYY-MM-DD)';
  }
  if (kind === 'datetime') {
    return /^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$/
      .test(text.trim()) && !Number.isNaN(Date.parse(text.trim().replace(' ', 'T')))
      ? null
      : 'is not an ISO 8601 date-time';
  }
  if (kind === 'choice') {
    return (spec.values || []).some(allowed => String(allowed) === text)
      ? null
      : `is not one of ${(spec.values || []).join(', ')}`;
  }
  return null;
}

// Every problem of a run's variables, as the server words them.
export function runVariableProblems(
  types: RunVariableTypes,
  variables: { [name: string]: any },
  require: boolean = true,
): string[] {
  const problems = [];
  Object.entries(normalizedTypes(types)).forEach(([name, spec]) => {
    const value = variables?.[name];
    if (isEmpty(value)) {
      if (require && spec.required) {
        problems.push(`Variable ${name} is required.`);
      }
      return;
    }
    const problem = valueProblem(spec, value);
    if (problem) {
      const shown = typeof value === 'string' ? value : JSON.stringify(value);
      problems.push(`Variable ${name} (${spec.type}): '${shown}' ${problem}.`);
    }
  });
  return problems;
}

// A short description of a type for forms: "number, 0 to 5, required".
export function typeSummary(spec: RunVariableSpec): string {
  const parts: string[] = [spec.type === 'list' ? `list of ${spec.items || 'string'}` : spec.type];
  if (typeof spec.min === 'number' && typeof spec.max === 'number') {
    parts.push(`${spec.min} to ${spec.max}`);
  } else if (typeof spec.min === 'number') {
    parts.push(`at least ${spec.min}`);
  } else if (typeof spec.max === 'number') {
    parts.push(`at most ${spec.max}`);
  }
  if (spec.pattern) {
    parts.push(`matches ${spec.pattern}`);
  }
  if (spec.required) {
    parts.push('required');
  }
  return parts.join(', ');
}
