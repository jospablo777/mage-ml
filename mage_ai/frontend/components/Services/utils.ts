import { ServiceStreamConnector } from '@components/PipelineServiceExport';

// "kafka orders" or "stdout": what a stream reads or writes.
export function connectorLabel(connector: ServiceStreamConnector): string {
  return [connector.kind, connector.topics?.join(', ')].filter(Boolean).join(' ');
}
