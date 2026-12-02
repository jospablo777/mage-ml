import { useEffect, useState } from 'react';

import api from '@api';
import { POLL_MS, STAGE_CEILINGS, ServiceExportType } from './types';

// How long the full bar shows before the finished export replaces it.
const COMPLETED_PAUSE_MS = 350;

/**
 * An export the app follows while it runs (the export dialog and the Services page): its job,
 * polled until it ends, and the progress to show. Between polls the bar moves toward the end
 * of the current stage, never past it, so it neither stands still nor overtakes the export.
 */
export default function useExportJob(onCompleted: (service: ServiceExportType) => void) {
  const [job, setJob] = useState<ServiceExportType>(null);
  const [shownProgress, setShownProgress] = useState<number>(0);
  const running = job?.state === 'running';

  const { data } = api.pipeline_service_exports.detail(
    running ? job?.name : null,
    {},
    { refreshInterval: running ? POLL_MS : 0 },
  );
  useEffect(() => {
    const latest: ServiceExportType = data?.pipeline_service_export;
    if (!latest || !running || latest.name !== job?.name) {
      return;
    }
    if (latest.state === 'completed') {
      setShownProgress(1);
      setTimeout(() => {
        setJob(null);
        onCompleted(latest);
      }, COMPLETED_PAUSE_MS);
    } else {
      setJob(latest);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [data]);

  useEffect(() => {
    if (!running) {
      return;
    }
    const interval = setInterval(() => {
      setShownProgress((prev) => {
        const reported = job?.progress || 0;
        const [, ceiling] = STAGE_CEILINGS.find(([end]) => reported < end) || [1, 0.99];
        const floor = Math.max(prev, reported);

        return floor + Math.max(0, ceiling - floor) * 0.06;
      });
    }, 120);

    return () => clearInterval(interval);
  }, [running, job?.progress]);

  // Follows an export that just started.
  const follow = (started: ServiceExportType) => {
    setShownProgress(started?.progress || 0.05);
    setJob(started);
  };

  return {
    follow,
    job,
    running,
    setJob,
    shownProgress,
  };
}
