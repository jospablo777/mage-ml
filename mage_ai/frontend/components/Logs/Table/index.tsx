import Ansi from '@components/shared/AnsiText';
import NextLink from 'next/link';
import { FixedSizeList } from 'react-window';
import React, { useCallback, useEffect, useMemo, useRef } from 'react';

import BlockType from '@interfaces/BlockType';
import Circle from '@oracle/elements/Circle';
import Flex from '@oracle/components/Flex';
import FlexContainer from '@oracle/components/FlexContainer';
import Link from '@oracle/elements/Link';
import LogType from '@interfaces/LogType';
import PipelineType, { PipelineTypeEnum } from '@interfaces/PipelineType';
import Spacing from '@oracle/elements/Spacing';
import Text from '@oracle/elements/Text';
import usePrevious from '@utils/usePrevious';
import { ChevronRight } from '@oracle/icons';
import { FilterQueryType } from '@components/Logs/Filter';
import { HEADER_HEIGHT } from '@components/shared/Header/index.style';
import { LogLevelIndicatorStyle } from '@components/Logs/index.style';
import { TAB_DETAILS, TAB_ERRORS } from '@components/Logs/Detail';
import { TableContainer, TableHeadStyle, TableRowStyle } from './index.style';
import { TabType } from '@oracle/components/Tabs/ButtonTabs';
import { ThemeType } from '@oracle/styles/themes/constants';
import { UNIT } from '@oracle/styles/units/spacing';
import { WIDTH_OF_SINGLE_CHARACTER_MONOSPACE } from '@components/DataTable';
import useNarrowScreen from '@utils/hooks/useNarrowScreen';
import { formatTimestamp } from '@utils/models/log';
import { get, set } from '@storage/localStorage';
import { getColorsForBlockType } from '@components/CodeBlock/index.style';
import { getLogScrollPositionLocalStorageKey } from '../utils';
import { goToWithQuery } from '@utils/routing';
import { shouldDisplayLocalTimezone } from '@components/settings/workspace/utils';
import { useWindowSize } from '@utils/sizes';

export const LOG_UUID_PARAM = 'log_uuid';

type LogsTableProps = {
  autoScrollLogs?: boolean;
  blocksByUUID: { [keyof: string]: BlockType };
  tableInnerRef: React.RefObject<any>;
  logs: LogType[];
  // Loads the lines of a gap: lines of a log file not loaded yet (components/Logs/windows.ts).
  onLoadGap?: (gap: LogType['gap']) => Promise<void>;
  onRowClick?: (tab?: TabType) => void;
  pipeline: PipelineType;
  query: FilterQueryType;
  saveScrollPosition?: boolean;
  setSelectedLog: (log: LogType) => void;
  themeContext: ThemeType;
};

// The time of a formatted timestamp ("2026-12-08 01:26:03.456" or an ISO date), for narrow
// screens.
export function timeOfDay(formatted: string): string {
  const found = /[T ](\d{2}:\d{2}:\d{2}(?:\.\d+)?)/.exec(formatted || '');
  return found ? found[1] : formatted;
}

function LogsTable({
  autoScrollLogs,
  blocksByUUID,
  tableInnerRef,
  logs,
  onLoadGap,
  onRowClick,
  pipeline,
  query,
  saveScrollPosition,
  setSelectedLog,
  themeContext,
}: LogsTableProps) {
  const displayLocalTimezone = shouldDisplayLocalTimezone();
  const { height: windowHeight } = useWindowSize();
  const tableRef = useRef(null);
  const isIntegration = useMemo(
    () => PipelineTypeEnum.INTEGRATION === pipeline?.type,
    [pipeline.type],
  );

  const logsPrev = usePrevious(logs);
  useEffect(() => {
    if (autoScrollLogs && (logsPrev || []).length !== (logs || []).length) {
      tableInnerRef?.current?.scrollIntoView(false);
    }
  }, [
    autoScrollLogs,
    logs,
    logsPrev,
    tableInnerRef,
  ]);

  const scrollPositionLocalStorageKey = useMemo(() => (
    getLogScrollPositionLocalStorageKey(pipeline?.uuid)
  ), [pipeline?.uuid]);

  useEffect(() => {
    if (saveScrollPosition) {
      tableRef?.current?.scrollTo(get(scrollPositionLocalStorageKey, 0));
    }
  }, [saveScrollPosition, scrollPositionLocalStorageKey]);

  let blockUUIDs = Object.keys(blocksByUUID || {});
  if (isIntegration) {
    const streamUUIDs = (pipeline?.data_integration?.catalog?.streams || []).map(
      ({ tap_stream_id }) => tap_stream_id,
    );
    const blockUUIDsWithStreamSet: Set<string> = new Set();
    blockUUIDs.forEach(blockUUID => {
      streamUUIDs.forEach(streamUUID => blockUUIDsWithStreamSet.add(`${blockUUID}:${streamUUID}:0`));
    });
    blockUUIDs = Array.from(blockUUIDsWithStreamSet);
  }

  const blockUUIDColWidth = useMemo(() => {
    const names = logs?.map(({ name }) => name.split('.log')[0]?.length);
    const maxBlockUUIDLength = Math.max(...names);
    const blockUUIDColWidth = Math.min(
      (maxBlockUUIDLength * WIDTH_OF_SINGLE_CHARACTER_MONOSPACE) + 12 + 8,  // add block color square and spacing
      UNIT * 50,
    );

    return blockUUIDColWidth;
  }, [
    logs,
  ]);

  // On a phone the message gets the width: the time instead of the date, and the block as
  // its color, with both in full as the cells' titles (G9).
  const narrow = useNarrowScreen();
  const dateColWidth = narrow ? 100 : (displayLocalTimezone ? 202 : 214);
  const blockColWidth = narrow ? 24 : blockUUIDColWidth + 16;

  const columns = [
    {
      uuid: '_',
      width: 28,
    },
    {
      uuid: narrow ? 'Time' : 'Date',
      width: dateColWidth,
    },
    {
      uuid: narrow ? '_' : 'Block',
      width: blockColWidth,
    },
    {
      uuid: 'Message',
    },
    {
      uuid: '_',
    },
  ];

  const renderRow = useCallback(({ data, index, style }) => {
    const {
      blocksByUUID,
      logs,
      themeContext,
    } = data;
    const { content, data: logData, gap, name } = logs[index];
    if (gap) {
      const shown = Math.min(gap.lines, 5000);
      return (
        <TableRowStyle
          className="table_row"
          onClick={() => onLoadGap?.(gap)}
          style={style}
        >
          <Flex />
          <Flex alignItems="center">
            <Text monospace muted noWrapping>
              {logData?.message}
              {' '}
            </Text>
            <Spacing mr={1} />
            <Text bold monospace noWrapping>
              {shown < gap.lines ? `Load the last ${shown.toLocaleString()}` : 'Load them'}
            </Text>
          </Flex>
        </TableRowStyle>
      );
    }
    const {
      block_uuid: blockUUIDProp,
      level,
      message,
      pipeline_uuid: pipelineUUID,
      timestamp,
      uuid,
    } = logData || {};

    let displayText = message == null ? content : message;
    if (Array.isArray(displayText)) {
      displayText = displayText.join(' ');
    } else if (typeof displayText === 'object') {
      displayText = JSON.stringify(displayText);
    }

    let idEl;
    const uuidInit = blockUUIDProp || name.split('.log')[0];
    let blockUUID = uuidInit;

    let streamID;
    let streamIndex;
    const parts = blockUUID.split(':');
    if (isIntegration) {
      blockUUID = parts[0];
      streamID = parts[1];
      streamIndex = parts[2];
    }

    let block = blocksByUUID[blockUUID];
    if (!block) {
      block = blocksByUUID[parts[0]];
    }

    if (block) {
      const color = getColorsForBlockType(
        block.type,
        { blockColor: block.color, theme: themeContext },
      ).accent;

      idEl = (
        <FlexContainer alignItems="center">
          <NextLink legacyBehavior
            as={`/pipelines/${pipelineUUID}/edit?block_uuid=${blockUUID}`}
            href="/pipelines/[pipeline]/edit"
            passHref
          >
            <Link
              block
              fullWidth
              sameColorAsText
              title={uuidInit}
              verticalAlignContent
            >
              <Circle
                color={color}
                size={UNIT * 1.5}
                square
              />

              {!narrow && <Spacing mr={1} />}

              {!narrow && <Text
                disableWordBreak
                monospace
                noWrapping
                title={blockUUIDProp}
                width={blockUUIDColWidth - 16}
              >
                {uuidInit}{streamID && ':'}{streamID && (
                  <Text default inline monospace>
                    {streamID}
                  </Text>
                )}{streamIndex >= 0 && ':'}{streamIndex >= 0 && (
                  <Text default inline monospace>
                    {streamIndex}
                  </Text>
                )}
              </Text>}
            </Link>
          </NextLink>
        </FlexContainer>
      );
    }

    return (
      <TableRowStyle
        className="table_row"
        onClick={() => {
          const log = logs[index];
          let logUUID = log.data?.uuid;

          if (query[LOG_UUID_PARAM] === logUUID) {
            logUUID = null;
          }

          if (log.data?.error) {
            onRowClick?.(TAB_ERRORS);
          } else {
            onRowClick?.(TAB_DETAILS);
          }

          goToWithQuery({ [LOG_UUID_PARAM]: logUUID });
          setSelectedLog(logUUID ? log : null);
        }}
        selected={query?.[LOG_UUID_PARAM] && query?.[LOG_UUID_PARAM] === uuid}
        style={{
          ...style,
        }}
      >
        <Flex
          alignItems="center"
          justifyContent="center"
          key="log_type"
          style={narrow ? { minWidth: 28, width: 28 } : undefined}
        >
          <LogLevelIndicatorStyle {...{ [level?.toLowerCase()]: true }} />
        </Flex>
        <Flex style={narrow ? { minWidth: dateColWidth, width: dateColWidth } : undefined}>
          <Text
            default
            key="log_timestamp"
            monospace
            noWrapping
            small={displayLocalTimezone || narrow}
            title={narrow ? formatTimestamp(timestamp, { localTimezone: displayLocalTimezone }) : undefined}
          >
            {narrow
              ? timeOfDay(formatTimestamp(timestamp, { localTimezone: displayLocalTimezone }))
              : formatTimestamp(timestamp, { localTimezone: displayLocalTimezone })}
          </Text>
        </Flex>
        <Flex
          style={{
            minWidth: narrow ? blockColWidth : blockUUIDColWidth,
            width: narrow ? blockColWidth : blockUUIDColWidth,
          }}
        >
          {idEl}
        </Flex>
        <Flex
          style={{
            overflow: 'auto',
          }}>
          <Text
            key="log_message"
            monospace
            textOverflow
            title={displayText}
          >
            <Ansi>
              {displayText}
            </Ansi>
          </Text>
        </Flex>
        <Flex
          flex="1"
          justifyContent="flex-end"
          key="chevron_right_icon"
        >
          <ChevronRight default size={2 * UNIT} />
        </Flex>
      </TableRowStyle>
    );
  }, [
    blockColWidth,
    blockUUIDColWidth,
    dateColWidth,
    displayLocalTimezone,
    narrow,
    isIntegration,
    onLoadGap,
    onRowClick,
    query,
    setSelectedLog,
  ]);

  return (
    <TableContainer>
      {/* Rows give each cell a UNIT margin on both sides (TableContainer); on a phone the
          header does the same, so its labels sit over their columns. */}
      <TableHeadStyle style={narrow ? { paddingLeft: UNIT } : undefined}>
        {columns.map((col, idx) => (
          <Flex
            alignItems="center"
            key={`${col}_${idx}`}
            style={{
              height: UNIT * 4,
              minWidth: col.width ? col.width + (narrow ? UNIT * 2 : 0) : null,
              width: col.width ? col.width + (narrow ? UNIT * 2 : 0) : null,
            }}
          >
            {col.uuid !== '_' &&
              <Text
                bold
                leftAligned
                monospace
                muted
              >
                {col.uuid}
              </Text>
            }
          </Flex>
        ))}
      </TableHeadStyle>
      <FixedSizeList
        // window height - header - subheader - table header - footer
        height={windowHeight - HEADER_HEIGHT - 86 - 34 - 58}
        innerRef={tableInnerRef}
        itemCount={logs.length}
        itemData={{
          blocksByUUID,
          logs,
          pipeline,
          themeContext,
        }}
        itemSize={UNIT * 3.75}
        onScroll={({ scrollOffset, scrollDirection }) => {
          /*
           * Check for "forward" scrollDirection and "0" scrollOffset value, or else
           * the saved scroll position will be overwritten to 0 when the page refreshes
           * or upon initially navigating to the logs page.
           */
          if (saveScrollPosition && !(scrollDirection === 'forward' && scrollOffset === 0)) {
            set(scrollPositionLocalStorageKey, scrollOffset);
          }
        }}
        ref={tableRef}
        width="100%"
      >
        {renderRow}
      </FixedSizeList>
    </TableContainer>
  );
}

export default LogsTable;
