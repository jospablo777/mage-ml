import NextLink from 'next/link';
import { useCallback, useMemo } from 'react';
import { useRouter } from 'next/router';

import ClientOnly from '@hocs/ClientOnly';
import Divider from '@oracle/elements/Divider';
import Flex from '@oracle/components/Flex';
import FlexContainer from '@oracle/components/FlexContainer';
import GradientButton from '@oracle/elements/Button/GradientButton';
import KeyboardShortcutButton from '@oracle/elements/Button/KeyboardShortcutButton';
import ProjectType, { FeatureUUIDEnum } from '@interfaces/ProjectType';
import Spacing from '@oracle/elements/Spacing';
import Text from '@oracle/elements/Text';
import Tooltip from '@oracle/components/Tooltip';
import api from '@api';
import useProject from '@utils/models/project/useProject';
import {
  AlertTriangle,
  Database,
  Table,
  BranchAlt,
  Charts,
  CubeWithArrowDown,
  GraphWithNodes,
  Insights,
  DocumentIcon,
  Lightning,
  MultiShare,
  NavDashboard,
  PipelineV3,
  Schedule,
  Settings,
  Stack,
  HexagonAll,
  TemplateShapes,
  Terminal,
  TripleBoxes,
  Secrets,
} from '@oracle/icons';
import {
  NavigationItemStyle,
  NavigationLinkStyle,
} from './index.style';
import { PURPLE_BLUE } from '@oracle/styles/colors/gradients';
import { PADDING_UNITS, UNIT } from '@oracle/styles/units/spacing';
import { pushAtIndex } from '@utils/array';
import Link from '@oracle/elements/Link';

const ICON_SIZE = 3 * UNIT;
const DEFAULT_NAV_ITEMS = ({
  featureEnabled,
  project,
  projectPlatformActivated,
}: {
  featureEnabled: (featureUUID: FeatureUUIDEnum) => boolean;
  project?: ProjectType;
  projectPlatformActivated?: boolean;
}) => {
  const miscItems = [
    {
      Icon: DocumentIcon,
      id: 'files',
      label: () => 'Files',
      linkProps: {
        href: '/files',
      },
    },
    {
      Icon: TemplateShapes,
      id: 'templates',
      label: () => 'Templates',
      linkProps: {
        href: '/templates',
      },
    },
    {
      Icon: BranchAlt,
      id: 'version-control',
      label: () => 'Version control',
      linkProps: {
        href: '/version-control',
      },
    },
    {
      Icon: Terminal,
      id: 'terminal',
      label: () => 'Terminal',
      linkProps: {
        href: '/terminal',
      },
    },
    {
      Icon: Settings,
      id: 'settings',
      label: () => 'Settings',
      linkProps: {
        href: '/settings',
      },
    },
  ];

  return [
    {
      id: 'main',
      items: [
        {
          Icon: NavDashboard,
          id: 'overview',
          label: () => 'Overview',
          linkProps: {
            href: '/overview',
          },
        },
        {
          Icon: PipelineV3,
          id: 'pipelines',
          label: () => 'Pipelines',
          linkProps: {
            href: '/pipelines',
          },
        },
        {
          Icon: Lightning,
          id: 'triggers',
          label: () => 'Triggers',
          linkProps: {
            href: '/triggers',
          },
        },
        {
          Icon: Schedule,
          id: 'pipeline-runs',
          label: () => 'Pipeline runs',
          linkProps: {
            href: '/pipeline-runs',
          },
        },
        {
          Icon: Table,
          id: 'datasets',
          label: () => 'Datasets',
          linkProps: {
            href: '/datasets',
          },
        },
        {
          Icon: MultiShare,
          id: 'shares',
          label: () => 'Shares',
          linkProps: {
            href: '/shares',
          },
        },
        {
          Icon: Stack,
          id: 'feature-stores',
          label: () => 'Feature stores',
          linkProps: {
            href: '/feature-stores',
          },
        },
        {
          Icon: Database,
          id: 'ingestion',
          label: () => 'Ingestion',
          linkProps: {
            href: '/ingestion',
          },
        },
        {
          Icon: AlertTriangle,
          id: 'incidents',
          label: () => 'Incidents',
          linkProps: {
            href: '/incidents',
          },
        },
        {
          Icon: BranchAlt,
          id: 'promotions',
          label: () => 'Promotions',
          linkProps: {
            href: '/promotions',
          },
        },
        {
          Icon: Charts,
          id: 'reports',
          label: () => 'Apps and reports',
          linkProps: {
            href: '/reports',
          },
        },
        {
          Icon: GraphWithNodes,
          id: 'pipeline-dependencies',
          label: () => 'Dependencies',
          linkProps: {
            href: '/pipeline-dependencies',
          },
        },
        {
          Icon: CubeWithArrowDown,
          id: 'services',
          label: () => 'Services',
          linkProps: {
            href: '/services',
          },
        },
        {
          Icon: TripleBoxes,
          id: 'workers',
          label: () => 'Workers',
          linkProps: {
            href: '/workers',
          },
        },
        {
          Icon: Insights,
          id: 'monitors',
          label: () => 'Monitors',
          linkProps: {
            href: '/monitors',
          },
        },
        {
          Icon: HexagonAll,
          id: 'global-data-products',
          label: () => 'Global data products',
          linkProps: {
            href: '/global-data-products',
          },
        },
        {
          Icon: Secrets,
          id: 'secrets',
          label: () => 'Secrets',
          linkProps: {
            href: '/secrets',
          },
        },
      ],
    },
    {
      id: 'misc',
      items: miscItems,
    },
  ];
};

export type NavigationItem = {
  Icon?: any;
  // A count shown beside the label: items that need attention.
  attention?: number;
  IconSelected?: any;
  disabled?: boolean;
  id: string;
  isSelected?: (pathname: string, item: NavigationItem) => boolean;
  items?: NavigationItem[];
  label?: () => string;
  linkProps?: {
    as?: string;
    href: string;
  };
  onClick?: (e: any) => void;
};

export type VerticalNavigationProps = {
  aligned?: 'left' | 'right';
  // In a row, as the bar at the bottom of a phone's screen (G9).
  horizontal?: boolean;
  navigationItems?: NavigationItem[];
  showMore?: boolean;
  visible?: boolean;
};

function VerticalNavigation({
  aligned,
  horizontal,
  navigationItems,
  showMore,
  visible,
}: VerticalNavigationProps) {
  const router = useRouter();
  const { pathname } = router;

  const {
    featureEnabled,
    project,
    projectPlatformActivated,
  } = useProject();
  // Workers that need attention (not prepared, with known vulnerabilities, or with a package
  // held back) show as a count on Workers, from any page.
  const { data: dataWorkers } = api.python_workers.list({}, {
    refreshInterval: 5 * 60 * 1000,
    revalidateOnFocus: false,
  });
  const workersAttention = useMemo(() => (dataWorkers?.python_workers || []).filter(
    w => !w.prepared || w.security?.state === 'vulnerable' || w.held_back?.length > 0,
  ).length, [dataWorkers]);
  const defaultNavItems = useMemo(() => DEFAULT_NAV_ITEMS({
    featureEnabled,
    project,
    projectPlatformActivated,
  }).map(group => ({
    ...group,
    items: group.items.map(item => item.id === 'workers' && workersAttention > 0
      ? { ...item, attention: workersAttention } : item),
  })), [
    project,
    workersAttention,
  ]);

  const buildItem = useCallback((item, idx: number) => {
    const {
      Icon,
      IconSelected,
      disabled,
      id,
      isSelected,
      label,
      linkProps,
      onClick,
      tag,
      attention,
    } = item;
    const selected: boolean = isSelected
      ? isSelected(pathname, item)
      : !!pathname.match(new RegExp(`^/${id}[/]*`));

    const IconToUse = (selected && IconSelected) ? IconSelected : Icon;
    const displayText = attention > 0
      ? `${label?.()} (${attention} need${attention === 1 ? 's' : ''} attention)`
      : label?.();

    let buttonEl;
    let iconEl;

    const sharedNavigationItemProps = {
      primary: !IconToUse,
      selected: showMore && selected,
      showMore,
      withGradient: IconSelected,
    };

    if (selected && IconSelected) {
      iconEl = (
        <div
          style={{
            height: ICON_SIZE,
            width: ICON_SIZE,
          }}
        >
          <IconToUse muted size={ICON_SIZE} />
        </div>
      );

      if (showMore || visible) {
        iconEl = (
          <NavigationItemStyle {...sharedNavigationItemProps}>
            <IconToUse muted size={ICON_SIZE} />
          </NavigationItemStyle>
        );
      }

      buttonEl = (
        <GradientButton
          aria-label={displayText}
          backgroundGradient={PURPLE_BLUE}
          backgroundPanel
          basic
          borderWidth={2}
          disabled={disabled}
          linkProps={linkProps}
          onClick={onClick}
          paddingUnits={1}
        >
          {iconEl}
        </GradientButton>
      );

      if (showMore) {
        buttonEl = iconEl;
      }
    } else if (!selected || (selected && !IconSelected)) {
      iconEl = (
        <NavigationItemStyle {...sharedNavigationItemProps}>
          {IconToUse
            ? <IconToUse
              muted={!selected}
              size={ICON_SIZE}
            />
            : <Text>Edit</Text>
          }
        </NavigationItemStyle>
      );

      buttonEl = (
        <KeyboardShortcutButton
          // The icon alone names nothing for a screen reader.
          aria-label={displayText}
          disabled={disabled}
          inline
          linkProps={linkProps}
          noHoverUnderline
          noPadding
          onClick={onClick}
          primary={selected}
          sameColorAsText
          uuid={`VerticalNavigation/${id}`}
        >
          {iconEl}
        </KeyboardShortcutButton>
      );

      if (showMore) {
        buttonEl = iconEl;
      }
    }

    let el;
    if ('right' === aligned) {
      el = (
        <FlexContainer
          alignItems="center"
          fullWidth
          justifyContent="flex-end"
        >
          <Flex flex={1} justifyContent="flex-end">
            <Text noWrapping>
              {displayText}
            </Text>
          </Flex>
          <Spacing mr={2} />
          {iconEl}
        </FlexContainer>
      );
    } else {
      el = (
        <FlexContainer alignItems="center">
          {iconEl}
          <Spacing mr={2} />
          <Flex alignItems="center" flex={1} style={{ gap: 8 }}>
            <Text noWrapping>
              {displayText}
            </Text>

            {tag && (
              <div style={{
                borderRadius: 100,
                padding: '4px 10px',
                backgroundColor: '#00000099',
              }}>
                <Text bold small>
                  {tag}
                </Text>
              </div>
            )}
            {attention > 0 && (
              <Text bold small warning>
                {attention}
              </Text>
            )}
          </Flex>
        </FlexContainer>
      );
    }

    let clickEl = (
      <NavigationLinkStyle
        data-testid="navigation_link"
        href="#"
        onClick={onClick}
        selected={selected}
        {...(linkProps?.target ? {
          ...linkProps,
        } : {})}
      >
        {el}
      </NavigationLinkStyle>
    );
    if (linkProps && !linkProps?.target) {
      clickEl = (
        <NextLink legacyBehavior
          {...linkProps}
          passHref
        >
          {clickEl}
        </NextLink>
      );
    }

    if ('right' === aligned) {
      buttonEl = (
        <FlexContainer
          alignItems="center"
          fullWidth
          justifyContent="flex-end"
        >
          {buttonEl}
        </FlexContainer>
      );
    }

    let finalEl;

    if (visible) {
      finalEl = clickEl;
    } else if (showMore) {
      finalEl = buttonEl;
    } else {
      finalEl = (
        <Tooltip
          appearBefore={'right' === aligned}
          height={5 * UNIT}
          label={displayText}
          size={null}
          widthFitContent
        >
          {buttonEl}
        </Tooltip>
      );
    }

    if (horizontal) {
      return (
        <Spacing key={`button-${id}`} ml={idx >= 1 ? 1 : 0}>
          {buttonEl}
        </Spacing>
      );
    }

    return (
      <Spacing
        key={`button-${id}`}
        mt={showMore && visible
          ? 0
          : idx >= 1 ? PADDING_UNITS : 0
        }
      >
        {finalEl}
      </Spacing>
    );
  }, [
    aligned,
    horizontal,
    pathname,
    showMore,
    visible,
  ]);

  const buttons = useMemo(() => {
    const arr = [];
    (navigationItems || defaultNavItems).forEach((item, idx: number) => {
      const { id, items } = item;

      if (items?.length >= 1) {
        if (idx >= 1 && horizontal) {
          arr.push(<Spacing key={id} ml={2} />);
        } else if (idx >= 1) {
          arr.push(
            <Spacing
              key={id}
              my={visible ? PADDING_UNITS : PADDING_UNITS + 1}
            >
              <Divider light />
            </Spacing>,
          );
        }

        arr.push(...items.map((item2, idx2: number) => buildItem(item2, idx2)));
      } else {
        arr.push(buildItem(item, idx));
      }
    });

    return arr;
  }, [
    buildItem,
    defaultNavItems,
    horizontal,
    navigationItems,
    visible,
  ]);

  if (horizontal) {
    return (
      <ClientOnly>
        <FlexContainer alignItems="center">
          {buttons}
        </FlexContainer>
      </ClientOnly>
    );
  }

  return (
    <ClientOnly>
      {buttons}
    </ClientOnly>
  );
}

export default VerticalNavigation;
