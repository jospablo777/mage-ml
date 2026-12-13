import React, { useCallback, useState } from 'react';

import ClickOutside from '@oracle/components/ClickOutside';
import ErrorPopup from '@components/ErrorPopup';
import ErrorsType from '@interfaces/ErrorsType';
import Flex from '@oracle/components/Flex';
import Head from '@oracle/elements/Head';
import Header, { BreadcrumbType, MenuItemType } from '@components/shared/Header';
import Subheader from './Subheader';
import TripleLayout from '@components/TripleLayout';
import VerticalNavigation, { VerticalNavigationProps } from './VerticalNavigation';
import useNarrowScreen from '@utils/hooks/useNarrowScreen';
import useProject from '@utils/models/project/useProject';
import {
  BOTTOM_NAVIGATION_HEIGHT,
  BottomNavigationStyle,
  ContainerStyle,
  VERTICAL_NAVIGATION_WIDTH,
  VerticalNavigationStyle,
} from './index.style';
import { HEADER_HEIGHT } from '@components/shared/Header/index.style';
import useTripleLayout, {
  DEFAULT_BEFORE_RESIZE_OFFSET,
} from '@components/TripleLayout/useTripleLayout';

export type DashboardSharedProps = {
  after?: any;
  afterHeader?: any;
  afterHidden?: boolean;
  afterWidth?: number;
  afterWidthOverride?: boolean;
  before?: any;
  beforeWidth?: number;
  setAfterHidden?: (value: boolean) => void;
  subheaderNoPadding?: boolean;
  uuid: string;
};

type DashboardProps = {
  addProjectBreadcrumbToCustomBreadcrumbs?: boolean;
  appendBreadcrumbs?: boolean;
  beforeHeader?: any;
  breadcrumbs?: BreadcrumbType[];
  children?: any;
  contained?: boolean;
  errors?: ErrorsType;
  headerMenuItems?: MenuItemType[];
  headerOffset?: number;
  hideAfterCompletely?: boolean;
  mainContainerHeader?: any;
  setAfterWidth?: (value: number) => void;
  setBeforeWidth?: (value: number) => void;
  setErrors?: (errors: ErrorsType) => void;
  subheaderChildren?: any;
  title: string;
} & DashboardSharedProps;

function Dashboard({
  addProjectBreadcrumbToCustomBreadcrumbs,
  after,
  afterHeader,
  afterHidden,
  afterWidth,
  afterWidthOverride,
  appendBreadcrumbs,
  before,
  beforeHeader,
  beforeWidth,
  breadcrumbs: breadcrumbsProp,
  children,
  contained,
  errors,
  headerMenuItems,
  headerOffset,
  hideAfterCompletely,
  mainContainerHeader,
  navigationItems,
  setAfterHidden,
  setAfterWidth,
  setBeforeWidth,
  setErrors,
  subheaderChildren,
  subheaderNoPadding,
  title,
  uuid,
}: DashboardProps & VerticalNavigationProps, ref) {
  // On a phone the side panels start collapsed to their strip, which opens them; a
  // 240 px filter panel left the logs 140 px on a 390 px screen (G9).
  const narrow = useNarrowScreen();
  const [beforeHiddenChoice, setBeforeHiddenChoice] = useState<boolean>(null);
  const [afterHiddenChoice, setAfterHiddenChoice] = useState<boolean>(null);
  // Wide screens keep the pages' own panel state, as before.
  const beforeHidden = narrow ? (beforeHiddenChoice ?? true) : undefined;
  const afterHiddenFinal = narrow ? (afterHiddenChoice ?? true) : afterHidden;
  const setAfterHiddenFinal = useCallback((value: boolean) => {
    if (narrow) {
      setAfterHiddenChoice(value);
    }
    setAfterHidden?.(value);
  }, [narrow, setAfterHidden]);

  const {
    mainContainerRef,
    mousedownActiveAfter,
    mousedownActiveBefore,
    setMousedownActiveAfter,
    setMousedownActiveBefore,
    setWidthAfter,
    setWidthBefore,
    widthAfter,
    widthBefore,
  } = useTripleLayout(uuid, {
    beforeResizeOffset: DEFAULT_BEFORE_RESIZE_OFFSET,
    setWidthAfter: setAfterWidth,
    setWidthBefore: setBeforeWidth,
    widthAfter: afterWidth,
    widthBefore: beforeWidth,
    widthOverrideAfter: afterWidthOverride,
  });

  const {
    project,
  } = useProject();

  const breadcrumbs = [];
  if (breadcrumbsProp) {
    // if (addProjectBreadcrumbToCustomBreadcrumbs) {
    //   breadcrumbs.push(...breadcrumbProjects);
    // }

    breadcrumbs.push(...breadcrumbsProp);
  }

  if ((!breadcrumbsProp?.length || appendBreadcrumbs) && project) {
    if (!breadcrumbsProp?.length) {
      breadcrumbs.unshift({
        bold: !appendBreadcrumbs,
        label: () => title,
      });
    }
  }

  return (
    <>
      <Head title={title} />

      <Header
        breadcrumbs={breadcrumbs}
        // excludeProject={!addProjectBreadcrumbToCustomBreadcrumbs}
        menuItems={headerMenuItems}
      />

      <ContainerStyle
        bottomOffset={narrow && navigationItems?.length !== 0 ? BOTTOM_NAVIGATION_HEIGHT : 0}
        ref={ref}
      >
        {narrow && navigationItems?.length !== 0 && (
          <BottomNavigationStyle aria-label="Navigation">
            <VerticalNavigation horizontal navigationItems={navigationItems} />
          </BottomNavigationStyle>
        )}
        {!narrow && navigationItems?.length !== 0 && (
          <VerticalNavigationStyle showMore>
            <VerticalNavigation
              navigationItems={navigationItems}
              showMore
            />
          </VerticalNavigationStyle>
        )}

        <Flex
          flex={1}
          flexDirection="column"
        >
          {/* @ts-ignore */}
          <TripleLayout
            after={after}
            afterHeader={afterHeader}
            afterHeightOffset={HEADER_HEIGHT}
            afterHidden={afterHiddenFinal}
            afterMousedownActive={mousedownActiveAfter}
            afterWidth={widthAfter}
            before={before}
            beforeHeader={beforeHeader}
            beforeHeightOffset={HEADER_HEIGHT}
            beforeHidden={before && narrow ? beforeHidden : undefined}
            beforeMousedownActive={mousedownActiveBefore}
            beforeWidth={before ? widthBefore : (narrow ? 0 : VERTICAL_NAVIGATION_WIDTH)}
            contained={contained}
            headerOffset={headerOffset}
            hideAfterCompletely={!after || hideAfterCompletely}
            leftOffset={before && !narrow ? VERTICAL_NAVIGATION_WIDTH : null}
            mainContainerHeader={mainContainerHeader}
            mainContainerRef={mainContainerRef}
            // The panel's header, with its hide button, only where the panel can be hidden:
            // on a wide screen it covered the top of panels whose page cannot hide them (a
            // run's tabs, the syncs status).
            setAfterHidden={setAfterHidden || narrow ? setAfterHiddenFinal : undefined}
            setAfterMousedownActive={setMousedownActiveAfter}
            setAfterWidth={setWidthAfter}
            setBeforeHidden={before && narrow ? setBeforeHiddenChoice : undefined}
            setBeforeMousedownActive={setMousedownActiveBefore}
            setBeforeWidth={setWidthBefore}
          >
            {subheaderChildren && (
              <Subheader noPadding={subheaderNoPadding}>
                {subheaderChildren}
              </Subheader>
            )}

            {children}
          </TripleLayout>
        </Flex>
      </ContainerStyle>

      {errors && (
        <ClickOutside
          disableClickOutside
          isOpen
          onClickOutside={() => setErrors?.(null)}
        >
          <ErrorPopup
            {...errors}
            onClose={() => setErrors?.(null)}
          />
        </ClickOutside>
      )}
    </>
  );
}

export default React.forwardRef(Dashboard);
