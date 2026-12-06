import Dashboard from '@components/Dashboard';
import DataApps from '@components/Reports/DataApps';
import PrivateRoute from '@components/shared/PrivateRoute';
import Reports from '@components/Reports';
import Spacing from '@oracle/elements/Spacing';
import { PADDING_UNITS } from '@oracle/styles/units/spacing';

function ReportsPage() {
  return (
    <Dashboard
      title="Apps and reports"
      uuid="Reports/index"
    >
      <Spacing p={PADDING_UNITS}>
        <Reports />
        <Spacing mt={5}>
          <DataApps />
        </Spacing>
      </Spacing>
    </Dashboard>
  );
}

ReportsPage.getInitialProps = async () => ({});

export default PrivateRoute(ReportsPage);
