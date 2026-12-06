import Dashboard from '@components/Dashboard';
import Reports from '@components/Reports';
import PrivateRoute from '@components/shared/PrivateRoute';
import Spacing from '@oracle/elements/Spacing';
import { PADDING_UNITS } from '@oracle/styles/units/spacing';

function ReportsPage() {
  return (
    <Dashboard
      title="Reports"
      uuid="Reports/index"
    >
      <Spacing p={PADDING_UNITS}>
        <Reports />
      </Spacing>
    </Dashboard>
  );
}

ReportsPage.getInitialProps = async () => ({});

export default PrivateRoute(ReportsPage);
