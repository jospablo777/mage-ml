import Dashboard from '@components/Dashboard';
import PrivateRoute from '@components/shared/PrivateRoute';
import Shares from '@components/Shares';
import Spacing from '@oracle/elements/Spacing';
import { PADDING_UNITS } from '@oracle/styles/units/spacing';

function SharesPage() {
  return (
    <Dashboard
      title="Shares"
      uuid="Shares/index"
    >
      <Spacing p={PADDING_UNITS}>
        <Shares />
      </Spacing>
    </Dashboard>
  );
}

SharesPage.getInitialProps = async () => ({});

export default PrivateRoute(SharesPage);
