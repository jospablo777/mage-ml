import Dashboard from '@components/Dashboard';
import Promotions from '@components/Promotions';
import PrivateRoute from '@components/shared/PrivateRoute';
import Spacing from '@oracle/elements/Spacing';
import { PADDING_UNITS } from '@oracle/styles/units/spacing';

function PromotionsPage() {
  return (
    <Dashboard
      title="Promotions"
      uuid="Promotions/index"
    >
      <Spacing p={PADDING_UNITS}>
        <Promotions />
      </Spacing>
    </Dashboard>
  );
}

PromotionsPage.getInitialProps = async () => ({});

export default PrivateRoute(PromotionsPage);
