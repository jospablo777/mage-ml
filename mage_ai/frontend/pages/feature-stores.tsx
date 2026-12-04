import Dashboard from '@components/Dashboard';
import FeatureStores from '@components/FeatureStores';
import PrivateRoute from '@components/shared/PrivateRoute';
import Spacing from '@oracle/elements/Spacing';
import { PADDING_UNITS } from '@oracle/styles/units/spacing';

function FeatureStoresPage() {
  return (
    <Dashboard
      title="Feature stores"
      uuid="FeatureStores/index"
    >
      <Spacing p={PADDING_UNITS}>
        <FeatureStores />
      </Spacing>
    </Dashboard>
  );
}

FeatureStoresPage.getInitialProps = async () => ({});

export default PrivateRoute(FeatureStoresPage);
