package cwms.cda.data.dao;

import cwms.cda.features.CdaFeatures;
import org.jooq.DSLContext;
import org.togglz.core.context.FeatureContext;

public final class LocationsDaoFactory {
    public static LocationsDao getLocationsDao(DSLContext dsl) {
        if (FeatureContext.getFeatureManager().isActive(CdaFeatures.LOCATION_GEOMETRY))
        {
            return new LocationsDaoLatestCodegenImpl(dsl);
        }
        return new LocationsDaoImpl(dsl);
    }
}
