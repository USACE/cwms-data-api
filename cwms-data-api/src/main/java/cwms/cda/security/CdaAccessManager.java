package cwms.cda.security;

import com.google.common.flogger.FluentLogger;
import cwms.cda.CwmsDataApiAttributes;
import cwms.cda.data.dao.AuthDao;
import cwms.cda.data.dao.JooqDao;
import cwms.cda.spi.IdentityProvider;
import io.javalin.security.RouteRole;
import io.javalin.http.Context;
import io.javalin.http.Handler;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;

public final class CdaAccessManager implements Handler {
    private final Map<String, RouteRole[]> rateLimitedPaths = new HashMap<>();
    private final Map<String, BiPredicate<DataApiPrincipal, Set<RouteRole>>> customAuthorizers = new HashMap<>();

    @Override
    public void handle(Context ctx) throws Exception {
        DataApiPrincipal principal = getApiPrincipal(ctx);
        String path = ctx.endpoints().matchedHttpEndpoint().path; // we want the generic path here
        var routeRoles = ctx.routeRoles();
        if (customAuthorizers.containsKey(path)) {
            AuthDao.isAuthorized(ctx, principal, routeRoles, customAuthorizers.get(path));
        } else {
            AuthDao.isAuthorized(ctx, principal, routeRoles);
        }
        prepareContext(ctx, principal);
    }

    public static DataApiPrincipal getApiPrincipal(Context ctx) {
        return ctx.attribute(IdentityProvider.PRINCIPAL_KEY);
    }

    private void prepareContext(Context ctx, DataApiPrincipal p) {
        if (p == null) {
            AuthDao authDao = AuthDao.getInstance(JooqDao.getDslContext(ctx),
                                                  ctx.appData(CwmsDataApiAttributes.OFFICE_ID_KEY));
            authDao.prepareGuestContext(ctx);
        } else {
            AuthDao.prepareContextWithUser(ctx, p);
        }
    }    

    public void addCustomAuthorizer(String path, BiPredicate<DataApiPrincipal, Set<RouteRole>> authorizer) {
        customAuthorizers.put(path, authorizer);
    }
}
