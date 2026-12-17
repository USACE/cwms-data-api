package cwms.cda.ui;

import java.io.IOException;
import java.util.Set;
import java.util.regex.Pattern;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.RequestDispatcher;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.annotation.WebFilter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * Converts the error dispatch used to load known client-side routes into a successful response.
 */
@WebFilter(urlPatterns = {"/index.html"}, dispatcherTypes = {DispatcherType.ERROR})
public final class SpaErrorStatusFilter implements Filter {
    
    // Keep these paths synchronized with cda-gui/src/route-paths.js.
    private static final Set<String> SPA_ROUTES = Set.of(
        "/api-keys",
        "/api-keys/help",
        "/data-query",
        "/filter-expressions",
        "/legacy-format",
        "/location-search",
        "/regexp",
        "/swagger-ui",
        "/timestamps",
        "/user-lists",
        "/user-roles"
    );

    private static final Pattern USER_ROLL_PATTERN = Pattern.compile("/user-roles/[A-Za-z0-9-]+");

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        HttpServletRequest httpRequest = (HttpServletRequest)request;
        HttpServletResponse httpResponse = (HttpServletResponse)response;

        if (isClientRoute(httpRequest)) {
            httpResponse.setStatus(HttpServletResponse.SC_OK);
        }

        chain.doFilter(request, response);
    }

    private boolean isClientRoute(HttpServletRequest request) {
        String method = request.getMethod();
        if (!"GET".equalsIgnoreCase(method) && !"HEAD".equalsIgnoreCase(method)) {
            return false;
        }

        Object errorRequestUri = request.getAttribute(RequestDispatcher.ERROR_REQUEST_URI);
        if (!(errorRequestUri instanceof String)) {
            return false;
        }

        String path = removeContextPath((String)errorRequestUri, request.getContextPath());
        if (path.length() > 1 && path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }
        return SPA_ROUTES.contains(path) || USER_ROLL_PATTERN.matcher(path).matches();
    }

    private String removeContextPath(String requestUri, String contextPath) {
        if (contextPath == null || contextPath.isEmpty()) {
            return requestUri;
        }
        if (requestUri.equals(contextPath)) {
            return "/";
        }
        if (requestUri.startsWith(contextPath + "/")) {
            return requestUri.substring(contextPath.length());
        }
        return requestUri;
    }
}
