/*
 * MIT License
 *
 * Copyright (c) 2026 Hydrologic Engineering Center
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package cwms.cda;

import com.codahale.metrics.MetricRegistry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.google.common.flogger.FluentLogger;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import cwms.cda.api.auth.userlists.UserListController;
import cwms.cda.api.errors.ApplicationException;
import cwms.cda.api.errors.CdaError;
import cwms.cda.api.errors.ExceptionTraceSupport;
import cwms.cda.api.errors.RangeNotSatisfiableException;
import cwms.cda.data.dao.rss.QueueManager;
import cwms.cda.helpers.ConfigVariables;
import cwms.cda.openapi.OpenApiSchemeProcessor;
import cwms.cda.security.Authenticator;
import cwms.cda.security.CdaAccessManager;
import cwms.cda.security.Role;
import cwms.cda.validation.ValidationSetup;
import io.javalin.Javalin;
import io.javalin.compression.CompressionStrategy;
import io.javalin.config.JavalinConfig;
import io.javalin.config.RoutesConfig;
import io.javalin.security.RouteRole;
import io.javalin.http.BadRequestResponse;
import io.javalin.http.Header;
import io.javalin.http.TooManyRequestsResponse;
import io.javalin.openapi.plugin.OpenApiPlugin;
import io.javalin.plugin.bundled.RateLimitPlugin;
import io.javalin.plugin.bundled.RouteOverviewPlugin;
import io.opentelemetry.api.trace.Span;
import io.swagger.v3.oas.models.PathItem;

import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import java.util.jar.Manifest;

import javax.sql.DataSource;

import jakarta.servlet.http.HttpServletResponse;
import org.apache.http.entity.ContentType;
import org.eclipse.jetty.ee10.webapp.WebAppContext;
import org.eclipse.jetty.http.HttpCookie;
import org.eclipse.jetty.server.handler.ContextHandlerCollection;
import org.eclipse.jetty.session.DefaultSessionCache;
import org.eclipse.jetty.session.NullSessionDataStore;
import org.eclipse.jetty.ee10.servlet.SessionHandler;
import org.jooq.exception.DataAccessException;
import org.owasp.html.HtmlPolicyBuilder;
import org.owasp.html.PolicyFactory;

public final class CwmsDataApi {

    private static final FluentLogger logger = FluentLogger.forEnclosingClass();

    // based on https://bitbucket.hecdev.net/projects/CWMS/repos/cwms_aaa/browse/IntegrationTests/src/test/resources/sql/load_testusers.sql
    public static final String CWMS_USERS_ROLE = "CWMS Users";
    public static final String CAC_USER = "cac_auth";
    public static final String DATABASE = "database";
    public static final String IS_NEW_LRTS = "X-CWMS-LRTS-Formatting";
    public static final String LRTS_DESCRIPTION = """
        If True, will use the new 'Local Regular Time Series' naming scheme. For example 1DayLocal. Instead
        of the original PseudoRegular based scheme, for example ~1DayLocal. NOTE: this parameter only applies to
        the input and output of Time Series names. It is added to all endpoints and will be ignored when not required.
        The default values is false.
    """;

    // The VERSION should match the gradle version but not contain the patch version.
    // For example 2.4 not 2.4.13
    private static String VERSION = obtainFullVersion();

    public static final String APPLICATION_TITLE = "CWMS Data API";
    public static final String PROVIDER_KEY = "cwms.dataapi.access.provider";
    public static final String DEFAULT_OFFICE_KEY = "cwms.dataapi.default.office";
    public static final String DEFAULT_PROVIDER = "MultipleAccessManager";
    // specify the maximum number of requests allowed per time unit
    public static final String REQUEST_LIMIT_KEY = "cwms.dataapi.request.limit";
    private static final int REQUEST_LIMIT = Integer.parseInt(System.getProperty(REQUEST_LIMIT_KEY, "100"));
    private static final TimeUnit REQUEST_LIMIT_UNIT = TimeUnit.MINUTES;

    public static String getApiVersion() {
        return VERSION != null ? VERSION : "Not Yet Known";
    }

    private final String appContext;
    private final MetricRegistry metrics = new MetricRegistry(); 
    private final Javalin app;
    private final DataSource ds;
    private final int port;
    final OpenApiSchemeProcessor schemeProcessor;

    public static void main(String[] args)
    {
        //var cli = new CommandLine()
        final var appContext = args.length > 0 ? args[0] : "/cwms-data";
        final var uiPath = args.length > 1 ? new File(args[1]) : null;
        final var port = args.length > 2 ? Integer.parseInt(args[2]) : 7000;
        logger.atInfo().log("Initializing CWMS Data API Version:  " + VERSION);
        var ds = buildDataSource();
        var sessions = builderDefaultSessionHandler();
        var api = CwmsDataApi.builder()
                             .withContext(appContext)
                             .withPort(port)
                             .withUiWar(uiPath)
                             .withDataSource(ds)
                             .withSessionManager(sessions)
                             .build();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.atInfo().log("JVM Shutting down, stopping CDA and DataSource.");
            api.stop();
            if (ds instanceof AutoCloseable closeable) {
                try {
                    closeable.close();
                } catch (Exception ex) {
                    logger.atWarning().withCause(ex).log("Error closing data source.");
                }
            }
        }, "cda-shutdown"));

        api.start();
    }
    
    private CwmsDataApi(int port, String context, File uiWar, DataSource ds, SessionHandler sessionHandler) {
        this.ds = ds;
        this.port = port;
        this.appContext = context;
        logger.atInfo().log("Initializing Javalin.");

        var totalRequests = metrics.meter("cwms.dataapi.total_requests");
        ObjectMapper om = new ObjectMapper();
        om.setPropertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE);
        om.registerModule(new JavaTimeModule());

        PolicyFactory sanitizer = new HtmlPolicyBuilder().disallowElements("<script>").toFactory();

        final Authenticator authenticator = new Authenticator();
        schemeProcessor = new OpenApiSchemeProcessor(authenticator);

        final var cdaAccessManager = new CdaAccessManager();
        app = Javalin.create(config -> {
            config.http.defaultContentType = "application/json";
            config.http.generateEtags = true;
            config.http.compressionStrategy = CompressionStrategy.NONE;
            getOpenApiOptions(config, appContext);            
            config.requestLogger.http((ctx, ms) -> logger.atFinest().log(ctx.toString()));
            config.router.contextPath = appContext;
            ValidationSetup.registerValidation(config.validation);
            config.registerPlugin(new RateLimitPlugin());
            if (uiWar != null) {
                config.jetty.modifyServer(server -> {
                    var war = new WebAppContext();
                    war.setContextPath("");
                    war.setWar(uiWar.getAbsolutePath());
                    var handlers = new ContextHandlerCollection();
                    handlers.setHandlers(server.getHandler(), war);
                    server.setHandler(handlers);
                });
            }
            config.jetty.modifyServletContextHandler(handler -> {
                handler.setSessionHandler(sessionHandler);
            });

            config.appData(CwmsDataApiAttributes.POLICY_FACTORY_KEY, sanitizer);
            config.appData(CwmsDataApiAttributes.OBJECT_MAPPER_KEY, om);
            config.appData(CwmsDataApiAttributes.SCHEME_PROCESSOR_KEY, schemeProcessor);
            config.appData(CwmsDataApiAttributes.DATA_SOURCE_KEY, ds);
            config.appData(CwmsDataApiAttributes.OFFICE_ID_KEY, officeFromContext(context));
            config.registerPlugin(new RouteOverviewPlugin(o -> {}));
            config.routes
                .beforeMatched(authenticator)
                .beforeMatched(cdaAccessManager)
                .before(ctx -> { // we should also rate limit non-matched
                    if (CdaAccessManager.getApiPrincipal(ctx) == null) {
                        // NOTE: this becomes the global maximum rate.
                        // Endpoints may set stricter limits.
                        // They may not set looser limits.
                        ctx.header("RateLimit-Policy", "\"default\";q=100;w=60");
                        ctx.with(RateLimitPlugin.class).requestPerTimeUnit(REQUEST_LIMIT, REQUEST_LIMIT_UNIT);
                    }
                })
                .exception(TooManyRequestsResponse.class, (e, ctx) -> {
                    if (ctx.header("Rety-After") == null) {
                        // default if an endpoint doesn't set their own.
                        ctx.header("Retry-After", "60"); // Seconds to wait
                    }
                    ctx.status(e.getStatus()).result(e.getMessage());
                })
                .before(ctx -> totalRequests.mark())
                .before(ctx -> {
                    ctx.attribute(CwmsDataApiAttributes.POLICY_FACTORY_KEY.getId(), sanitizer);
                    ctx.header("X-Content-Type-Options", "nosniff");
                    ctx.header("X-Frame-Options", "SAMEORIGIN");
                    ctx.header("X-XSS-Protection", "1; mode=block");
                    // A given endpoint can override this, but otherwise we
                    // don't want javalin or jetty to even try to guess
                    ctx.res().setCharacterEncoding(null);
                })
                .beforeMatched(ctx -> {
                    // now that we can get the generic route, update the name.
                    var span = Span.current();
                    span.updateName(ctx.method() + " " + ctx.endpoint().path);
                })
                .exception(ApplicationException.class, (e, ctx) -> {
                    CdaError re = ExceptionTraceSupport.buildError(ctx, e.getCdaErrorMessage(),
                            e.getSource(), e.getDetails(), e);
                    if (e.getLoggerLevel().isPresent()) {
                        logger.at(e.getLoggerLevel().get()).withCause(e).log(re.toString());
                    }
                    ctx.status(e.getCdaHttpErrorCode()).json(re);
                })
                .exception(UnsupportedOperationException.class, (e, ctx) -> {
                    final CdaError re = ExceptionTraceSupport.buildError(ctx, "Not Implemented", e);
                    logger.atWarning().withCause(e)
                            .log("%s for request: %s", re, ctx.fullUrl());
                    ctx.status(HttpServletResponse.SC_NOT_IMPLEMENTED).json(re);
                })
                .exception(BadRequestResponse.class, (e, ctx) -> {
                    CdaError re = ExceptionTraceSupport.buildError(ctx, "Bad Request",
                        "User Input", new HashMap<>(e.getDetails()), e);
                    logger.atInfo().withCause(e).log(re.toString());
                    ctx.status(e.getStatus()).json(re);
                })
                .exception(RangeNotSatisfiableException.class, (e, ctx) -> {
                    CdaError re = ExceptionTraceSupport.buildError(ctx, "Requested range is not satisfiable", e);
                    logger.atInfo().withCause(e).log(re.toString());
                    ctx.header(Header.CONTENT_RANGE, "bytes */" + e.getTotalBytes());
                    ctx.status(HttpServletResponse.SC_REQUESTED_RANGE_NOT_SATISFIABLE).json(re);
                })
                .exception(IllegalArgumentException.class, (e, ctx) -> {
                    CdaError re = ExceptionTraceSupport.buildError(ctx, "Bad Request", e);
                    logger.atInfo().withCause(e).log(re.toString());
                    ctx.status(HttpServletResponse.SC_BAD_REQUEST).json(re);
                })
                .exception(DateTimeException.class, (e, ctx) -> {
                    CdaError re = ExceptionTraceSupport.buildError(ctx, e.getMessage(), e);
                    ctx.status(HttpServletResponse.SC_BAD_REQUEST).json(re);
                })
                .exception(DataAccessException.class, (e, ctx) -> {
                    // Whatever Dao is causing this exception to be thrown should be modified.
                    // The preferred pattern is for the Dao to catch DataAccessExceptions exceptions
                    // and for the dao to inspect the Oracle error code or error message as necessary
                    // to transform DataAccessExceptions (and their SQLException causes)
                    // into specific and appropriate exceptions with
                    // messages that are helpful and meaningful to end-users.

                    // CdaError does not include the Oracle exception message b/c this block catches
                    // all unhandled DataAccessExceptions and we don't know what is in the message
                    // it is unknown if the message would be safe/appropriate for users to see.
                    CdaError errResponse = ExceptionTraceSupport.buildError(ctx, "Database Error", e);
                    logger.atWarning().withCause(e).log("error on request[%s]: %s",
                                                        errResponse.getIncidentIdentifier(), ctx.req().getRequestURI());
                    ctx.status(500);
                    ctx.contentType(ContentType.APPLICATION_JSON.toString());
                    ctx.json(errResponse);
                })
                .exception(Exception.class, (e, ctx) -> {
                    CdaError errResponse = ExceptionTraceSupport.buildError(ctx, "System Error", e);
                    logger.atWarning().withCause(e).log("error on request[%s]: %s",
                            errResponse.getIncidentIdentifier(), ctx.req().getRequestURI());
                    ctx.status(500);
                    ctx.contentType(ContentType.APPLICATION_JSON.toString());
                    ctx.json(errResponse);
                })
                .options("/*", ctx -> {
                    // Respond with a 200 OK status for preflight checks.
                    // It is expected that the firewall in front of the API
                    // will handle any CORS headers.
                    ctx.status(200);
                });
                configureRoutes(config.routes, metrics, cdaAccessManager);
            });
        logger.atInfo().log("Javalin initialized.");
    }

    public void start() {
        logger.atFine().log("Starting queue subscriber for RSS feed.");
        QueueManager.ensureRssSubscribers(ds);
        logger.atFine().log("Starting CDA.");
        app.start(getListenHost(), port); // Always localhost, we only allow containerization or through proxy.
        logger.atInfo().log("Listening on %s:%d", app.unsafe.jetty.host, getPort());
    }

    /**
     * We only need CDA to listen on anyhost in the production environment.
     * Otherwise we force 127.0.0.1. AWS set the below environment variables
     * on all containers so we can check. However, as that is easily spoofed by a savy admin, we
     * print a message informating them they're on their own.
     *
     * Unfortunately, we can only make this so difficult to use the application incorrectly.
     * @return
     */
    private String getListenHost() {
        var metaDataUrl = System.getenv("ECS_CONTAINER_METADATA_URI_V4");
        if (metaDataUrl != null && !metaDataUrl.isBlank()) {
            logger.atWarning()
                  .log("""
                    Environment appears to be AWS. Listening on any host. If the environement is not
                    actually AWS fargate which requires anyhost, remove the environment variable
                    'ECS_CONTAINER_METADATA_URI_V4' used to trick the application.
                    You are otherwise on your own for support.
                  """.trim());
            return "0.0.0.0";
        } else {
            return "127.0.0.1";
        }
    }

    public void stop() {
        app.stop();   
    }

    public int getPort() {
        return app.port();
    }

    private void configureRoutes(RoutesConfig routes, MetricRegistry metrics, CdaAccessManager cdaAccessManager) {
        RouteRole[] requiredRoles = {new Role(CWMS_USERS_ROLE)};
        ApiServletRouteConfiguration.configureRoutes(routes, metrics, requiredRoles, cdaAccessManager);
    }

    /**
     * Obtain the build version, whether from within the jar or the class files location during development.
     * @return
     */
    private static String obtainFullVersion() {
        final String manifestPath = "META-INF/MANIFEST.MF";
        var loc = CwmsDataApi.class.getProtectionDomain().getCodeSource().getLocation();
        Path path;
        try {
            // URL.getFile() is not a filesystem path on Windows ("/C:/..."), so go through the URI.
            path = Path.of(loc.toURI());
        } catch (URISyntaxException e) {
            throw new RuntimeException("Error resolving cda code location", e);
        }
        Manifest manifest = null;
        try {
            if (path.toString().endsWith(".jar")) {
                try (var jarFile = new JarFile(path.toFile())) {
                    var entry = jarFile.getEntry(manifestPath);
                    try (var is = jarFile.getInputStream(entry)) {
                        manifest = new Manifest(is);
                    }
                }
            } else {
                // an unavoidable edge case. When run with way './gradew run' the jar itself is not referenced
                // so the location is the build/classes/java/main instead of being embedded within a jar.
                // adding this allows for correct rendering of the version when doing certain development.
                try (var is = Files.newInputStream(path.resolve("../../../resources/main/").resolve(manifestPath))) {
                    manifest = new Manifest(is);
                }
            }
        
        
            return manifest.getMainAttributes().getValue("build-version");
        } catch (IOException e) {
            throw new RuntimeException("Error obtaining cda version", e);
        }
    }

    private void getOpenApiOptions(JavalinConfig config, String appContext) {
        config.registerPlugin(new OpenApiPlugin(openapi -> {
            openapi.prettyOutputEnabled = true;
            openapi.documentationPath = "/swagger-docs";
            openapi.withDefinitionConfiguration((v,builder) -> {
                CwmsDataApi.this.schemeProcessor.apply(config, builder);
                builder.info(info -> info.title(APPLICATION_TITLE).version(CwmsDataApi.VERSION));
                builder.server(server -> server.url(appContext));
            });
            openapi.definitionProcessor = json -> {
                final var objectMapper = this.app.unsafe.appDataManager.get(CwmsDataApiAttributes.OBJECT_MAPPER_KEY);
                var globalSecurity = json.get("security");
                schemeProcessor.establishCorrectAnonymous(globalSecurity, objectMapper, false);
                json.get("paths")
                    .forEachEntry((path, pathNode) -> {
                        pathNode.forEachEntry((method, methodNode) -> {
                            mutateResponseNode(methodNode.get("responses"));
                            schemeProcessor.establishCorrectAnonymous(methodNode.get("security"), objectMapper, true);
                        });
                    });


                return json.toPrettyString();
            };
        }));

        // TODO: 
        // This is being intentionally left in place and not done at this particular time.
        // While it *is* frustrating to not have these examples.
        // 1. The endpoints will still work
        // 2. They will be available on the prod URL until such time as we deploy these changes
        //   which will be after we get them in.
        // *************
        // **** Commented code is left for reference, may or may not be required. *****
        // *************
        // ops.path("/swagger-docs")
        //     .responseModifier((ctx,api) -> {
        //  
        //         api.getPaths().forEach((key,path) -> {
        //  
        //             setUserListTags(key, path);
        //         });
        //         Map<String, Class<? extends CwmsCsvDTO>> schemaToClass = new HashMap<>();
        //         try (ScanResult scanResult = new ClassGraph()
        //                 .acceptPackages("cwms.cda.data.dto")
        //                 .scan()) {
        //             List<Class<CwmsCsvDTO>> csvDtoClasses = 
        //                 scanResult.getClassesImplementing(CwmsCsvDTO.class.getName())
        //                         .loadClasses(CwmsCsvDTO.class);
        //             for (Class<? extends CwmsCsvDTO> clazz : csvDtoClasses) {
        //                 schemaToClass.put(clazz.getSimpleName(), clazz);
        //             }
        //         }
        //         api.getPaths().values().forEach(pathItem -> {
        //             for (Operation op : pathItem.readOperations()) {
        //                 if (op.getResponses() != null) {
        //                     for (ApiResponse resp : op.getResponses().values()) {
        //                         if (resp.getContent() != null && resp.getContent().containsKey(Formats.CSV)) {
        //                             MediaType csvMedia = resp.getContent().get(Formats.CSV);
        //                             if (csvMedia.getSchema() != null && csvMedia.getSchema().get$ref() != null) {
        //                                 String ref = csvMedia.getSchema().get$ref();
        //                                 String schemaName = ref.substring(ref.lastIndexOf('/') + 1);
        //                                 @SuppressWarnings("unchecked")
        //                                 Class<? extends CwmsCsvDTO<?>> dtoClass =
        //                                     (Class<? extends CwmsCsvDTO<?>>) schemaToClass.get(schemaName);

        //                                 if (dtoClass != null) {
        //                                     csvMedia.setExample(CsvExampleGenerator.getExample(dtoClass));
        //                                 }
        //                             }
        //                         }
        //                     }
        //                 }
        //             }
        //         });
        //         return api;
        //     })
        // addEndpointExamples(ops);
        

    }

    /**
     * Hack from https://github.com/javalin/javalin-openapi/issues/49 until javalin-openapi improves the process
     * @param key
     * @param child
     * @return
     */
    private ObjectNode childNode(String key, ObjectNode child) {
        final var objectMapper = this.app.unsafe.appDataManager.get(CwmsDataApiAttributes.OBJECT_MAPPER_KEY);
        ObjectNode object = objectMapper.createObjectNode();
        object.set(key, child);
        return object;
    }

    private void mutateResponseNode(JsonNode node) {
        final var objectMapper = this.app.unsafe.appDataManager.get(CwmsDataApiAttributes.OBJECT_MAPPER_KEY);
        var mutableNode = (ObjectNode) node;
        var schemaNode = objectMapper.createObjectNode();
        schemaNode.put("$ref", "#/components/schemas/CdaError");
        var error500 = buildError("Server error", schemaNode);
        var error503 = buildError("Service unavailable", schemaNode);
        var error400 = buildError("Bad User input", schemaNode);
        var error401 = buildError("Not Authenticated", schemaNode);
        var error403 = buildError("Unauthorized", schemaNode);
        var error404 = buildError("Not Found", schemaNode);
        var error429 = buildError("Rate Limit", schemaNode);

        mutableNode.putIfAbsent("400", error400);
        mutableNode.putIfAbsent("401", error401);
        mutableNode.putIfAbsent("403", error403);
        mutableNode.putIfAbsent("404", error404);
        mutableNode.putIfAbsent("429", error429);
        mutableNode.putIfAbsent("500", error500);
        mutableNode.putIfAbsent("503", error503);
    }

    private ObjectNode buildError(String description, ObjectNode schemaNode) {
        var error = childNode("content", childNode("application/json", childNode("schema", schemaNode)));
        error.put("description", description);
        return error;
    }

    static void setUserListTags(String key, PathItem path) {
        if (key.startsWith("/user/list")) {
            path.readOperations().forEach(operation ->
                    operation.setTags(List.of(UserListController.TAG)));
        }
    }

    /**
     * Retrieve the specific office name.
     * @param contextPath applicatio context path
     * @return default office id for this instance.
     */
    public static String officeFromContext(String contextPath) {
        String office = contextPath.split("-")[0].replaceFirst("/","");
        if (office.isEmpty() || office.equalsIgnoreCase("cwms")) {
            office = "HQ";
        }
        return System.getProperty(DEFAULT_OFFICE_KEY, office).toUpperCase();
    }

    /**
     * Initialize data source from properties or environment
     * 
     * @return
     */
    public static DataSource buildDataSource()
    {
        var dsConfig = new HikariConfig();
        dsConfig.setJdbcUrl(ConfigVariables.getConfigString("CDA_JDBC_URL"));
        dsConfig.setUsername(ConfigVariables.getConfigString("CDA_JDBC_USERNAME"));
        dsConfig.setPassword(ConfigVariables.getConfigString("CDA_JDBC_PASSWORD"));
        // for local testing 10 or initial deployment is a reasonable balance of allowing some
        // parallelism without excess use of resources.
        // If you think you are having pool leak issues, set this value to 1.
        dsConfig.setMaximumPoolSize(ConfigVariables.getConfigInt("CDA_POOL_MAX_ACTIVE", 10));
        return new HikariDataSource(dsConfig);
    }

    /** 
     * Basic default session handler. Default currently uses in-memory handler.
     */
    public static SessionHandler builderDefaultSessionHandler() {
        var sessionManager = new SessionHandler();
        sessionManager.setSameSite(HttpCookie.SameSite.STRICT);
        sessionManager.setHttpOnly(true);
        sessionManager.setMaxInactiveInterval(900);
        var cache = new DefaultSessionCache(sessionManager);
        cache.setSessionDataStore(new NullSessionDataStore());
        sessionManager.setSessionCache(cache);
        return sessionManager;
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static class Builder {
        private int port = 7000;
        private String context = "/cwms-data";
        private File uiWar = null;
        private DataSource dataSource;

        private SessionHandler sessionManager = null;


        public Builder withPort(int port) {
            this.port = port;
            return this;
        }

        public Builder withContext(String context) {
            this.context = context;
            return this;
        }

        public Builder withUiWar(String uiWar) {
            this.uiWar = new File(uiWar);
            return this;
        }

        public Builder withUiWar(File uiWar) {
            this.uiWar = uiWar;
            return this;
        }

        public Builder withDataSource(DataSource dataSource) {
            this.dataSource = dataSource;
            return this;
        }

        public Builder withSessionManager(SessionHandler sessionManager) {
            this.sessionManager = sessionManager;
            return this;
        }

        public CwmsDataApi build()
        {
            return new CwmsDataApi(port, context, uiWar, dataSource, sessionManager);
        }
    }
}
