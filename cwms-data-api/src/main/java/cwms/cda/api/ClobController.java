package cwms.cda.api;

import static com.codahale.metrics.MetricRegistry.name;
import static cwms.cda.api.Controllers.CLOB_ID;
import static cwms.cda.api.Controllers.CREATE;
import static cwms.cda.api.Controllers.CURSOR;
import static cwms.cda.api.Controllers.DELETE;
import static cwms.cda.api.Controllers.DOWNLOAD;
import static cwms.cda.api.Controllers.FAIL_IF_EXISTS;
import static cwms.cda.api.Controllers.GET_ALL;
import static cwms.cda.api.Controllers.GET_ONE;
import static cwms.cda.api.Controllers.IGNORE_NULLS;
import static cwms.cda.api.Controllers.INCLUDE_VALUES;
import static cwms.cda.api.Controllers.LIKE;
import static cwms.cda.api.Controllers.OFFICE;
import static cwms.cda.api.Controllers.PAGE;
import static cwms.cda.api.Controllers.PAGE_SIZE;
import static cwms.cda.api.Controllers.RESULTS;
import static cwms.cda.api.Controllers.SIZE;
import static cwms.cda.api.Controllers.STATUS_200;
import static cwms.cda.api.Controllers.UPDATE;
import static cwms.cda.api.Controllers.queryParamAsClass;
import static cwms.cda.api.Controllers.requiredParam;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.Timer;
import com.google.common.flogger.FluentLogger;
import cwms.cda.api.errors.CdaError;
import cwms.cda.data.dao.ClobDao;
import cwms.cda.data.dao.JooqDao;
import cwms.cda.data.dao.StreamConsumer;
import cwms.cda.data.dto.Clob;
import cwms.cda.data.dto.Clobs;
import cwms.cda.data.dto.CwmsDTOPaginated;
import cwms.cda.formatters.ContentType;
import cwms.cda.formatters.Formats;
import cwms.cda.openapi.OpenApiSchemeProcessor;
import io.javalin.apibuilder.CrudHandler;
import io.javalin.http.Header;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.http.HttpResponseException;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiRequestBody;
import io.javalin.openapi.OpenApiResponse;
import io.javalin.openapi.OpenApiSecurity;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import jakarta.servlet.http.HttpServletResponse;
import org.jetbrains.annotations.NotNull;
import org.jooq.DSLContext;


public class ClobController implements CrudHandler {
    private static final FluentLogger logger = FluentLogger.forEnclosingClass();
    private static final int DEFAULT_PAGE_SIZE = 20;
    public static final String TAG = "Clob";
    public static final String TEXT_PLAIN = "text/plain";
    private final MetricRegistry metrics;
    private final Histogram requestResultSize;



    public ClobController(MetricRegistry metrics) {
        this.metrics = metrics;
        String className = ClobController.class.getName();
        requestResultSize = this.metrics.histogram((name(className, RESULTS, SIZE)));
    }

    private Timer.Context markAndTime(String subject) {
        return Controllers.markAndTime(metrics, getClass().getName(), subject);
    }

    protected DSLContext getDslContext(Context ctx) {
        return JooqDao.getDslContext(ctx);
    }

    @OpenApi(
        queryParams = {
            @OpenApiParam(name = OFFICE,
                description = "Specifies the owning office. If this field is not "
                        + "specified, matching information from all offices shall be "
                        + "returned."),
            @OpenApiParam(name = PAGE,
                description = "This end point can return a lot of data, this "
                        + "identifies where in the request you are. This is an opaque"
                        + " value, and can be obtained from the 'next-page' value in "
                        + "the response."),
            @OpenApiParam(name = CURSOR, deprecated = true,
                    description = "This end point can return a lot of data, this "
                            + "identifies where in the request you are. This is an opaque"
                            + " value, and can be obtained from the 'next-page' value in "
                            + "the response. Deprecated, use " + PAGE + " instead."),
            @OpenApiParam(name = PAGE_SIZE,
                type = Integer.class,
                description = "How many entries per page returned. Default "
                        + DEFAULT_PAGE_SIZE + "."),
            @OpenApiParam(name = INCLUDE_VALUES,
                type = Boolean.class,
                description = "Do you want the value associated with this particular "
                        + "clob (default: false)"),
            @OpenApiParam(name = LIKE,
                description = "Posix <a href=\"regexp.html\">regular expression</a> "
                        + "matching against the id")
        },
        responses = {@OpenApiResponse(status = STATUS_200,
            description = "A list of clobs.",
            content = {
                @OpenApiContent(type = Formats.JSONV2, from = Clobs.class),
                @OpenApiContent(type = Formats.XMLV2, from = Clobs.class)
            })
        },
        security = @OpenApiSecurity(name = OpenApiSchemeProcessor.ANONYMOUS_ALLOWED),
        tags = {TAG},
        path = "/clobs"
    )
    @Override
    public void getAll(@NotNull Context ctx) {

        try (final Timer.Context ignored = markAndTime(GET_ALL)) {
            DSLContext dsl = getDslContext(ctx);
            String office = ctx.queryParam(OFFICE);

            String formatHeader = ctx.header(Header.ACCEPT);
            ContentType contentType = Formats.parseHeader(formatHeader, Clobs.class);

            String cursor = queryParamAsClass(ctx, new String[]{PAGE, CURSOR},
                    String.class, "", metrics, name(ClobController.class.getName(), GET_ALL));

            if (!CwmsDTOPaginated.CURSOR_CHECK.invoke(cursor)) {
                ctx.json(new CdaError("cursor or page passed in but failed validation"))
                        .status(HttpStatus.BAD_REQUEST);
                return;
            }

            int pageSize = queryParamAsClass(ctx, new String[]{PAGE_SIZE}, Integer.class, DEFAULT_PAGE_SIZE, metrics,
                    name(ClobController.class.getName(), GET_ALL));

            boolean includeValues = queryParamAsClass(ctx, new String[]{INCLUDE_VALUES},
                    Boolean.class, false, metrics,
                    name(ClobController.class.getName(), GET_ALL));
            String like = ctx.queryParamAsClass(LIKE, String.class).getOrDefault(".*");

            ClobDao dao = new ClobDao(dsl);
            Clobs clobs = dao.getClobs(cursor, pageSize, office, includeValues, like);
            String result = Formats.format(contentType, clobs);

            ctx.contentType(contentType.toString());
            ctx.status(HttpServletResponse.SC_OK);
            requestResultSize.update(result.length());

            byte[] bytes = result.getBytes();
            ctx.header(Header.CONTENT_LENGTH, String.valueOf(bytes.length));
            ctx.outputStream().write(bytes);
        } catch (IOException e) {
            CdaError re = new CdaError("Failed to process request to retrieve ");
            logger.atSevere().withCause(e).log("Failed to process request to retrieve Basin");
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }


    @OpenApi(
            description = "Get a single clob.  "
                + "If the accept header is set to " + TEXT_PLAIN + ", the raw value is returned as the response body. "
                + "Responses to " + TEXT_PLAIN + " requests are streamed and support the Range header.  "
                + "When the accept header is set to " + Formats.JSONV2 + " the clob will be returned as a serialized Clob "
                + "object with fields for office-id, id, description and value. "
                + "For more information about accept header usage, <a href=\"legacy-format/\">see this page.</a>",
            pathParams = {
                    @OpenApiParam(name = CLOB_ID, description = "If the _query_ parameter is provided this _path_ parameter "
                            + "is ignored and the value of the query parameter is used.   "
                            + "Note: the query parameter is necessary for id's that contain '/' or other special "
                            + "characters. This is due to limitations in path pattern matching. "
                            + "We will likely add support for encoding the ID in the path in the future. For now use the id field for those IDs. "
                            + "Client libraries should detect slashes and choose the appropriate field. \"ignored\" is suggested for the path endpoint."),
            },
            queryParams = {
                @OpenApiParam(name = OFFICE, description = "Specifies the owning office."),
                @OpenApiParam(name = CLOB_ID, description = "If this _query_ parameter is provided the id _path_ parameter "
                    + "is ignored and the value of the query parameter is used.   "
                    + "Note: this query parameter is necessary for id's that contain '/' or other special "
                    + "characters. This is due to limitations in path pattern matching. "
                    + "We will likely add support for encoding the ID in the path in the future. For now use the id field for those IDs. "
                    + "Client libraries should detect slashes and choose the appropriate field. \"ignored\" is suggested for the path endpoint."),
                @OpenApiParam(name = DOWNLOAD, type = Boolean.class,
                    description = "For raw text responses, return the original file as an attachment. Default: false."),
            },
            responses = {@OpenApiResponse(status = STATUS_200,
                    description = "Returns requested clob.",
                    content = {
                        @OpenApiContent(type = Formats.JSONV2, from = Clob.class),
                        @OpenApiContent(type = TEXT_PLAIN),
                    })
            },
            tags = {TAG},
            path = "/clobs/{" + CLOB_ID + "}" 
    )
    @Override
    public void getOne(@NotNull Context ctx, @NotNull String clobId) {

        try (final Timer.Context ignored = markAndTime(GET_ONE)) {

            String idQueryParam = ctx.queryParam(CLOB_ID);
            if (idQueryParam != null) {
                clobId = idQueryParam;
            }
            String formatHeader = ctx.header(Header.ACCEPT);

            DSLContext dsl = getDslContext(ctx);
            ClobDao dao = new ClobDao(dsl);
            String office = ctx.queryParam(OFFICE);

            if (TEXT_PLAIN.equals(formatHeader)) {
                // useful cmd:  curl -X 'GET' 'http://localhost:7000/cwms-data/clobs/encoded?office=SPK&id=%2FTIME%20SERIES%20TEXT%2F6261044'
                // -H 'accept: text/plain' --header "Range: bytes=20000-40000"

                StreamConsumer consumer = (is, isPosition, mediaType, totalLength) -> {
                        requestResultSize.update(totalLength);
                        RangeRequestUtil.seekableStream(ctx, is, isPosition, mediaType, totalLength);
                };

                dao.getClob(clobId, office, consumer);

            } else {
                Optional<Clob> optAc = dao.getByUniqueName(clobId, office);

                if (optAc.isPresent()) {
                    ContentType contentType = Formats.parseHeader(formatHeader, Clob.class);

                    Clob clob = optAc.get();
                    String result = Formats.format(contentType, clob);

                    ctx.contentType(contentType.toString());
                    ctx.status(HttpServletResponse.SC_OK);

                    requestResultSize.update(result.length());

                    byte[] bytes = result.getBytes();
                    ctx.header(Header.CONTENT_LENGTH, String.valueOf(bytes.length));
                    ctx.outputStream().write(bytes);
                } else {
                    ctx.status(HttpServletResponse.SC_NOT_FOUND).json(new CdaError("Unable to find "
                            + "clob based on given parameters"));
                }
            }
        } catch (IOException e) {
            CdaError re = new CdaError("Failed to process request to retrieve clob");
            logger.atSevere().withCause(e).log("Failed to process request to retrieve clob");
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }

    @OpenApi(
        description = "Create new Clob",
        requestBody = @OpenApiRequestBody(
            content = {
                @OpenApiContent(from = Clob.class, type = Formats.JSONV2),
                @OpenApiContent(from = Clob.class, type = Formats.XMLV2)
            },
            required = true),
            queryParams = {
                @OpenApiParam(name = FAIL_IF_EXISTS, type = Boolean.class,
                    description = "Create will fail if provided ID already exists. Default: true")
            },
        methods = HttpMethod.POST,
        tags = {TAG},
        path = "/clobs"
    )
    @Override
    public void create(@NotNull Context ctx) {
        try (final Timer.Context ignored = markAndTime(CREATE)) {
            DSLContext dsl = getDslContext(ctx);
            String formatHeader = ctx.contentType();
            boolean failIfExists = ctx.queryParamAsClass(FAIL_IF_EXISTS, Boolean.class).getOrDefault(true);
            ContentType contentType = Formats.parseHeader(formatHeader, Clob.class);
            Clob clob = Formats.parseContent(contentType, ctx.bodyInputStream(), Clob.class);
            ClobDao dao = new ClobDao(dsl);
            dao.create(clob, failIfExists);
            ctx.status(HttpStatus.CREATED);
        }
    }

    @OpenApi(
        pathParams = {
            @OpenApiParam(name = CLOB_ID, required = true,
                description = "Specifies the id of the clob to be updated"),
        },
        queryParams = {
            @OpenApiParam(name = IGNORE_NULLS, type = Boolean.class,
                description = "If true, null and empty fields in the provided clob "
                        + "will be ignored and the existing value of those fields "
                        + "left in place. Default: true"),
            @OpenApiParam(name = CLOB_ID, description = "If this _query_ parameter is provided the id _path_ parameter "
                + "is ignored and the value of the query parameter is used.   "
                    + "Note: this query parameter is necessary for id's that contain '/' or other special "
                    + "characters. This is due to limitations in path pattern matching. "
                    + "We will likely add support for encoding the ID in the path in the future. For now use the id field for those IDs. "
                    + "Client libraries should detect slashes and choose the appropriate field. \"ignored\" is suggested for the path endpoint."),
        },
        requestBody = @OpenApiRequestBody(
            content = {
                @OpenApiContent(from = Clob.class, type = Formats.JSONV2),
                @OpenApiContent(from = Clob.class, type = Formats.XMLV2)
            },
            required = true),
        description = "Update clob",
        methods = HttpMethod.PATCH,
        tags = {TAG},
        path = "/clobs/{" + CLOB_ID + "}"
    )
    @Override
    public void update(@NotNull Context ctx, @NotNull String clobId) {

        boolean ignoreNulls = ctx.queryParamAsClass(IGNORE_NULLS, Boolean.class).getOrDefault(true);

        try (final Timer.Context ignored = markAndTime(UPDATE)) {
            String idQueryParam = ctx.queryParam(CLOB_ID);
            if (idQueryParam != null) {
                clobId = idQueryParam;
            }
            DSLContext dsl = getDslContext(ctx);

            String formatHeader = ctx.contentType();
            ClobDao dao = new ClobDao(dsl);
            ContentType contentType = Formats.parseHeader(formatHeader, Clob.class);
            Clob clob = Formats.parseContent(contentType, ctx.bodyInputStream(), Clob.class);

            if (clob.getOfficeId() == null) {
                throw new HttpResponseException(HttpStatus.BAD_REQUEST.getCode(),
                        "An office is required in the request body when updating a clob");
            }

            clob = fillOutClob(clob, clobId);

            if (!Objects.equals(clob.getId(), clobId)) {
                throw new HttpResponseException(HttpStatus.BAD_REQUEST.getCode(),
                        "Clob id in body does not match id in path");
            }

            dao.update(clob, ignoreNulls);
        }
    }

    /**
     * Fills out the clob with the id and office if they are not already set.
     * @param clob The clob to fill out
     * @param reqId The id to set if the clob id is null
     * @return The clob with the id and office set
     */
    private Clob fillOutClob(Clob clob, String reqId) {
        Clob retval = clob;

        if (clob != null && (clob.getId() == null || clob.getOfficeId() == null)) {
            String id = clob.getId();
            if (id == null) {
                id = reqId;
            }

            retval = new Clob(id, clob.getOfficeId(), clob.getDescription(), clob.getValue());
        }

        return retval;
    }

    @OpenApi(
        pathParams = {
            @OpenApiParam(name = CLOB_ID, required = true,
                description = "Specifies the id of the clob to be deleted"),
        },
        queryParams = {
            @OpenApiParam(name = OFFICE, required = true,
                description = "Specifies the office of the clob."),
            @OpenApiParam(name = CLOB_ID, description = "If this _query_ parameter is provided the id _path_ parameter "
                + "is ignored and the value of the query parameter is used.   "
                    + "Note: this query parameter is necessary for id's that contain '/' or other special "
                    + "characters. This is due to limitations in path pattern matching. "
                    + "We will likely add support for encoding the ID in the path in the future. For now use the id field for those IDs. "
                    + "Client libraries should detect slashes and choose the appropriate field. \"ignored\" is suggested for the path endpoint."),
        },
        description = "Delete clob",
        methods = HttpMethod.DELETE,
        tags = {TAG},
        path = "/clobs/{" + CLOB_ID + "}"
    )
    @Override
    public void delete(@NotNull Context ctx, @NotNull String clobId) {
        String office = requiredParam(ctx, OFFICE);

        try (final Timer.Context ignored = markAndTime(DELETE)) {
            String idQueryParam = ctx.queryParam(CLOB_ID);
            if (idQueryParam != null) {
                clobId = idQueryParam;
            }
            DSLContext dsl = getDslContext(ctx);
            ClobDao dao = new ClobDao(dsl);
            dao.delete(office, clobId);
        }
    }

}
