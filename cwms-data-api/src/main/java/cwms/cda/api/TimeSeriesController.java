package cwms.cda.api;

import static com.codahale.metrics.MetricRegistry.name;
import static cwms.cda.CwmsDataApi.CWMS_USERS_ROLE;
import static cwms.cda.api.Controllers.*;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.Timer;
import com.google.common.flogger.FluentLogger;
import cwms.cda.CwmsDataApi;
import cwms.cda.CwmsDataApiAttributes;
import cwms.cda.api.enums.UnitSystem;
import cwms.cda.api.errors.CdaError;
import cwms.cda.api.errors.ExceptionTraceSupport;
import cwms.cda.api.errors.InvalidItemException;
import cwms.cda.api.errors.NotFoundException;
import cwms.cda.data.dao.AuthDao;
import cwms.cda.data.dao.DuplicateDateTimeResolution;
import cwms.cda.data.dao.JooqDao;
import cwms.cda.data.dao.StoreRule;
import cwms.cda.data.dao.TimeSeriesDao;
import cwms.cda.data.dao.TimeSeriesDaoImpl;
import cwms.cda.data.dao.TimeSeriesDeleteOptions;
import cwms.cda.data.dao.TimeSeriesRequestParameters;
import cwms.cda.data.dao.TimeSeriesVerticalDatumConverter;
import cwms.cda.data.dao.VerticalDatum;
import cwms.cda.data.dto.TimeSeries;
import cwms.cda.formatters.ContentType;
import cwms.cda.formatters.DateFormatResolver;
import cwms.cda.formatters.DateFormat;
import cwms.cda.formatters.csv.CsvConfiguration;
import cwms.cda.data.dto.csv.TimeSeriesCsv;
import cwms.cda.formatters.Formats;
import cwms.cda.helpers.DateUtils;
import cwms.cda.openapi.OpenApiSchemeProcessor;
import cwms.cda.security.CdaAccessManager;
import cwms.cda.security.CwmsAuthException;
import cwms.cda.security.Role;
import io.javalin.apibuilder.CrudHandler;
import io.javalin.http.Header;
import io.javalin.validation.Validator;
import io.javalin.http.Context;
import io.javalin.http.HandlerType;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiRequestBody;
import io.javalin.openapi.OpenApiResponse;
import io.javalin.openapi.OpenApiSecurity;

import usace.cwms.db.jooq.codegen.tables.AV_CWMS_TS_ID;
import usace.cwms.db.jooq.codegen.tables.AV_TS_GRP_ASSGN;

import java.io.IOException;
import java.io.StringWriter;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.commons.io.IOUtils;
import org.apache.http.HttpStatus;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.client.utils.URLEncodedUtils;
import org.jetbrains.annotations.NotNull;
import org.jooq.DSLContext;
import org.jooq.exception.DataAccessException;

public class TimeSeriesController implements CrudHandler {
    private static final FluentLogger logger = FluentLogger.forEnclosingClass();
    public static final String TAG = "TimeSeries";
    public static final String DUPLICATE_DATE_TIME_RESOLUTION_DESC = "How to resolve multiple values in the request "
            + "that resolve to the same storage date-time. Values are stored at minute precision, so "
            + "records whose date-times fall within the same minute are treated as duplicates. "
            + "Resolved before store-rule is applied.\n"
            + "<table  border=\"1\" summary=\"\">\n"
            + "<tr><td>error</td><td>Default. Reject the request with a 400 if any minute has more "
            + "than one value. Nothing is stored.</td></tr>\n"
            + "<tr><td>first</td><td>Store the first value (and its quality) supplied for each minute."
            + "</td></tr>\n"
            + "<tr><td>last</td><td>Store the last value (and its quality) supplied for each minute."
            + "</td></tr>\n"
            + "<tr><td>average</td><td>Store the mean of the non-missing values for each minute. The "
            + "quality is the most common quality among the averaged values; if there is a tie, the "
            + "value is stored as unscreened (0), or as missing (5) if all values are missing.</td></tr>\n"
            + "</table>";
    public static final String STORE_RULE_DESC = "The business rule to use "
            + "when merging the incoming with existing data\n"
            + "<table  border=\"1\" summary=\"\">\n"
            + "<tr><td colspan=2>Store Rules</td></tr>\n"
            + "<tr>\n"
            + "    <td>Delete Insert</td>\n"
            + "    <td>All existing data in the time window will be deleted and "
            + "then replaced with the new dataset.</td>\n"
            + "</tr>\n"
            + "<tr>\n"
            + "    <td>Replace All</td>\n"
            + "    <td>\n"
            + "        <ul>\n"
            + "            <li>When the new dataset's date/time exactly matches the date/time of "
            + "an existing data value, the new data value will replace the existing data.</li>\n"
            + "        <li>When the new dataset's data/time does not match an existing data/time "
            + "(i.e., a new data/time - data value pair) then an insert to the database "
            + "will occur.</li>\n"
            + "            <li>When there's an existing \"data/time - data value pair\" without "
            + "a corresponding date/time value pair, no change will happen to the existing "
            + "date/time value pair.</li>\n"
            + "        </ul>\n"
            + "    </td>\n"
            + "</tr>\n"
            + "<tr>\n"
            + "    <td>Replace With Non Missing</td>\n"
            + "    <td>\n"
            + "        <ul>\n"
            + "            <li>New data is always inserted, i.e., an existing date/time-value "
            + "pair does not already exist for the record.</li>\n"
            + "            <li>If date/time-value pair does exist, then only non-missing value "
            + "will replace the existing data value*.</li>\n"
            + "        </ul>\n"
            + "    </td>\n"
            + "<tr>\n"
            + "    <td>Replace Missing Values Only</td>\n"
            + "    <td>\n"
            + "        <ul>\n"
            + "            <li>New data is always inserted, i.e., an existing date/time-value "
            + "pair does not already exist for the record.</li>\n"
            + "            <li>If date/time-value pair does exist, then only replace an existing "
            + "data/time-value pair whose missing flag was set.</li>\n"
            + "        </ul>\n"
            + "    </td>\n"
            + "<tr>\n"
            + "    <td>Do Not Replace</td>\n"
            + "    <td>\n"
            + "        Only inserts new data values if an existing date/time-value pair does not "
            + "already exist.\n"
            + "        Note: an existing date/time-value pair whose missing value quality bit is "
            + "set will NOT be overwritten.\n"
            + "    </td>\n"
            + "</tr>\n"
            + "</table>";

    private final MetricRegistry metrics;

    private final Histogram requestResultSize;
    static final int DEFAULT_PAGE_SIZE = 500;

    private static final boolean USE_DMZ_LIST = Boolean.parseBoolean(System.getenv("TS_USE_DMZ_INCLUDE"));


    public TimeSeriesController(MetricRegistry metrics) {
        this.metrics = metrics;
        String className = this.getClass().getName();
        requestResultSize = this.metrics.histogram((name(className, RESULTS, SIZE)));
    }


    private Timer.Context markAndTime(String subject) {
        return Controllers.markAndTime(metrics, getClass().getName(), subject);
    }

    @OpenApi(
            description = "Used to create and save time-series data. Data to be stored must have "
                    + "time stamps in UTC represented as epoch milliseconds. If data entry date is included in the "
                    + "request, it will be dropped. ",
            requestBody = @OpenApiRequestBody(
                    content = {
                        @OpenApiContent(from = TimeSeries.class, type = Formats.JSONV2),
                        @OpenApiContent(from = TimeSeries.class, type = Formats.XMLV2)
                    },
                    required = true
            ),
            queryParams = {
                @OpenApiParam(name = CREATE_AS_LRTS,  type = Boolean.class, description = "Flag indicating if "
                        + "timeseries should be created as Local Regular Time Series. "
                        + "'True' or 'False', default is 'False'"),
                @OpenApiParam(name = STORE_RULE, type = StoreRule.class,  description = STORE_RULE_DESC),
                @OpenApiParam(name = DUPLICATE_DATE_TIME_RESOLUTION, type = String.class,
                        description = DUPLICATE_DATE_TIME_RESOLUTION_DESC),
                @OpenApiParam(name = OVERRIDE_PROTECTION,  type = Boolean.class, description = "A flag "
                        + "to ignore the protected data quality when storing data. 'True' or 'False'"
                        + ", default is " + TimeSeriesDaoImpl.OVERRIDE_PROTECTION),
                @OpenApiParam(name = DATUM, type = VerticalDatum.class, description = "If the provided "
                        + "time-series includes an explicit vertical-datum-info attribute "
                        + "then it is assumed that the data is in the datum specified by the vertical-datum-info. "
                        + "If the input timeseries does not include vertical-datum-info and "
                        + "this parameter is not provided it is assumed that the data is in the as-stored "
                        + "datum and no conversion is necessary.  "
                        + "If the input timeseries does not include vertical-datum-info and "
                        + "this parameter is provided it is assumed that the data is in the Datum named by the argument "
                        + "and should be converted to the as-stored datum before being saved.")
            },
            headers = {@OpenApiParam (name = CwmsDataApi.IS_NEW_LRTS, description = CwmsDataApi.LRTS_DESCRIPTION)},
            methods = {HttpMethod.POST},
            path = "/timeseries",
            tags = TAG
    )
    @Override
    public void create(@NotNull Context ctx) {
        boolean createAsLrts = ctx.queryParamAsClass(CREATE_AS_LRTS, Boolean.class)
                .getOrDefault(false);
        StoreRule storeRule = ctx.queryParamAsClass(STORE_RULE, StoreRule.class)
                .getOrDefault(StoreRule.REPLACE_ALL);
        boolean overrideProtection = ctx.queryParamAsClass(OVERRIDE_PROTECTION, Boolean.class)
                .getOrDefault(TimeSeriesDaoImpl.OVERRIDE_PROTECTION);
        DuplicateDateTimeResolution duplicateResolution = ctx
                .queryParamAsClass(DUPLICATE_DATE_TIME_RESOLUTION, DuplicateDateTimeResolution.class)
                .getOrDefault(DuplicateDateTimeResolution.ERROR);

        VerticalDatum vd = ctx.queryParamAsClass(DATUM, VerticalDatum.class)
                .getOrNull();

        try (final Timer.Context ignored = markAndTime(CREATE)) {
            DSLContext dsl = getDslContext(ctx);

            TimeSeriesDao dao = getTimeSeriesDao(dsl);
            TimeSeries timeSeries = deserializeTimeSeries(ctx);

            vd = TimeSeriesVerticalDatumConverter.getVerticalDatum(timeSeries).orElse(vd);

            dao.create(timeSeries, createAsLrts, storeRule, overrideProtection, vd, duplicateResolution);
            ctx.status(HttpServletResponse.SC_OK);
        } catch (DataAccessException | IOException ex) {
            CdaError re = ExceptionTraceSupport.buildError(ctx, "Internal Error", ex);
            logger.atSevere().withCause(ex).log("%s", re.toString());
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }

    protected DSLContext getDslContext(Context ctx) {
        String office = null;
        if (ctx.method() == HandlerType.GET
                && ctx.attribute(AuthDao.DATA_API_PRINCIPAL) != null) {
            office = ctx.queryParamAsClass(OFFICE, String.class)
                    .getOrDefault(ctx.appData(CwmsDataApiAttributes.OFFICE_ID_KEY));
        }
        return JooqDao.getDslContext(ctx, office);
    }

    @NotNull
    protected TimeSeriesDao getTimeSeriesDao(DSLContext dsl) {
        return new TimeSeriesDaoImpl(dsl, metrics);
    }

    @OpenApi(
        pathParams = {
            @OpenApiParam(name = TIMESERIES, required = true, description = "The timeseries-id of "
                    + "the timeseries values to be deleted. "),
        },
        queryParams = {
            @OpenApiParam(name = OFFICE, required = true, description = "Specifies the office of "
                    + "the timeseries to be deleted."),
            @OpenApiParam(name = BEGIN, required = true, description = "The start of the time "
                    + "window to delete. " + TIME_FORMAT_DESC),
            @OpenApiParam(name = END, required = true, description = "The end of the time "
                    + "window to delete. " + TIME_FORMAT_DESC),
            @OpenApiParam(name = TIMEZONE, description = "This field specifies a default timezone "
                    + "to be used if the format of the " + BEGIN + ", " + END + ", or "
                    + VERSION_DATE + " parameters do not include offset or time zone information. "
                    + "Defaults to UTC."),
            @OpenApiParam(name = VERSION_DATE, description = "The version date/time of the time "
                    + "series in the specified or default time zone. If NULL, the earliest or "
                    + "latest version date will be used depending on p_max_version."),
            @OpenApiParam(name = START_TIME_INCLUSIVE, type = Boolean.class, description = "A flag "
                    + "specifying whether any data at the start time should be deleted ('True') "
                    + "or only data <b><em>after</em></b> the start time ('False').  "
                    + "Default value is True"),
            @OpenApiParam(name = END_TIME_INCLUSIVE, type = Boolean.class, description = "A flag "
                    + "('True'/'False') specifying whether any data at the end time should be "
                    + "deleted ('True') or only data <b><em>before</em></b> the end time ('False'). "
                    + "Default value is False"),
            @OpenApiParam(name = MAX_VERSION, type = Boolean.class, description = "A flag "
                    + "('True'/'False') specifying whether to use the earliest ('False') or "
                    + "latest ('True') version date for each time if p_version_date is NULL.  "
                    + "Default is 'True'"),
            @OpenApiParam(name = OVERRIDE_PROTECTION, type = Boolean.class, description = "A flag "
                    + "('True'/'False') specifying whether to delete protected data. "
                    + "Default is False")
        },
        methods = {HttpMethod.DELETE},
        path = "/timeseries/{timeseries}",
        headers = {@OpenApiParam (name = CwmsDataApi.IS_NEW_LRTS, description = CwmsDataApi.LRTS_DESCRIPTION)},
        tags = TAG
    )
    @Override
    public void delete(@NotNull Context ctx, @NotNull String timeseries) {

        String office = requiredParam(ctx, OFFICE);

        try (final Timer.Context ignored = markAndTime(DELETE)) {
            DSLContext dsl = getDslContext(ctx);

            TimeSeriesDao dao = getTimeSeriesDao(dsl);

            Timestamp startTimeDate = Timestamp.from(requiredZdt(ctx, BEGIN).toInstant());
            Timestamp endTimeDate = Timestamp.from(requiredZdt(ctx, END).toInstant());

            Timestamp versionDate = null;
            ZonedDateTime versionZdt = queryParamAsZdt(ctx, VERSION_DATE);
            if (versionZdt != null) {
                versionDate = Timestamp.from(versionZdt.toInstant());
            }

            // FYI queryParamAsClass with Boolean.class returns a case-insensitive comparison to "true".
            boolean startTimeInclusive = ctx.queryParamAsClass(START_TIME_INCLUSIVE, Boolean.class)
                    .getOrDefault(true);
            boolean endTimeInclusive = ctx.queryParamAsClass(END_TIME_INCLUSIVE, Boolean.class)
                    .getOrDefault(false);
            boolean maxVersion = ctx.queryParamAsClass(MAX_VERSION, Boolean.class)
                    .getOrDefault(true);
            boolean opArg = ctx.queryParamAsClass(OVERRIDE_PROTECTION, Boolean.class)
                    .getOrDefault(false);

            TimeSeriesDaoImpl.OverrideProtection op;
            if (opArg) {
                op = TimeSeriesDaoImpl.OverrideProtection.True;
            } else {
                op = TimeSeriesDaoImpl.OverrideProtection.False;
            }

            TimeSeriesDeleteOptions options = new TimeSeriesDaoImpl.DeleteOptions.Builder()
                    .withStartTime(startTimeDate)
                    .withEndTime(endTimeDate)
                    .withVersionDate(versionDate)
                    .withStartTimeInclusive(startTimeInclusive)
                    .withEndTimeInclusive(endTimeInclusive)
                    .withMaxVersion(maxVersion)
                    .withOverrideProtection(op.toString())
                    .build();
            dao.delete(office, timeseries, options);
        }
    }

    @OpenApi(
            description = "<a href=\"https://cwms-data-api.readthedocs.io/latest/endpoints/timeSeries_endpoints/timeSeries.html\" "
                + "target=\"_blank\">Endpoint Documentation</a>"
                + "<a href=\"https://cwms-data-api.readthedocs.io/latest/parameters/timeSeries_params/allTSParameters.html\" "
                + "target=\"_blank\">Parameter Documentation</a>",
            queryParams = {
                @OpenApiParam(name = NAME, required = true, description = "Specifies the "
                        + "name of the time series whose data is to be included in the "
                        + "response. A case insensitive comparison is used to match names."),
                @OpenApiParam(name = OFFICE,  description = "Specifies the"
                        + " owning office of the time series(s) whose data is to be included "
                        + "in the response. "
                        + "Required for:" + Formats.JSONV2 + " and " + Formats.XMLV2 + ". "
                        + "For other formats, if this field is not specified, matching location "
                        + "level information from all offices shall be returned."),
                @OpenApiParam(name = UNIT, deprecated = true, description = "Specifies the "
                        + "unit or unit system of the response. Valid values for the unit "
                        + "field are: "
                        + "\n* `EN`  (default) Specifies English unit system.  "
                        + "Location level values will be in the default English units for "
                        + "their parameters."
                        + "\n* `SI`  Specifies the SI unit system.  "
                        + "Location level values will be in the default SI units for their "
                        + "parameters."
                        + "\n* `Other`  Any unit returned in the response to the units URI "
                        + "request that is appropriate for the requested parameters."),
                @OpenApiParam(name = UNITS,  description = "Specifies the "
                        + "units or unit system of the response. Valid values for the units "
                        + "field are: "
                        + "\n* `EN`  (default) Specifies English unit system.  "
                        + "Location level values will be in the default English units for "
                        + "their parameters."
                        + "\n* `SI`  Specifies the SI unit system.  "
                        + "Location level values will be in the default SI units for their "
                        + "parameters."
                        + "\n* `Other`  Any units returned in the response to the units URI "
                        + "request that is appropriate for the requested parameters."),
                @OpenApiParam(name = VERSION_DATE, description = "Specifies the version date of a "
                        + "time series trace to be selected. " + TIME_FORMAT_DESC
                        + "If field is empty, query will return a max aggregate for the timeseries. "
                        + "Only supported for:" + Formats.JSONV2 + " and " + Formats.XMLV2),
                @OpenApiParam(name = DATUM,  description = "Specifies the "
                        + "elevation datum of the response. This field affects only elevation"
                        + " location levels. Valid values for this field are:"
                        + "\n* `NAVD88`  The elevation values will in the specified or default units above "
                        + "the NAVD-88 datum."
                        + "\n* `NGVD29`  The elevation values will be in "
                        + "the specified or default units above the NGVD-29 datum.  "
                        + "This parameter is not supported for:" + Formats.JSONV2 + " or " + Formats.XMLV2),
                @OpenApiParam(name = BEGIN,  description = "Specifies the "
                        + "start of the time window for data to be included in the response. "
                        + "If this field is not specified, any required time window begins 24"
                        + " hours prior to the specified or default end time. "
                        + TIME_FORMAT_DESC),
                @OpenApiParam(name = END,  description = "Specifies the "
                        + "end of the time window for data to be included in the response. If"
                        + " this field is not specified, any required time window ends at the"
                        + " current time. "
                        + TIME_FORMAT_DESC),
                @OpenApiParam(name = TIMEZONE,  description = "Specifies "
                        + "the time zone of the values of the begin and end fields (unless "
                        + "otherwise specified).  "
                        + "For " + Formats.JSONV2 + " and " + Formats.XMLV2
                        + " the results are returned in UTC.  For other formats this parameter "
                        + "affects the time zone of times in the "
                        + "response. If this field is not specified, the default time zone "
                        + "of UTC shall be used.\r\nIgnored if begin was specified with "
                        + "offset and timezone."),
                @OpenApiParam(name = Controllers.TRIM, type = Boolean.class, description = "Specifies "
                        + "whether to trim missing values from the beginning and end of the "
                        + "retrieved values. When true and values are returned, the response "
                        + BEGIN + " and " + END + " fields reflect the returned data window. "
                        + "Only supported for:" + Formats.JSONV2 + " and " + Formats.XMLV2 + ". "
                        + "Default is true."),
                @OpenApiParam(name = FORMAT,  description = "Specifies the"
                        + " encoding format of the response. Valid values for the format "
                        + "field for this URI are:"
                        + "\n* `tab`"
                        + "\n* `csv`"
                        + "\n* `xml`"
                        + "\n* `wml2` (only if name field is specified)"
                        + "\n* `json` (default)"
                        + "\n\nSee <a href=\"legacy-format/\">this page</a> for more "
                        + "information about accept header usage."),
                @OpenApiParam(name = INCLUDE_ENTRY_DATE, type = Boolean.class, description = "Specifies "
                    + "whether to include the data entry date of each value in the response. Including the data entry "
                    + "date will increase the size of the array containing each data value from three to four, "
                    + "changing the format of the response. Default is false."),
                @OpenApiParam(name = PAGE, description = "This end point can return large amounts "
                        + "of data as a series of pages. This parameter is used to describes the "
                        + "current location in the response stream.  This is an opaque "
                        + "value, and can be obtained from the 'next-page' value in the response."),
                @OpenApiParam(name = CURSOR, deprecated = true,
                        description = "This end point can return a lot of data, this "
                        + "identifies where in the request you are. This is an opaque"
                        + " value, and can be obtained from the 'next-page' value in "
                        + "the response. Deprecated, use " + PAGE + " instead."),
                 @OpenApiParam(name = PAGE_SIZE, type = Integer.class,
                        description = "How many entries per page returned. "
                        + "For JSON/XML paging, this controls page size. "
                        + "For CSV, this controls the internal fetch batch size used while streaming a single response. "
                        + "CSV clients do not request subsequent pages. "
                        + "Default " + DEFAULT_PAGE_SIZE +". Use 0 to return an empty values array, "
                                + "or -1 to return the entire window in one response without a next-page cursor. "
                                + "Values less than -1 are invalid."),
                @OpenApiParam(name = INCLUDE_METADATA_AS_CSV_COMMENTS, type = Boolean.class,
                        description = "When true, include dataset metadata as csv header comments "
                        + "prepended with # (default is false)."),
                @OpenApiParam(name = INCLUDE_OPTIONAL_CSV_COLUMNS, type = Boolean.class,
                        description = "When true, include optional columns (quality-code, data-entry-date) "
                        + "in the CSV response (default is false)."),
                @OpenApiParam(name = DATE_FORMAT,
                        description = "Specifies the format of any dates in the response. "
                        + "Default is ISO8601-Instant. Other possibilities are epoch-millis, ISO8601-Offset, "
                        + "ISO8601-Local, date-only, and custom."),
                @OpenApiParam(name = DATE_FORMAT_PATTERN,
                        description = "When date-format is set to 'custom', this parameter specifies the date format pattern.")
            },
            responses = {
                @OpenApiResponse(status = STATUS_200,
                    description = "A list of elements of the data set you've selected.",
                    content = {
                        @OpenApiContent(from = TimeSeries.class, type = Formats.JSONV2),
                        @OpenApiContent(from = TimeSeries.class, type = Formats.XMLV2),
                        @OpenApiContent(from = TimeSeries.class, type = Formats.XML),
                        @OpenApiContent(from = TimeSeries.class, type = Formats.JSON),
                        @OpenApiContent(from = TimeSeriesCsv.class, type= Formats.CSV),
                        @OpenApiContent(from = TimeSeries.class, type = ""),}),
                @OpenApiResponse(status = STATUS_400, description = "Invalid parameter combination"),
                @OpenApiResponse(status = STATUS_404, description = "The provided combination of "
                        + "parameters did not find a timeseries."),
                @OpenApiResponse(status = STATUS_501, description = "Requested format is not "
                        + "implemented")
            },
            methods = {HttpMethod.GET},
            security = @OpenApiSecurity(name = OpenApiSchemeProcessor.ANONYMOUS_ALLOWED),
            headers = {@OpenApiParam (name = CwmsDataApi.IS_NEW_LRTS, description = CwmsDataApi.LRTS_DESCRIPTION)},
            path = "/timeseries",
            tags = TAG
    )
    @Override
    public void getAll(@NotNull Context ctx) {

        try (final Timer.Context ignored = markAndTime(GET_ALL)) {
            DSLContext dsl = getDslContext(ctx);

            TimeSeriesDao dao = getTimeSeriesDao(dsl);
            String format = ctx.queryParamAsClass(FORMAT, String.class).getOrDefault("");
            String names = requiredParam(ctx, NAME);
            //try 'unit' if 'units' is not provided as that was the original parameter name
            String units = ctx.queryParamAsClass(UNITS, String.class)
                    .getOrDefault(ctx.queryParamAsClass(UNIT, String.class)
                            .getOrDefault(UnitSystem.EN.getValue()));
            String datum = ctx.queryParam(DATUM);
            String begin = ctx.queryParam(BEGIN);
            String end = ctx.queryParam(END);
            String timezone = ctx.queryParamAsClass(TIMEZONE, String.class)
                    .getOrDefault("UTC");
            Validator<Boolean> trim = ctx.queryParamAsClass(Controllers.TRIM, Boolean.class);

            ZonedDateTime versionDate = queryParamAsZdt(ctx, VERSION_DATE);

            boolean includeEntryDate = ctx.queryParamAsClass(INCLUDE_ENTRY_DATE, Boolean.class)
                    .getOrDefault(false);

            // The following parameters are only used for jsonv2 and xmlv2
            String cursor = queryParamAsClass(ctx, new String[]{PAGE, CURSOR},
                    String.class, "", metrics, name(TimeSeriesController.class.getName(),
                            GET_ALL));

            final int pageSize = Controllers.validateTimeSeriesPageSize(queryParamAsClass(ctx,
                    new String[]{PAGE_SIZE},
                    Integer.class, DEFAULT_PAGE_SIZE, metrics,
                    name(TimeSeriesController.class.getName(), GET_ALL)));

            boolean includeMetadata = ctx.queryParamAsClass(INCLUDE_METADATA_AS_CSV_COMMENTS, Boolean.class)
                    .getOrDefault(false);
            boolean includeOptionalColumns = ctx.queryParamAsClass(INCLUDE_OPTIONAL_CSV_COLUMNS, Boolean.class)
                    .getOrDefault(false);
            String dateFormatParam = ctx.queryParam(DATE_FORMAT);
            String dateFormatPattern = ctx.queryParam(DATE_FORMAT_PATTERN);

            String acceptHeader = ctx.header(Header.ACCEPT);
            ContentType contentType = Formats.parseHeaderAndQueryParm(acceptHeader, format, TimeSeries.class);
            DateFormat dateFormat = DateFormatResolver.resolve(dateFormatParam, dateFormatPattern);
            CsvConfiguration csvConfig = new CsvConfiguration.Builder()
                    .withMetadataIncluded(includeMetadata)
                    .withOptionalColumnsIncluded(includeOptionalColumns)
                    .withDateFormat(dateFormat)
                    .build();

            String results;
            String version = contentType.getParameters().get(VERSION);

            ZoneId tz = ZoneId.of(timezone, ZoneId.SHORT_IDS);
            begin = begin != null ? begin : "PT-24H";

            ZonedDateTime beginZdt = DateUtils.parseUserDate(begin, timezone);
            ZonedDateTime endZdt = end != null
                    ? DateUtils.parseUserDate(end, timezone)
                    : ZonedDateTime.now(tz);
            checkAuth(ctx, names, ctx.queryParam(OFFICE));
            if (version != null && version.equals("2")) {

                String office = requiredParam(ctx, OFFICE);
                TimeSeriesRequestParameters requestParameters = new TimeSeriesRequestParameters.Builder()
                        .withNames(names)
                        .withOffice(office)
                        .withUnits(units)
                        .withBeginTime(beginZdt)
                        .withEndTime(endZdt)
                        .withVersionDate(versionDate)
                        .withShouldTrim(trim.getOrDefault(true))
                        .withIncludeEntryDate(includeEntryDate)
                        .build();

                // CSV: stream a single response; page-size is only internal batch size
                if (Formats.CSV.equals(contentType.getType())) {
                    streamCsv(ctx, csvConfig, pageSize, dao, requestParameters);
                    return;
                }

                // Execute DAO call with a timeout so we can return a clearer message instead of a generic 500
                int apiTimeoutMs = Integer.getInteger("cwms.cda.api.apiTimeoutMs", 45000);
                CompletableFuture<TimeSeries> daoFuture = CompletableFuture.supplyAsync(
                        () -> dao.getTimeseries(cursor, pageSize, requestParameters));
                TimeSeries ts;
                try {
                    ts = daoFuture.get(apiTimeoutMs, TimeUnit.MILLISECONDS);
                } catch (java.util.concurrent.TimeoutException ex) {
                    daoFuture.cancel(true);
                    cwms.cda.api.errors.CdaError re = new cwms.cda.api.errors.CdaError("Request is taking too long; try narrowing the date range.");
                    ctx.status(HttpServletResponse.SC_REQUEST_TIMEOUT);
                    ctx.json(re);
                    return;
                } catch (InterruptedException ex) {
                    daoFuture.cancel(true);
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(ex);
                } catch (java.util.concurrent.ExecutionException ex) {
                    throw unwrapExecutionException(ex);
                }

                if (datum != null) { //this will be null for non-elevation ts
                    // user has requested a specific vertical datum
                    VerticalDatum vd = VerticalDatum.valueOf(datum);  // the users request
                    ts = TimeSeriesVerticalDatumConverter.convertToVerticalDatum(ts, vd);
                }

                results = Formats.format(contentType, ts);

                ctx.status(HttpServletResponse.SC_OK);

                addLinkHeader(ctx, ts, contentType);

                ctx.contentType(contentType.toString());

                requestResultSize.update(results.length());

                byte[] bytes = results.getBytes();
                ctx.header(Header.CONTENT_LENGTH, String.valueOf(bytes.length));
                ctx.outputStream().write(bytes);
            } else {
                String office = ctx.queryParam(OFFICE);

                // CSV: stream a single response; page-size is only internal batch size
                if (Formats.CSV.equals(contentType.getType())) {
                    TimeSeriesRequestParameters requestParameters = new TimeSeriesRequestParameters.Builder()
                            .withNames(names)
                            .withOffice(office)
                            .withUnits(units)
                            .withBeginTime(beginZdt)
                            .withEndTime(endZdt)
                            .withShouldTrim(trim.getOrDefault(true))
                            .withIncludeEntryDate(includeEntryDate)
                            .withVersionDate(versionDate)
                            .build();
                    streamCsv(ctx, csvConfig, pageSize, dao, requestParameters);
                    return;
                }

                if (versionDate != null) {
                    throw new IllegalArgumentException(String.format("Version date is only supported for:%s and %s",
                            Formats.JSONV2, Formats.XMLV2));
                }

                if (trim.hasValue()) {
                    throw new IllegalArgumentException(String.format("Trim is only supported for:%s and %s",
                            Formats.JSONV2, Formats.XMLV2));
                }

                if (format == null || format.isEmpty()) {
                    format = "json";
                }

                results = dao.getTimeseries(format, names, office, units, datum, beginZdt, endZdt, tz);
                ctx.status(HttpServletResponse.SC_OK);

                requestResultSize.update(results.length());

                byte[] bytes = results.getBytes();
                ctx.header(Header.CONTENT_LENGTH, String.valueOf(bytes.length));
                ctx.outputStream().write(bytes);
            }

            addDeprecatedContentTypeWarning(ctx, contentType);
        } catch (NotFoundException e) {
            CdaError re = new CdaError("Not found.");
            logger.atSevere().withCause(e).log("%s", re.toString());
            ctx.status(HttpServletResponse.SC_NOT_FOUND);
            ctx.json(re);
        } catch (IllegalArgumentException ex) {
            CdaError re = new CdaError("Invalid arguments supplied");
            logger.atSevere().withCause(ex).log("%s", re.toString());
            ctx.status(HttpServletResponse.SC_BAD_REQUEST);
            ctx.json(re);
        } catch (IOException ex) {
            CdaError re = new CdaError("Failed to process request to retrieve time series");
            logger.atSevere().withCause(ex).log("Failed to process request to retrieve time series");
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }

    /**
     * Presumably a stop gap until formal authorization is in place. Compares provided time series id to DMZ include TS
     * Group and if the session is authorized to determine if the request should proceed.
     * @param ctx
     * @param dsl
     * @param names
     * @param office
     */
    public static void checkAuth(Context ctx, String names, String office)
    {
        if (!USE_DMZ_LIST)
        {
                return;
        }
        final var authEx = new CwmsAuthException("Required time series is not authorized for public release at this time.", HttpStatus.SC_UNAUTHORIZED);
        var p = CdaAccessManager.getApiPrincipal(ctx);
        if (p != null && p.getRoles().contains(new Role(CWMS_USERS_ROLE)))
        {
            logger.atInfo().log("access allowed, authenticated. %s", p.getName());
            return; // at this time there are no access restrictions on "CWMS Users"
        }
        final var TS_ID = AV_CWMS_TS_ID.AV_CWMS_TS_ID;
        final var TS_GROUP = AV_TS_GRP_ASSGN.AV_TS_GRP_ASSGN;
        var dsl = JooqDao.getDslContext(ctx, null);
        var countQuery =
                dsl.selectOne()
                .from(TS_GROUP)
                .where(
                        TS_GROUP.GROUP_ID.eq("DMZ Include List")
                        .and(TS_GROUP.TS_CODE.in(
                                dsl.select(TS_ID.TS_CODE)
                                .from(TS_ID)
                                // There are a few endpoints which may not required the office id
                                // with a time series id. in that case office will be null, possibly
                                // restricting data when it should not be. Unfortunately, as their may
                                // be duplicate names, there is not a better way to handle that beside
                                // requiring the office id, which is the behavior of any new endpoint.
                                .where(TS_ID.DB_OFFICE_ID.equalIgnoreCase(office).and(
                                       TS_ID.CWMS_TS_ID.equalIgnoreCase(names)))
                                )
                        )
                );
        boolean found = dsl.fetchExists(countQuery);

        if (found)
        {
                logger.atInfo().log("access allowed, include list.");
                return;
        }
        logger.atInfo().log("access denied, include list.");
        throw authEx;
    }

    private void streamCsv(@NotNull Context ctx, CsvConfiguration csvConfig, int batchSize, TimeSeriesDao dao, TimeSeriesRequestParameters requestParameters) {
        int csvBatchSize = validateCsvBatchSize(batchSize);
        dao.streamRequestedTimeSeriesCsv(
                requestParameters,
                (stream, position, mediaType, totalLength) -> {
                    ctx.status(HttpServletResponse.SC_OK);
                    ctx.contentType(mediaType);
                    ctx.header(Header.CONTENT_TYPE, Formats.CSV + "; charset=UTF-8");
                    ctx.header("X-Stream-Batch-Size", String.valueOf(batchSize));
                    try (stream) {
                        IOUtils.copy(stream, ctx.outputStream());
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                },
                csvConfig,
                null,
                csvBatchSize //page-size drives streaming chunk size
        );
    }

    static RuntimeException unwrapExecutionException(java.util.concurrent.ExecutionException ex) {
        Throwable cause = ex.getCause();
        if (cause instanceof RuntimeException) {
            // CDA ApplicationException extends RuntimeException.
            throw (RuntimeException) cause;
        }
        if (cause instanceof Error) {
            throw (Error) cause;
        }
        return new RuntimeException(cause);
    }

    private int validateCsvBatchSize(int requestedPageSize) {
        if (requestedPageSize <= 0) {
            throw new IllegalArgumentException("For CSV streaming, page-size must be greater than 0.");
        }
        return requestedPageSize;
    }

    private void addLinkHeader(@NotNull Context ctx, TimeSeries ts, ContentType contentType) {
        try {
            // Send back the link to the next page in the response header
            StringBuilder linkValue = new StringBuilder(600);
            String pageUrl = buildRequestUrl(ctx, ts, ts.getPage());
            linkValue.append(String.format("<%s>; rel=self; type=\"%s\"",
                    pageUrl, contentType));

            if (ts.getNextPage() != null) {
                linkValue.append(",");
                String nextPageUrl = buildRequestUrl(ctx, ts, ts.getNextPage());
                linkValue.append(String.format("<%s>; rel=next; type=\"%s\"",
                        nextPageUrl,
                        contentType));
            }

            ctx.header("Link", linkValue.toString());
        } catch (URISyntaxException ex) {
            logger.atWarning().withCause(ex).log("Failed to build Link header");
        }
    }

    @OpenApi(ignore = true, path = "")
    @Override
    public void getOne(@NotNull Context ctx, @NotNull String id) {

        try (final Timer.Context ignored = markAndTime(GET_ONE)) {
            ctx.status(HttpServletResponse.SC_NOT_IMPLEMENTED).json(CdaError.notImplemented());
        }

    }

    @OpenApi(
            description = "Update a TimeSeries with provided values",
            pathParams = {
                @OpenApiParam(name = TIMESERIES, description = "Full CWMS Timeseries name", required = true)
            },
            requestBody = @OpenApiRequestBody(
                    content = {
                        @OpenApiContent(from = TimeSeries.class, type = Formats.JSONV2),
                        @OpenApiContent(from = TimeSeries.class, type = Formats.XMLV2)
                    },
                    required = true),
            queryParams = {
                @OpenApiParam(name = CREATE_AS_LRTS, type = Boolean.class, description = ""),
                @OpenApiParam(name = STORE_RULE,  type = StoreRule.class, description = STORE_RULE_DESC),
                @OpenApiParam(name = DUPLICATE_DATE_TIME_RESOLUTION, type = String.class,
                        description = DUPLICATE_DATE_TIME_RESOLUTION_DESC),
                @OpenApiParam(name = OVERRIDE_PROTECTION,  type = Boolean.class, description =
                        "A flag to ignore the protected data quality when storing data.  \"'true' or 'false'\""),
                @OpenApiParam(name = DATUM, type = VerticalDatum.class, description = "If the provided "
                        + "time-series includes an explicit vertical-datum-info attribute "
                        + "then it is assumed that the data is in the datum specified by the vertical-datum-info. "
                        + "If the input timeseries does not include vertical-datum-info and "
                        + "this parameter is not provided it is assumed that the data is in the as-stored "
                        + "datum and no conversion is necessary.  "
                        + "If the input timeseries does not include vertical-datum-info and "
                        + "this parameter is provided it is assumed that the data is in the Datum named by the argument "
                        + "and should be converted to the as-stored datum before being saved.")
            },
            methods = {HttpMethod.PATCH},
            path = "/timeseries/{" + TIMESERIES + "}",
            headers = {@OpenApiParam (name = CwmsDataApi.IS_NEW_LRTS, description = CwmsDataApi.LRTS_DESCRIPTION)},
            tags = TAG
    )
    @Override
    public void update(@NotNull Context ctx, @NotNull String timeseries) {

        try (final Timer.Context ignored = markAndTime(UPDATE)) {
            DSLContext dsl = getDslContext(ctx);

            TimeSeriesDao dao = getTimeSeriesDao(dsl);
            TimeSeries timeSeries = deserializeTimeSeries(ctx);
            var bodyTsId = timeSeries.getName();
            // allow case insensitivity. Otherwise expect them to match
            // E.g. no mixing and matching 1DayLocal with ~1Day differences.
            if (!timeseries.equalsIgnoreCase(bodyTsId)) {
                throw new InvalidItemException(
                "Provided object time series name and path url time series name do not match.", null);
            }


            boolean createAsLrts = ctx.queryParamAsClass(CREATE_AS_LRTS, Boolean.class)
                    .getOrDefault(false);
            StoreRule storeRule = ctx.queryParamAsClass(STORE_RULE, StoreRule.class)
                    .getOrDefault(StoreRule.REPLACE_ALL);
            boolean overrideProtection = ctx.queryParamAsClass(OVERRIDE_PROTECTION, Boolean.class)
                    .getOrDefault(TimeSeriesDaoImpl.OVERRIDE_PROTECTION);
            DuplicateDateTimeResolution duplicateResolution = ctx
                    .queryParamAsClass(DUPLICATE_DATE_TIME_RESOLUTION, DuplicateDateTimeResolution.class)
                    .getOrDefault(DuplicateDateTimeResolution.ERROR);

            VerticalDatum vd = ctx.queryParamAsClass(DATUM, VerticalDatum.class)
                    .getOrNull();
            vd = TimeSeriesVerticalDatumConverter.getVerticalDatum(timeSeries).orElse(vd);

            dao.store(timeSeries, createAsLrts, storeRule, overrideProtection, vd, duplicateResolution);

            ctx.status(HttpServletResponse.SC_OK);
        } catch (DataAccessException | IOException ex) {
            CdaError re = ExceptionTraceSupport.buildError(ctx, "Internal Error", ex);
            logger.atSevere().withCause(ex).log("%s", re.toString());
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }

    private TimeSeries deserializeTimeSeries(Context ctx) throws IOException {
        String contentTypeHeader = ctx.contentType();
        StringWriter writer = new StringWriter();
        IOUtils.copy(ctx.bodyInputStream(), writer, StandardCharsets.UTF_8);
        if (writer.toString().contains("data-entry-date")) {
            throw new IllegalArgumentException("Data entry date is not allowed in the request");
        }
        ContentType contentType = Formats.parseHeader(contentTypeHeader, TimeSeries.class);
        return Formats.parseContent(contentType, writer.toString(), TimeSeries.class);
    }

    /**
     * Builds a URL that references a specific "page" of the result.
     *
     * @param ctx the context of the request
     * @param ts the TimeSeries object that was used to generate the result
     * @return a URL that references the same query, but with a different "page" parameter
     */
    public String buildRequestUrl(Context ctx, TimeSeries ts, String cursor) throws URISyntaxException {
        URIBuilder builder = new URIBuilder(ctx.url()); // requestURL stops just before '?'

        // Instead of adding specific parameters and risk forgetting to add one to this method
        // Lets add all the previous parameters and then (cont.)
        builder.setParameters(URLEncodedUtils.parse(ctx.queryString(), StandardCharsets.UTF_8));

        // (cont.) override or add the page parameter with the new cursor value
        if (cursor != null && !cursor.isEmpty()) {
            builder.setParameter("page", cursor);
        }

        return builder.build().toString();
    }


}
