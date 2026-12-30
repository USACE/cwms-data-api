/*
 * MIT License
 *
 * Copyright (c) 2024 Hydrologic Engineering Center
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

package cwms.cda.api;

import static com.codahale.metrics.MetricRegistry.name;

import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.Timer;

import cwms.cda.api.errors.RequiredPathParameterException;
import cwms.cda.api.errors.RequiredQueryParameterException;
import cwms.cda.data.dao.JooqDao;
import cwms.cda.formatters.ContentType;
import cwms.cda.formatters.Formats;
import cwms.cda.helpers.DateUtils;
import io.javalin.validation.Validator;
import io.javalin.http.Context;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.jetbrains.annotations.Nullable;

public final class Controllers {


    public static final String GET_ONE = "getOne";
    public static final String GET_ALL = "getAll";
    public static final String CREATE = "create";
    public static final String UPDATE = "update";
    public static final String DELETE = "delete";
    public static final String CURSOR = "cursor";
    public static final String PAGE = "page";
    public static final String PAGE_SIZE = "page-size";

    // IF the constant has a number at the end its a deprecated variant

    public static final String SIZE = "size";

    public static final String OFFICE = "office";
    public static final String CATEGORY_OFFICE_ID = "category-office-id";
    public static final String GROUP_OFFICE_ID = "group-office-id";
    public static final String UNIT = "unit";
    public static final String UNITS = "units";
    public static final String COUNT = "count";
    public static final String TIME = "time";
    public static final String RESULTS = "results";

    public static final String LIKE = "like";

    public static final String UNIT_SYSTEM = "unit-system";

    public static final String TIMESERIES_CATEGORY_LIKE = "timeseries-category-like";
    public static final String INCLUDE_ENTRY_DATE = "include-entry-date";

    public static final String LOCATION_CATEGORY_LIKE = "location-category-like";
    public static final String LOCATION_GROUP_LIKE = "location-group-like";

    public static final String TIMESERIES_GROUP_LIKE = "timeseries-group-like";
    public static final String ACCEPT = "Accept";
    public static final String CLOB_ID = "clob-id";
    public static final String BLOB_ID = "blob-id";
    public static final String DOWNLOAD = "download";
    public static final String DOWNLOAD_DESCRIPTION = "Return the stored file as an attachment. Default: false.";
    public static final String INCLUDE_VALUES = "include-values";
    public static final String FAIL_IF_EXISTS = "fail-if-exists";
    public static final String CREATE_POOL_NAME = "create-pool-name";
    public static final String IGNORE_NULLS = "ignore-nulls";
    public static final String COLLECTION_PATCH_STRATEGY = "collection-patch-strategy";
    public static final String EFFECTIVE_DATE = "effective-date";
    public static final String DATE = "date";
    public static final String LEVEL_ID = "level-id";
    public static final String LEVEL_ID_MASK = "level-id-mask";
    public static final String LOCATION_MASK = "location-mask";
    public static final String NAME = "name";
    public static final String CASCADE_DELETE = "cascade-delete";
    public static final String DATUM = "datum";
    public static final String SINCE = "since";
    public static final String BEGIN = "begin";
    public static final String END = "end";
    public static final String TIMEZONE = "timezone";
    public static final String FORMAT = "format";
    public static final String VERSION = "version";
    public static final String AT = "at";
    public static final String METHOD = "method";
    public static final String START = "start";
    public static final String RATING_ID_MASK = "rating-id-mask";
    public static final String RATING_ID = "rating-id";
    public static final String TEMPLATE_ID = "template-id";
    public static final String TEMPLATE_ID_MASK = "template-id-mask";
    public static final String STORE_TEMPLATE = "store-template";
    public static final String REPLACE_BASE_CURVE = "replace-base-curve";
    public static final String EFFECTIVE_DATE_EXACT = "use-exact-effective-date";

    public static final String TIMESERIES_ID_REGEX = "timeseries-id-regex";
    public static final String TIMESERIES_ID = "timeseries-id";
    public static final String SNAP_FORWARD = "snap-forward";
    public static final String SNAP_BACKWARD = "snap-backward";
    public static final String ACTIVE = "active";
    public static final String INTERVAL_OFFSET = "interval-offset";
    public static final String INTERVAL = "interval";
    public static final String CATEGORY_ID = "category-id";
    public static final String CATEGORY_ID_MASK = "category-id-mask";
    public static final String VERSION_DATE = "version-date";
    public static final String LONG_NAME = "long-name";
    public static final String MATCH_NULL_PARENTS = "match-null-parents";
    public static final String ENTITY_ID = "entity-id";
    public static final String PARENT_ENTITY_ID = "parent-entity-id";
    public static final String INCLUDE_METADATA_AS_CSV_COMMENTS = "include-metadata-as-comments";
    public static final String INCLUDE_OPTIONAL_CSV_COLUMNS = "include-optional-csv-columns";

    public static final String CREATE_AS_LRTS = "create-as-lrts";
    public static final String STORE_RULE = "store-rule";
    public static final String OVERRIDE_PROTECTION = "override-protection";
    public static final String DUPLICATE_DATE_TIME_RESOLUTION = "duplicate-date-time-resolution";
    public static final String START_TIME_INCLUSIVE = "start-time-inclusive";
    public static final String END_TIME_INCLUSIVE = "end-time-inclusive";
    public static final String MAX_VERSION = "max-version";
    public static final String TIMESERIES = "timeseries";
    public static final String LOCATIONS = "locations";
    public static final String WATER_USER = "water-user";
    public static final String CONTRACT_NAME = "contract-name";
    public static final String PARAMETER_ID = "parameter-id";
    public static final String PARAMETER_ID_MASK = "parameter-id-mask";
    public static final String VERSION_MASK = "version-mask";
    public static final String PROFILE_DATA = "profile-data";
    public static final String PREVIOUS = "previous";
    public static final String NEXT = "next";

    public static final String LOCATION_ID = "location-id";
    public static final String SOURCE_ENTITY = "source-entity";
    public static final String SOURCE_ENTITY_LIKE = "source-entity-like";
    public static final String FORECAST_DATE = "forecast-date";
    public static final String ISSUE_DATE = "issue-date";
    public static final String LOCATION_KIND_LIKE = "location-kind-like";
    public static final String LOCATION_TYPE_LIKE = "location-type-like";
    public static final String NEGATE_LOCATION_KIND_LIKE = "negate-location-kind-like";
    public static final String INCLUDE_ALIASES = "include-aliases";
    public static final String MIN_NUMBER = "min-number";
    public static final String MAX_NUMBER = "max-number";
    public static final String MEASUREMENT_ID = "measurement-id";
    public static final String MIN_HEIGHT = "min-height";
    public static final String MAX_HEIGHT = "max-height";
    public static final String MIN_FLOW = "min-flow";
    public static final String MAX_FLOW = "max-flow";
    public static final String AGENCY = "agency";
    public static final String QUALITY = "quality";
    public static final String NAMES = "names";
    public static final String FILTER_BASE_LOCATIONS = "filter-base-locations";
    public static final String SEARCH_TEXT = "search-text";

    public static final String GROUP_ID = "group-id";
    public static final String REPLACE_ASSIGNED_LOCS = "replace-assigned-locs";
    public static final String REPLACE_ASSIGNED_TS = "replace-assigned-ts";
    public static final String TS_IDS = "ts-ids";
    public static final String IGNORE_MISSING = "ignore-missing";

    public static final String EXAMPLE_DATE = "2021-06-10T13:00:00-07:00";
    public static final String TIME_FORMAT_DESC = "The <a href=\"times.html\">format for this field</a> "
        + "is ISO 8601 extended in UTC, e.g., 2026-06-18T19:42:00Z";

    public static final String INCLUDE_ASSIGNED = "include-assigned";
    public static final String ANY_MASK = "*";
    public static final String OFFICE_MASK = "office-mask";
    public static final String ID_MASK = "id-mask";
    public static final String NAME_MASK = "name-mask";
    public static final String BOTTOM_MASK = "bottom-mask";
    public static final String TOP_MASK = "top-mask";
    public static final String INCLUDE_EXPLICIT = "include-explicit";
    public static final String INCLUDE_IMPLICIT = "include-implicit";
    public static final String POOL_ID = "pool-id";
    public static final String PROJECT_ID = "project-id";
    public static final String NOT_SUPPORTED_YET = "Not supported yet.";
    public static final String BOUNDING_OFFICE_LIKE = "bounding-office-like";
    public static final String SPECIFIED_LEVEL_ID = "specified-level-id";
    public static final String HAS_DATA = "has-data";
    public static final String STATUS_200 = "200";
    public static final String STATUS_201 = "201";
    public static final String STATUS_204 = "204";
    public static final String STATUS_404 = "404";
    public static final String STATUS_429 = "429";
    public static final String STATUS_501 = "501";
    public static final String STATUS_400 = "400";
    public static final String STATUS_401 = "401";
    public static final String TEXT_MASK = "text-mask";
    public static final String DELETE_MODE = "delete-mode";
    public static final String STANDARD_TEXT_ID_MASK = "standard-text-id-mask";
    public static final String STANDARD_TEXT_ID = "standard-text-id";
    public static final String STREAM_ID_MASK = "stream-id-mask";
    public static final String STREAM_ID = "stream-id";
    public static final String DIVERTS_FROM_STREAM_ID_MASK = "diverts-from-stream-id-mask";
    public static final String FLOWS_INTO_STREAM_ID_MASK = "flows-into-stream-id-mask";
    public static final String REACH_ID_MASK = "reach-id-mask";
    public static final String CONFIGURATION_ID_MASK = "configuration-id-mask";
    public static final String ALL_DOWNSTREAM = "all-downstream";
    public static final String ALL_UPSTREAM = "all-upstream";
    public static final String SAME_STREAM_ONLY = "same-stream-only";
    public static final String AREA_UNIT = "area-unit";
    public static final String STATION_UNIT = "station-unit";
    public static final String STAGE_UNIT = "stage-unit";
    public static final String DATE_FORMAT = "date-format";
    public static final String DATE_FORMAT_PATTERN = "date-format-pattern";
    public static final String TRIM = "trim";
    public static final String DESIGNATOR = "designator";
    public static final String DESIGNATOR_MASK = "designator-mask";
    public static final String INCLUDE_EXTENTS = "include-extents";
    public static final String INCLUDE_VERSIONS = "include-versions";
    public static final String EXCLUDE_EMPTY = "exclude-empty";
    public static final String DEFAULT_VALUE = "default-value";
    public static final String CATEGORY = "category";
    public static final String PREFIX = "prefix";
    public static final String PROJECT_LIKE = "project-like";

    public static final String USERNAME_LIKE = "username-like";
    public static final String USER_LIST_ID = "user-list-id";
    public static final String APPLICATION_ID = "application-id";
    public static final String REVOKE_EXISTING = "revoke-existing";
    public static final String REVOKE_TIMEOUT = "revoke-timeout";
    public static final String PROJECT_MASK = "project-mask";
    public static final String APPLICATION_MASK = "application-mask";
    public static final String USER_ID = "user-id";
    public static final String LOCK_ID = "lock-id";
    public static final String ALLOW = "allow";
    public static final String SOURCE_ID = "source-id";

    public static final String CWMS_OFFICE = "CWMS";

    public static final String OFFICE_DESCRIPTION = "Office Identifier 3/4 letter as returned by the office endpoint.";

    private static final String DEPRECATED_HEADER = "CWMS-DATA-Format-Deprecated";
    private static final String DEPRECATED_TAB = "2024-11-01 TAB is not used often.";
    private static final String DEPRECATED_CSV = "2024-11-01 CSV is not used often.";

    public static final String QUERY = "query";
    public static final String INCLUDE_ROLES = "include-roles";    

    private Controllers() {

    }

    public static int validateTimeSeriesPageSize(int pageSize) {
        if (pageSize < -1) {
            throw new IllegalArgumentException(PAGE_SIZE + " must be -1, 0, or a positive integer");
        }
        return pageSize;
    }

    /**
     * Marks a meter and starts a timer.
     *
     * @param registry  Metric Registry
     * @param className Added to the metric names
     * @param subject   Added to the metric names
     * @return Timer.Context of the started timer.
     */
    public static Timer.Context markAndTime(MetricRegistry registry, String className,
                                            String subject) {
        Meter meter = registry.meter(name(className, subject, COUNT));
        meter.mark();
        Timer timer = registry.timer(name(className, subject, TIME));
        return timer.time();
    }

    /**
     * Returns the first matching query param or the provided default value if no match is found.
     *
     * @param ctx          Request Context
     * @param name         Name of the query param
     * @param aliases      Alternative names for the query parameter that could be coming in
     * @param clazz        Return value type.
     * @param defaultValue Value to return if no matching queryParam is found.
     * @return value
     */
    public static <T> T queryParamAsClass(io.javalin.http.Context ctx,
                                          Class<T> clazz, T defaultValue, String name, String... aliases) {
        List<String> items = new ArrayList<>();
        items.add(name);
        if (aliases != null) {
            items.addAll(Arrays.asList(aliases));
        }

        return queryParamAsClass(ctx, items.toArray(new String[]{}), clazz, defaultValue);
    }

    /**
     * Returns the first matching query param or the provided default value if no match is found.
     *
     * @param ctx          Request Context
     * @param names        An ordered list of allowed query parameter names.  Useful for supporting
     *                     deprecated or renamed parameters.  The correct name should be
     *                     specified first
     *                     followed by any number of deprecated names.
     * @param clazz        Return value type.
     * @param defaultValue Value to return if no matching queryParam is found.
     * @return value
     */
    public static <T> T queryParamAsClass(io.javalin.http.Context ctx, String[] names,
                                          Class<T> clazz, T defaultValue) {
        T retval = defaultValue;

        Validator<T> validator = ctx.queryParamAsClass(names[0], clazz);
        if (validator.hasValue()) {
            retval = validator.get();
        } else {
            for (int i = 1; i < names.length; i++) {
                validator = ctx.queryParamAsClass(names[i], clazz);
                if (validator.hasValue()) {
                    retval = validator.get();
                    break;
                }
            }

        }

        return retval;
    }

    /**
     * Returns the first matching query param or the provided default value if no match is found.
     * Records in a metrics counter whether the match was for the first name, one of the deprecated
     * names or the default value.
     *
     * @param ctx          Request Context
     * @param names        An ordered list of allowed query parameter names.  Useful for supporting
     *                     deprecated or renamed parameters.  The correct name should be
     *                     specified first
     *                     followed by any number of deprecated names.
     * @param clazz        Return value type.
     * @param defaultValue Value to return if no matching queryParam is found.
     * @param metrics      Metrics registry
     * @param className    subject for the metrics
     * @return value
     */
    public static <T> T queryParamAsClass(io.javalin.http.Context ctx, String[] names,
                                          Class<T> clazz, T defaultValue, MetricRegistry metrics,
                                          String className) {
        T retval = null;

        Validator<T> validator = ctx.queryParamAsClass(names[0], clazz);
        if (validator.hasValue()) {
            retval = validator.get();
            metrics.counter(name(className, "correct")).inc();
        } else {
            for (int i = 1; i < names.length; i++) {
                validator = ctx.queryParamAsClass(names[i], clazz);
                if (validator.hasValue()) {
                    retval = validator.get();
                    metrics.counter(name(className, "deprecated")).inc();
                    break;
                }
            }

            if (retval == null) {
                retval = defaultValue;
                metrics.counter(name(className, "default")).inc();
            }

        }

        return retval;
    }

    /**
     * Gets the delete method based on the input string.
     *
     * @param input The input string representing the delete method.
     * @return JooqDao.DeleteMethod representing the delete method, or null if the input is null.
     */
    public static JooqDao.DeleteMethod getDeleteMethod(String input) {
        JooqDao.DeleteMethod retval = null;

        if (input != null) {
            input = input.replace(' ', '_');
            retval = JooqDao.DeleteMethod.valueOf(input.toUpperCase());
        }
        return retval;
    }

    /**
     * Returns the first matching query param or throws RequiredQueryParameterException.
     * @param ctx Request Context
     * @param name Query parameter name
     * @return value of the parameter
     * @throws RequiredQueryParameterException if the parameter is not found
     */
    public static String requiredParam(io.javalin.http.Context ctx, String name) {
        String param = ctx.queryParam(name);
        if (param == null || param.isEmpty()) {
            throw new RequiredQueryParameterException(name);
        }
        return param;
    }

    /**
     * Returns the required path parameter. Primarily used when the parameters are required but embedded in the url.
     * as a create method for something that adds additional data.
     * @param ctx Request Context
     * @param name Path parameter name
     * @return value of the parameter
     * @throws RequiredPathParameterException if the parameter is not found
     */
    public static String requiredPathParam(io.javalin.http.Context ctx, String name) {
        String param = ctx.pathParam(name);
        if (param == null || param.isEmpty()) {
            throw new RequiredPathParameterException(name);
        }
        return param;
    }

    /**
     * Returns the first matching query param or throws RequiredQueryParameterException.
     * @param ctx Request Context
     * @param name Query parameter name
     * @return value of the parameter
     * @throws RequiredQueryParameterException if the parameter is not found
     */
    public static <T> T requiredParamAs(io.javalin.http.Context ctx, String name, Class<T> type) {
        return ctx.queryParamAsClass(name, type)
            .getOrThrow(e -> new RequiredQueryParameterException(name));
    }

    @Nullable
    public static Double queryParamAsDouble(Context ctx, String param) {
        Double retVal = null;
        String numberStr = ctx.queryParam(param);
        if (numberStr != null) {
            retVal = Double.parseDouble(numberStr);
        }
        return retVal;
    }

    @Nullable
    public static ZonedDateTime queryParamAsZdt(Context ctx, String param, String timezone) {
        ZonedDateTime beginZdt = null;
        String begin = ctx.queryParam(param);
        if (begin != null) {
            beginZdt = DateUtils.parseUserDate(begin, timezone);
        }
        return beginZdt;
    }

    @Nullable
    public static ZonedDateTime queryParamAsZdt(Context ctx, String param) {
        return queryParamAsZdt(ctx, param, ctx.queryParamAsClass(TIMEZONE, String.class).getOrDefault("UTC"));
    }

    /**
     * Retrieves the value of the specified query parameter and converts it to an Instant object.
     *
     * @param ctx   The context of the request.
     * @param param The name of the query parameter to retrieve.
     * @return The query parameter value as an Instant object, or null if the parameter is not
     *     found or cannot be parsed.
     */
    @Nullable
    public static Instant queryParamAsInstant(Context ctx, String param) {
        ZonedDateTime zonedDateTime = queryParamAsZdt(ctx, param,
                ctx.queryParamAsClass(TIMEZONE, String.class)
                        .getOrDefault("UTC"));
        Instant retval = null;
        if (zonedDateTime != null) {
            retval = zonedDateTime.toInstant();
        }
        return retval;
    }

    /**
     * Parses the named parameters as ZonedDateTime or throws RequiredQueryParameterException.
     * @param ctx Request Context
     * @param param Query parameter name
     * @return ZonedDateTime
     * @throws RequiredQueryParameterException if the parameter is not found
     */
    public static ZonedDateTime requiredZdt(Context ctx, String param) {
        ZonedDateTime zdt = queryParamAsZdt(ctx, param);
        if (zdt == null) {
            throw new RequiredQueryParameterException(param);
        }
        return zdt;
    }

    /**
     * Parses the named parameters as Instant or throws RequiredQueryParameterException.
     * @param ctx Request Context
     * @param param Query parameter name
     * @return Instant
     * @throws RequiredQueryParameterException if the parameter is not found
     */
    public static Instant requiredInstant(Context ctx, String param) {
        Instant retval = queryParamAsInstant(ctx, param);
        if (retval == null) {
            throw new RequiredQueryParameterException(param);
        }
        return retval;
    }

    public static void addDeprecatedContentTypeWarning(Context ctx, ContentType type) {
        if (type.getType().equalsIgnoreCase(Formats.TAB)) {
            ctx.addHeader(DEPRECATED_HEADER, DEPRECATED_TAB);
        } else if (type.getType().equalsIgnoreCase(Formats.CSV)) {
            ctx.addHeader(DEPRECATED_HEADER, DEPRECATED_CSV);
        }
    }
}
