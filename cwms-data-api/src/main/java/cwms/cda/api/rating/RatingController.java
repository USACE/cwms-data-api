/*
 * MIT License
 *
 * Copyright (c) 2025 Hydrologic Engineering Center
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

package cwms.cda.api.rating;

import static cwms.cda.api.Controllers.AT;
import static cwms.cda.api.Controllers.BEGIN;
import static cwms.cda.api.Controllers.CREATE;
import static cwms.cda.api.Controllers.DATUM;
import static cwms.cda.api.Controllers.DELETE;
import static cwms.cda.api.Controllers.END;
import static cwms.cda.api.Controllers.FORMAT;
import static cwms.cda.api.Controllers.GET_ALL;
import static cwms.cda.api.Controllers.GET_ONE;
import static cwms.cda.api.Controllers.METHOD;
import static cwms.cda.api.Controllers.NAME;
import static cwms.cda.api.Controllers.OFFICE;
import static cwms.cda.api.Controllers.RATING_ID;
import static cwms.cda.api.Controllers.REPLACE_BASE_CURVE;
import static cwms.cda.api.Controllers.STATUS_200;
import static cwms.cda.api.Controllers.STATUS_201;
import static cwms.cda.api.Controllers.STATUS_404;
import static cwms.cda.api.Controllers.STATUS_501;
import static cwms.cda.api.Controllers.STORE_TEMPLATE;
import static cwms.cda.api.Controllers.TIMEZONE;
import static cwms.cda.api.Controllers.TIME_FORMAT_DESC;
import static cwms.cda.api.Controllers.UNIT;
import static cwms.cda.api.Controllers.UPDATE;
import static cwms.cda.api.Controllers.VERSION_DATE;
import static cwms.cda.api.Controllers.addDeprecatedContentTypeWarning;
import static cwms.cda.api.Controllers.requiredParam;
import static cwms.cda.data.dao.JooqDao.getDslContext;

import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.Timer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import com.google.common.flogger.FluentLogger;
import cwms.cda.api.BaseCrudHandler;
import cwms.cda.api.errors.CdaError;
import cwms.cda.api.errors.ExceptionTraceSupport;
import cwms.cda.data.dao.JsonRatingUtils;
import cwms.cda.data.dao.RatingDao;
import cwms.cda.data.dao.RatingSetDao;
import cwms.cda.data.dao.RatingsVerticalDatumExtractor;
import cwms.cda.data.dao.VerticalDatum;
import cwms.cda.data.dto.CwmsDTOBase;
import cwms.cda.data.dto.StatusResponse;
import cwms.cda.data.dto.VerticalDatumInfo;
import cwms.cda.data.dto.rating.Ratings;
import cwms.cda.data.dto.rating.document.RatingsDocument;
import cwms.cda.formatters.ContentType;
import cwms.cda.formatters.Formats;
import cwms.cda.formatters.annotations.FormattableWith;
import cwms.cda.formatters.json.JsonV2;
import cwms.cda.formatters.xml.XMLv2;
import cwms.cda.helpers.DateUtils;
import cwms.cda.openapi.OpenApiSchemeProcessor;
import hec.data.RatingException;
import hec.data.cwmsRating.RatingSet;
import io.javalin.http.Header;
import io.javalin.http.BadRequestResponse;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiRequestBody;
import io.javalin.openapi.OpenApiResponse;
import io.javalin.openapi.OpenApiSecurity;

import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import jakarta.servlet.http.HttpServletResponse;
import mil.army.usace.hec.cwms.rating.io.xml.RatingXmlFactory;
import mil.army.usace.hec.metadata.VerticalDatumException;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jooq.DSLContext;



public class RatingController extends BaseCrudHandler {
    private static final FluentLogger logger = FluentLogger.forEnclosingClass();
    static final String TAG = "Ratings";

    public RatingController(MetricRegistry metrics) {
        super(metrics);
    }

    public static RatingSet.DatabaseLoadMethod getDatabaseLoadMethod(String input) {
        RatingSet.DatabaseLoadMethod retval = null;

        if (input != null) {
            retval = RatingSet.DatabaseLoadMethod.valueOf(input.toUpperCase());
        }
        return retval;
    }

    @NotNull
    protected RatingDao getRatingDao(DSLContext dsl) {
        return new RatingSetDao(dsl);
    }

    @Override
    @OpenApi(
        description = "Create new RatingSet",
        requestBody = @OpenApiRequestBody(
            content = {
                @OpenApiContent(type = Formats.XMLV2, from = RatingsDocument.class),
                @OpenApiContent(type = Formats.JSONV2, from = RatingsDocument.class)
        },
        required = true),
        queryParams = {
            @OpenApiParam(name = STORE_TEMPLATE, type = Boolean.class,
                    description = "Also store updates to the rating template. Default: true"),
            @OpenApiParam(name = DATUM, type = VerticalDatum.class, description = "If the provided "
                    + "rating-set includes an explicit vertical-datum-info attribute "
                    + "then it is assumed that the data is in the datum specified by the vertical-datum-info. "
                    + "If the input rating-set does not include vertical-datum-info and "
                    + "this parameter is not provided it is assumed that the data is in the as-stored "
                    + "datum and no conversion is necessary.  "
                    + "If the input rating-set does not include vertical-datum-info and "
                    + "this parameter is provided it is assumed that the data is in the Datum named by the argument "
                    + "and should be converted to the as-stored datum before being saved.")
        },
        methods = {HttpMethod.POST},
        path = "/ratings",
        tags = {TAG},
        operationId = "postRating",
        responses = {
            @OpenApiResponse(status = STATUS_201, description = "Rating Set successfully stored to CWMS.")
        })
    public void create(@NotNull Context ctx) {

        try (final Timer.Context ignored = markAndTime(CREATE)) {
            DSLContext dsl = getDslContext(ctx);
            RatingDao ratingDao = getRatingDao(dsl);
            boolean storeTemplate = ctx.queryParamAsClass(STORE_TEMPLATE, Boolean.class).getOrDefault(true);
            RatingsDocument ratings = deserializeRatingSet(ctx, storeTemplate);
            String ratingSet = JsonRatingUtils.writeXml(ratings);
            String datum = ctx.queryParam(DATUM);
            VerticalDatum vd = null;
            if(datum != null) {
               vd = ctx.queryParamAsClass(DATUM, VerticalDatum.class).getOrNull();
            }
            vd = RatingsVerticalDatumExtractor.getVerticalDatum(ratingSet).orElse(vd);
            ratingDao.create(ratingSet, false, vd);
            StatusResponse re = new StatusResponse(RatingDao.extractOfficeFromXml(ratingSet), "Rating Set successfully stored to CWMS.");
            ctx.status(HttpServletResponse.SC_CREATED).json(re);
        } catch (IOException ex) {
            CdaError re = ExceptionTraceSupport.buildError(ctx,
                     "Failed to process request to update RatingSet", ex);
            logger.atSevere().withCause(ex).log("%s", re);
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        } catch (RatingException ex) {
            CdaError re = ExceptionTraceSupport.buildError(ctx,
                     "Failed to process request to update RatingSet: " + ex.getLocalizedMessage(), ex);
            logger.atSevere().withCause(ex).log("%s", re);
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }

    private RatingsDocument deserializeRatingSet(Context ctx, boolean storeTemplate) throws IOException {
        String formatHeader = ctx.contentType();
        //Using placeholder CwmsDTOBase.class since we do not have a RatingSet DTO
        //The contentType will match against the standard listing of Formats constants
        ContentType contentType = Formats.parseHeader(formatHeader, Ratings.class);
        String body = ctx.body();
        return deserializeRatingSet(body, contentType.getType(), storeTemplate);
    }

    //Package private for unit testing
    RatingsDocument deserializeRatingSet(String body, String contentType, boolean storeTemplate) throws IOException {
        RatingsDocument retval;
        try {
            if (Formats.XML.equals(contentType)) {
                retval = JsonRatingUtils.readXml(body);
            } else if (Formats.JSON.equals(contentType)) {
                retval = JsonRatingUtils.readJson(body);
            } else {
                throw new IOException("Unexpected format:" + contentType);
            }
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Failed to parse request into a rating set", ex);
        }
        if (!storeTemplate) {
            retval = removeTemplates(retval);
        }
        return retval;
    }

    private static RatingsDocument removeTemplates(RatingsDocument ratings) {
        return new RatingsDocument.Builder(ratings)
                .withRatingTemplates(null)
                .build();
    }

    @OpenApi(
        pathParams = {
            @OpenApiParam(name = RATING_ID, required = true, description = "The rating-id of the "
                    + "effective dates to be deleted. "),
        },
        queryParams = {
            @OpenApiParam(name = OFFICE, required = true, description = "Specifies the office of "
                    + "the ratings to be deleted."),
            @OpenApiParam(name = BEGIN, required = true, description = "The start of the time "
                    + "window to delete. " + TIME_FORMAT_DESC),
            @OpenApiParam(name = END, required = true, description = "The end of the time window"
                    + " to delete. " + TIME_FORMAT_DESC),
            @OpenApiParam(name = TIMEZONE, description = "This field specifies a default "
                    + "timezone to be used if the format of the "
                + BEGIN + ", " + END + ", or " + VERSION_DATE + " parameters do not include "
                    + "offset or time zone information. Defaults to UTC."),
        },
        methods = HttpMethod.DELETE,
        tags = {TAG},
        path = "/ratings/{" + RATING_ID + "}"
    )
    @Override
    public void delete(@NotNull Context ctx, @NotNull String ratingSpecId) {
        try (Timer.Context ignored = markAndTime(DELETE)) {
            DSLContext dsl = getDslContext(ctx);

            String timezone = ctx.queryParamAsClass(TIMEZONE, String.class).getOrDefault("UTC");
            Instant startTimeDate = DateUtils.parseUserDate(requiredParam(ctx, BEGIN), timezone).toInstant();
            Instant endTimeDate = DateUtils.parseUserDate(requiredParam(ctx, END), timezone).toInstant();
            String office = requiredParam(ctx, OFFICE);
            RatingDao ratingDao = getRatingDao(dsl);
            ratingDao.delete(office, ratingSpecId, startTimeDate, endTimeDate);
            ctx.status(HttpServletResponse.SC_NO_CONTENT);
        }
    }

    @OpenApi(queryParams = {
        @OpenApiParam(name = NAME, description = "Specifies the "
                + "name(s) of the rating whose data is to be included in the response."
                + " A case insensitive comparison is used to match names."),
        @OpenApiParam(name = OFFICE,  description = "Specifies the "
                + "owning office of the Rating(s) whose data is to be included in "
                + "the response. If this field is not specified, matching rating "
                + "information from all offices shall be returned."),
        @OpenApiParam(name = UNIT,  description = "Specifies the "
                + "unit or unit system of the response. Valid values for the unit "
                + "field are:"
                + "\n* `EN`  Specifies English unit system.  Rating "
                + "values will be in the default English units for their "
                + "parameters."
                + "\n* `SI`   Specifies the SI unit system.  Rating values "
                + "will be in the default SI units for their parameters."
                + "\n* `NATIVE`  Specifies the NATIVE units.  Rating values "
                + "will be in the native units for their parameters."),
        @OpenApiParam(name = DATUM,  description = "Specifies the "
                + "elevation datum of the response. This field affects only elevation"
                + " Ratings. Valid values for this field are:"
                + "\n* `NAVD88`  The elevation values will in the "
                + "specified or default units above the NAVD-88 datum."
                + "\n* `NGVD29`  The elevation values will be in the "
                + "specified or default units above the NGVD-29 datum."
                + "\n* `NATIVE`  The elevation values will be in the "
                + "Location's native datum."),
        @OpenApiParam(name = AT,  description = "Specifies the "
                + "start of the time window for data to be included in the response. "
                + "If this field is not specified, any required time window begins 24"
                + " hours prior to the specified or default end time."),
        @OpenApiParam(name = END,  description = "Specifies the "
                + "end of the time window for data to be included in the response. If"
                + " this field is not specified, any required time window ends at the"
                + " current time"),
        @OpenApiParam(name = TIMEZONE,  description = "Specifies "
                + "the time zone of the values of the begin and end fields (unless "
                + "otherwise specified), as well as the time zone of any times in the"
                + " response. If this field is not specified, the default time zone "
                + "of UTC shall be used."),
        @OpenApiParam(name = FORMAT,  description = "Specifies the"
                + " encoding format of the response. Valid values for the format "
                + "field for this URI are:"
                + "\n* `tab`"
                + "\n* `csv`"
                + "\n* `xml` (default)"
                + "\n* `json`")},
            responses = {
                @OpenApiResponse(status = STATUS_200, content = {
                    @OpenApiContent(type = Formats.JSONV2),
                    @OpenApiContent(type = Formats.XMLV2),
                    @OpenApiContent(type = Formats.TAB),
                    @OpenApiContent(type = Formats.CSV)
                }),
                @OpenApiResponse(status = STATUS_404, description = "The provided combination of "
                            + "parameters did not find a rating table."),
                @OpenApiResponse(status = STATUS_501, description = "Requested format is not "
                            + "implemented")},
            tags = {TAG},
            security = @OpenApiSecurity(name = OpenApiSchemeProcessor.ANONYMOUS_ALLOWED),
            path = "/ratings")
    @Override
    public void getAll(@NotNull Context ctx) {

        try (final Timer.Context ignored = markAndTime(GET_ALL)) {
            DSLContext dsl = getDslContext(ctx);

            RatingDao ratingDao = getRatingDao(dsl);

            String names = ctx.queryParamAsClass(NAME, String.class).getOrDefault("*");
            String unit = ctx.queryParam(UNIT);
            String datum = ctx.queryParam(DATUM);
            String office = ctx.queryParam(OFFICE);
            String start = ctx.queryParam(AT);
            String end = ctx.queryParam(END);
            String timezone = ctx.queryParamAsClass(TIMEZONE, String.class).getOrDefault("UTC");

            String format = ctx.queryParamAsClass(FORMAT, String.class).getOrDefault("");
            if (!format.isEmpty() && !format.contains("version=2")) {
                Map<String, String> details = new HashMap<>();
                details.put("message", String.format("Invalid format. V1 formats no longer supported: %s", format));
                throw new BadRequestResponse("", details);
            }
            String header = ctx.header(Header.ACCEPT);

            ContentType contentType = Formats.parseHeaderAndQueryParm(header, format, RatingAliasMarker.class);

            if (format.isEmpty()) {
                //Use the full content type here (i.e. application/json;version=2)
                ctx.contentType(contentType.toString());
            } else {
                //Legacy content type only includes the basic type (i.e. application/json)
                ctx.contentType(contentType.getType());
            }

            boolean xmlV2 = Formats.XMLV2.equals(contentType.toString());
            String legacyFormat = xmlV2 ? Formats.JSON_LEGACY : Formats.getLegacyTypeFromContentType(contentType);
            String results = ratingDao.retrieveRatings(legacyFormat, names, unit, datum, office, start,
                    end, timezone);
            if (xmlV2) {
                results = JsonRatingUtils.jsonToXml(results);
            }

            ctx.status(HttpServletResponse.SC_OK);
            addDeprecatedContentTypeWarning(ctx, contentType);
            updateResultSize(results.length());

            byte[] bytes = results.getBytes();
            ctx.header(Header.CONTENT_LENGTH, String.valueOf(bytes.length));
            ctx.outputStream().write(bytes);
        } catch (IOException e) {
            CdaError re = ExceptionTraceSupport.buildError(ctx,
                "Failed to process request to retrieve Ratings", e);
            logger.atInfo().withCause(e).log("%s", re);
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }

    @OpenApi(
            pathParams = {
                @OpenApiParam(name = RATING_ID, required = true, description = "The rating-id of the effective dates to be retrieve. "),
            },
            queryParams = {
                @OpenApiParam(name = OFFICE, required = true, description =
                        "Specifies the owning office of the ratingset to be included in the "
                                + "response."),
                @OpenApiParam(name = BEGIN, description = "Specifies the "
                        + "start of the time window for data to be included in the response. "
                        + "If this field is not specified no start time will be used."),
                @OpenApiParam(name = END, description = "Specifies the "
                        + "end of the time window for data to be included in the response. If"
                        + " this field is not specified no end time will be used."),
                @OpenApiParam(name = TIMEZONE, description = "Specifies "
                        + "the time zone of the values of the begin and end fields (unless "
                        + "otherwise specified), as well as the time zone of any times in the"
                        + " response. If this field is not specified, the default time zone "
                        + "of UTC shall be used."),
                @OpenApiParam(name = METHOD, description = "Specifies "
                        + "the retrieval method used.  If no method is provided EAGER will be used.",
                        type = RatingSet.DatabaseLoadMethod.class),
                @OpenApiParam(name = DATUM,  description = "Specifies the "
                        + "elevation datum of the response. This field affects only elevation"
                        + " Ratings. Valid values for this field are:"
                        + "\n* `NAVD88`  The elevation values will in the "
                        + "specified or default units above the NAVD-88 datum."
                        + "\n* `NGVD29`  The elevation values will be in the "
                        + "specified or default units above the NGVD-29 datum."
                        + "\n* `NATIVE`  The elevation values will be in the "
                        + "Location's native datum.",
                        type = VerticalDatum.class),
            },
            responses = {
                @OpenApiResponse(status = STATUS_200, content = {
                    @OpenApiContent(type = Formats.JSONV2),
                    @OpenApiContent(type = Formats.XMLV2)})},
            description = "Returns CWMS Rating Data. Supports accept header formatting. "
                + "For more information about accept header usage, <a href=\"legacy-format/\">see this page.</a>",
            tags = {TAG},
            security = @OpenApiSecurity(name = OpenApiSchemeProcessor.ANONYMOUS_ALLOWED),
        path = "/ratings/{" + RATING_ID + "}")

    @Override
    public void getOne(@NotNull Context ctx, @NotNull String rating) {

        try (final Timer.Context ignored = markAndTime(GET_ONE)) {
            String officeId = requiredParam(ctx, OFFICE);
            String timezone = ctx.queryParamAsClass(TIMEZONE, String.class).getOrDefault("UTC");
            VerticalDatum verticalDatum = VerticalDatum.getVerticalDatum(ctx.queryParam(DATUM));

            Instant beginInstant = null;
            String begin = ctx.queryParam(BEGIN);
            if (begin != null) {
                beginInstant = DateUtils.parseUserDate(begin, timezone).toInstant();
            }

            Instant endInstant = null;
            String end = ctx.queryParam(END);
            if (end != null) {
                endInstant = DateUtils.parseUserDate(end, timezone).toInstant();
            }

            RatingSet.DatabaseLoadMethod method = ctx.queryParamAsClass(METHOD,
                    RatingSet.DatabaseLoadMethod.class)
                    .getOrDefault(RatingSet.DatabaseLoadMethod.EAGER);

            String body = getRatingSetString(ctx, method, officeId, rating, beginInstant, endInstant, verticalDatum);
            if (body != null) {
                ctx.status(HttpStatus.OK);
                byte[] bytes = body.getBytes();
                ctx.header(Header.CONTENT_LENGTH, String.valueOf(bytes.length));
                ctx.outputStream().write(bytes);
            }
        } catch (IOException e) {
            CdaError re = ExceptionTraceSupport.buildError(ctx,
                "Failed to process request to retrieve RatingSet", e);
            logger.atInfo().withCause(e).log("%s", re);
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }


    @Nullable
    private String getRatingSetString(Context ctx, RatingSet.DatabaseLoadMethod method,
                                      String officeId, String rating, Instant begin,
                                      Instant end, VerticalDatum verticalDatum) {
        String retval = null;

        try (final Timer.Context ignored = markAndTime("getRatingSetString")) {
            String acceptHeader = ctx.header(Header.ACCEPT);
            ContentType contentType = Formats.parseHeader(acceptHeader, RatingAliasMarker.class);

            boolean isJson = Formats.JSONV2.equals(contentType.toString());
            boolean isXml = Formats.XMLV2.equals(contentType.toString());

            if (isJson || isXml) {
                ctx.contentType(contentType.toString());
                try {
                    RatingSet ratingSet = getRatingSet(ctx, method, officeId, rating, begin, end);
                    if (ratingSet != null) {
                        //Apply vertical datum conversion if needed
                        if (verticalDatum != null) {
                            try {
                                switch (verticalDatum)
                                {
                                    case NAVD88:
                                        ratingSet.toNAVD88();
                                        break;
                                    case NGVD29:
                                        ratingSet.toNGVD29();
                                        break;
                                    case NATIVE:
                                        ratingSet.toNativeVerticalDatum();
                                        break;
                                    default:
                                        logger.atSevere().log("Unknown vertical datum: %s", verticalDatum);
                                        break;
                                }
                                VerticalDatumInfo vdi = RatingsVerticalDatumExtractor.deserializeVerticalDatumInfoXml(ratingSet.getVerticalDatumInfo());
                                if(vdi != null && vdi.getOffsetForDatum(verticalDatum) != null) {
                                    VerticalDatumInfo newVdi = vdi.convertedTo(vdi.getOffsetForDatum(verticalDatum));
                                    XmlMapper xmlMapper = new XmlMapper();
                                    String vdiXml = xmlMapper.writeValueAsString(newVdi);
                                    ratingSet.setVerticalDatumInfo(vdiXml);
                                }
                            } catch (VerticalDatumException vde) {
                                logger.atWarning().withCause(vde).log("Failed to convert rating %s to requested vertical datum: %s",
                                        rating, verticalDatum);
                            }
                        }
                        if (isJson) {
                            retval = JsonRatingUtils.toJson(ratingSet);
                        } else {
                            //the toXml method in RatingXmlFactory converts to native-datum which breaks things coming back in the user-requested datum
                            //setting the current-datum to an unknown value prevents the call to convert to native-datum
                            if(ratingSet.getVerticalDatumContainer() != null && ratingSet.getVerticalDatumContainer().currentDatum != null) {
                                ratingSet.getVerticalDatumContainer().currentDatum = "ignoreConversionToNativeDatum";
                            }
                            retval = RatingXmlFactory.toXml(ratingSet, " ");
                        }
                    } else {
                        ctx.status(HttpStatus.NOT_FOUND);
                    }
                } catch (RatingException e) {
                    CdaError re = ExceptionTraceSupport.buildError(ctx,
                             "Failed to process request to retrieve RatingSet", e);
                    logger.atSevere().withCause(e).log("%s", re);
                    ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
                    ctx.json(re);
                } catch (IOException e) {
                    CdaError re = ExceptionTraceSupport.buildError(ctx,
                             "Failed to process request to retrieve RatingSet", e);
                    logger.atSevere().withCause(e).log("%s", re);
                    ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
                }

            } else {
                CdaError re = new CdaError("Currently supporting only: " + Formats.JSONV2
                        + " and " + Formats.XMLV2);
                logger.atWarning().log("Provided accept header not recognized: %s; %s", acceptHeader, re);
                ctx.status(HttpServletResponse.SC_NOT_IMPLEMENTED);
                ctx.json(CdaError.notImplemented());
            }

            addDeprecatedContentTypeWarning(ctx, contentType);
        }
        return retval;
    }

    private RatingSet getRatingSet(Context ctx, RatingSet.DatabaseLoadMethod method,
                                   String officeId, String rating, Instant begin,
                                   Instant end) throws IOException, RatingException {
        RatingSet ratingSet;
        try (final Timer.Context ignored = markAndTime("getRatingSet")) {
            DSLContext dsl = getDslContext(ctx);

            RatingDao ratingDao = getRatingDao(dsl);
            ratingSet = ratingDao.retrieve(method, officeId, rating, begin, end);
        }

        return ratingSet;
    }

    @Override
    @OpenApi(description = "Update a RatingSet",
            pathParams = {
            @OpenApiParam(name = RATING_ID, description = "Specifies the rating-id of "
                    + "the rating to be updated."),
            },
            requestBody = @OpenApiRequestBody(
                content = {
                    @OpenApiContent(type = Formats.XMLV2, from = RatingAliasMarker.class),
                    @OpenApiContent(type = Formats.JSONV2, from = RatingAliasMarker.class)
                }, required = true),
            queryParams = {
                @OpenApiParam(name = STORE_TEMPLATE, type = Boolean.class,
                        description = "Also store updates to the rating template. Default: true"),
                @OpenApiParam(name = REPLACE_BASE_CURVE, type = Boolean.class,
                        description = "Replace the base curve of USGS stream flow rating. Default: false"),
                @OpenApiParam(name = DATUM, type = VerticalDatum.class, description = "If the provided "
                            + "rating-set includes an explicit vertical-datum-info attribute "
                            + "then it is assumed that the data is in the datum specified by the vertical-datum-info. "
                            + "If the input rating-set does not include vertical-datum-info and "
                            + "this parameter is not provided it is assumed that the data is in the as-stored "
                            + "datum and no conversion is necessary.  "
                            + "If the input rating-set does not include vertical-datum-info and "
                            + "this parameter is provided it is assumed that the data is in the Datum named by the argument "
                            + "and should be converted to the as-stored datum before being saved.")
            },
            operationId = "updateRating",
            methods = HttpMethod.PATCH,
            path = "/ratings/{" + RATING_ID + "}",
            tags = {TAG})
    public void update(@NotNull Context ctx, @NotNull String ratingId) {
        logUnusedPathParameter(ctx, RATING_ID, "Body contains required information");
        try (final Timer.Context ignored = markAndTime(UPDATE)) {
            DSLContext dsl = getDslContext(ctx);

            RatingDao ratingDao = getRatingDao(dsl);

            boolean storeTemplate = ctx.queryParamAsClass(STORE_TEMPLATE, Boolean.class)
                    .getOrDefault(true);
            boolean replaceBaseCurve = ctx.queryParamAsClass(REPLACE_BASE_CURVE, Boolean.class)
                    .getOrDefault(false);
            RatingsDocument ratings = deserializeRatingSet(ctx, storeTemplate);
            String ratingSet = JsonRatingUtils.writeXml(ratings);
            String datum = ctx.queryParam(DATUM);
            VerticalDatum vd = null;
            if(datum != null) {
                vd = ctx.queryParamAsClass(DATUM, VerticalDatum.class).getOrNull();
            }
            vd = RatingsVerticalDatumExtractor.getVerticalDatum(ratingSet).orElse(vd);
            ratingDao.store(ratingSet, replaceBaseCurve, vd);
            StatusResponse re = new StatusResponse(RatingDao.extractOfficeFromXml(ratingSet), "Updated RatingSet");
            ctx.status(HttpServletResponse.SC_OK).json(re);
        } catch (IOException ex) {
            CdaError re = ExceptionTraceSupport.buildError(ctx,
                     "Failed to process request to update RatingSet", ex);
            logger.atSevere().withCause(ex).log("%s", re);
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        } catch (RatingException ex) {
            CdaError re = ExceptionTraceSupport.buildError(ctx,
                     "Failed to process request to update RatingSet: " + ex.getLocalizedMessage(), ex);
            logger.atSevere().withCause(ex).log("%s", re);
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(re);
        }
    }

    /**
     * This is a marker class only used by <code>Formats</code> to support <code>ContentType</code> aliases.
     */
    @FormattableWith(contentType = Formats.JSONV2, formatter = JsonV2.class, aliases = {Formats.JSON})
    @FormattableWith(contentType = Formats.XMLV2, formatter = XMLv2.class, aliases = {Formats.XML, Formats.DEFAULT})
    public static final class RatingAliasMarker extends CwmsDTOBase { }
}
