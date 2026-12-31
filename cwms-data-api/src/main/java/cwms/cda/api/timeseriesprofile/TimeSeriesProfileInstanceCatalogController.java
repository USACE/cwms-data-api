/*
 *
 * MIT License
 *
 * Copyright (c) 2024 Hydrologic Engineering Center
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 *  to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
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
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
 * DEALINGS IN THE
 * SOFTWARE.
 */

package cwms.cda.api.timeseriesprofile;

import static cwms.cda.api.Controllers.GET_ALL;
import static cwms.cda.api.Controllers.LOCATION_MASK;
import static cwms.cda.api.Controllers.OFFICE_MASK;
import static cwms.cda.api.Controllers.PARAMETER_ID_MASK;
import static cwms.cda.api.Controllers.STATUS_200;
import static cwms.cda.api.Controllers.VERSION_MASK;
import static cwms.cda.data.dao.JooqDao.getDslContext;

import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.Timer;
import com.google.common.flogger.FluentLogger;

import cwms.cda.CwmsDataApi;
import cwms.cda.api.errors.CdaError;
import cwms.cda.api.errors.ExceptionTraceSupport;
import cwms.cda.data.dao.timeseriesprofile.TimeSeriesProfileInstanceDao;
import cwms.cda.data.dto.timeseriesprofile.TimeSeriesProfileInstance;
import cwms.cda.formatters.ContentType;
import cwms.cda.formatters.Formats;
import cwms.cda.openapi.OpenApiSchemeProcessor;
import io.javalin.http.Header;
import io.javalin.http.Context;
import io.javalin.http.Handler;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiResponse;
import io.javalin.openapi.OpenApiSecurity;

import java.io.IOException;
import java.util.List;
import jakarta.servlet.http.HttpServletResponse;
import org.jetbrains.annotations.NotNull;
import org.jooq.DSLContext;


public final class TimeSeriesProfileInstanceCatalogController extends TimeSeriesProfileInstanceBase implements Handler {
    private static final FluentLogger LOGGER = FluentLogger.forEnclosingClass();
    public TimeSeriesProfileInstanceCatalogController(MetricRegistry metrics) {
        tspMetrics(metrics);
    }

    @OpenApi(
        description = "Returns CWMS Timeseries Groups Data"
            + "<a href=\"https://cwms-data-api.readthedocs.io/latest/endpoints/timeSeries_endpoints/timeSeries-profile-instance.html\" "
            + "target=\"_blank\">Documentation</a>",
        queryParams = {
            @OpenApiParam(name = OFFICE_MASK, description = "The office mask of the"
                + " time series profile instance. Default is *"),
            @OpenApiParam(name = LOCATION_MASK, description = "The location ID mask of the"
                + " time series profile instance. Default is *"),
            @OpenApiParam(name = PARAMETER_ID_MASK, description = "The parameter ID mask of the"
                + " time series profile instance. Default is *"),
            @OpenApiParam(name = VERSION_MASK, description = "The version mask of the"
                + " time series profile instance. Default is *"),
        },
        headers = {@OpenApiParam (name = CwmsDataApi.IS_NEW_LRTS, description = CwmsDataApi.LRTS_DESCRIPTION)},
        methods = HttpMethod.GET,
        summary = "Get all time series profile instances that match the provided masks. This endpoint will return a "
                + "list of time series profile instances without the associated data. Data for an instance can be "
                + "retrieved using the singular retrieval endpoint.",
        tags = {TAG},
        path = "/timeseries/profile-instance/",
        security = @OpenApiSecurity(name = OpenApiSchemeProcessor.ANONYMOUS_ALLOWED),
        responses = {
            @OpenApiResponse(status = STATUS_200,
                description = "A TimeSeriesProfileInstance object",
                content = {
                    @OpenApiContent(from = TimeSeriesProfileInstance.class, type = Formats.JSONV1),
                    @OpenApiContent(from = TimeSeriesProfileInstance.class, type = Formats.JSON),
                }),
            @OpenApiResponse(status = "400", description = "Invalid input")
        }
    )
    @Override
    public void handle(@NotNull Context ctx) {
        try (final Timer.Context ignored = markAndTime(GET_ALL)) {
            DSLContext dsl = getDslContext(ctx);
            TimeSeriesProfileInstanceDao tspInstanceDao = getProfileInstanceDao(dsl);
            String officeMask = ctx.queryParamAsClass(OFFICE_MASK, String.class).getOrDefault("*");
            String locationMask = ctx.queryParamAsClass(LOCATION_MASK, String.class).getOrDefault("*");
            String parameterIdMask = ctx.queryParamAsClass(PARAMETER_ID_MASK, String.class).getOrDefault("*");
            String versionMask = ctx.queryParamAsClass(VERSION_MASK, String.class).getOrDefault("*");
            List<TimeSeriesProfileInstance> retrievedInstances = tspInstanceDao
                    .catalogTimeSeriesProfileInstances(officeMask, locationMask, parameterIdMask, versionMask);
            String acceptHeader = ctx.header(Header.ACCEPT);
            ContentType contentType = Formats.parseHeader(acceptHeader, TimeSeriesProfileInstance.class);
            String result = Formats.format(contentType, retrievedInstances, TimeSeriesProfileInstance.class);
            ctx.status(HttpServletResponse.SC_OK);
            ctx.contentType(contentType.toString());

            byte[] bytes = result.getBytes();
            ctx.header(Header.CONTENT_LENGTH, String.valueOf(bytes.length));
            ctx.outputStream().write(bytes);
        } catch (IOException ex) {
            CdaError error = ExceptionTraceSupport.buildError(ctx,
                "Failed to process request to retrieve time series profile instances", ex);
            LOGGER.atSevere().withCause(ex).log("Failed to process request to retrieve time series profile instances");
            ctx.status(HttpServletResponse.SC_INTERNAL_SERVER_ERROR).json(error);
        }
    }
}
