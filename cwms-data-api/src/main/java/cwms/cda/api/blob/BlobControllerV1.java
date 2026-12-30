/*
 *
 * MIT License
 *
 * Copyright (c) 2026 Hydrologic Engineering Center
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

package cwms.cda.api.blob;

import static cwms.cda.api.Controllers.BLOB_ID;
import static cwms.cda.api.Controllers.CURSOR;
import static cwms.cda.api.Controllers.DOWNLOAD;
import static cwms.cda.api.Controllers.DOWNLOAD_DESCRIPTION;
import static cwms.cda.api.Controllers.FAIL_IF_EXISTS;
import static cwms.cda.api.Controllers.LIKE;
import static cwms.cda.api.Controllers.OFFICE;
import static cwms.cda.api.Controllers.PAGE;
import static cwms.cda.api.Controllers.PAGE_SIZE;
import static cwms.cda.api.Controllers.STATUS_200;
import static cwms.cda.api.Controllers.requiredParam;

import com.codahale.metrics.MetricRegistry;
import cwms.cda.data.dto.Blob;
import cwms.cda.data.dto.Blobs;
import cwms.cda.formatters.Formats;
import cwms.cda.openapi.OpenApiSchemeProcessor;
import io.javalin.http.Context;
import io.javalin.openapi.OpenApi;
import io.javalin.openapi.HttpMethod;
import io.javalin.openapi.OpenApiContent;
import io.javalin.openapi.OpenApiParam;
import io.javalin.openapi.OpenApiRequestBody;
import io.javalin.openapi.OpenApiResponse;
import io.javalin.openapi.OpenApiSecurity;

import org.jetbrains.annotations.NotNull;


/**
 *
 */
public class BlobControllerV1 extends BlobController {
    public BlobControllerV1(MetricRegistry metrics) {
        super(metrics);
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
                    @OpenApiParam(name = LIKE,
                            description = "Posix <a href=\"regexp.html\">regular expression</a> "
                                    + "describing the blob id's you want")
            },
            responses = {@OpenApiResponse(status = STATUS_200,
                    description = "A list of blobs.",
                    content = {
                            @OpenApiContent(type = Formats.JSON, from = Blobs.class),
                            @OpenApiContent(type = Formats.JSONV2, from = Blobs.class),
                    })
            },
            security = @OpenApiSecurity(name = OpenApiSchemeProcessor.ANONYMOUS_ALLOWED),
            tags = {TAG},
            path = "/blobs"
    )
    @Override
    public void getAll(@NotNull Context ctx) {
        String office = ctx.queryParam(OFFICE);
        ctx.attribute(OFFICE, office);
        super.getAll(ctx);
    }

    @OpenApi(
            description = "Returns the binary value of the requested blob as a seekable stream with the "
                    + "appropriate media type.",
            pathParams = {
                    @OpenApiParam(name = BLOB_ID, description = "If the _query_ parameter is provided this _path_ parameter "
                            + "is ignored and the value of the query parameter is used.   "
                            + "Note: the _query_ parameter is necessary for id's that contain '/' or other special "
                            + "characters. This is due to limitations in path pattern matching. "
                            + "We will likely add support for encoding the ID in the path in the future. For now use the id field for those IDs. "
                            + "Client libraries should detect slashes and choose the appropriate field. \"ignored\" is suggested for the path endpoint."),
            },
            queryParams = {
                    @OpenApiParam(name = OFFICE, description = "Specifies the owning office."),
                    @OpenApiParam(name = BLOB_ID, description = "If this _query_ parameter is provided the id _path_ parameter "
                            + "is ignored and the value of the query parameter is used.   "
                            + "Note: this query parameter is necessary for id's that contain '/' or other special "
                            + "characters. This is due to limitations in path pattern matching. "
                            + "We will likely add support for encoding the ID in the path in the future. For now use the id field for those IDs. "
                            + "Client libraries should detect slashes and choose the appropriate field. \"ignored\" is suggested for the path endpoint."),
                    @OpenApiParam(name = DOWNLOAD, type = Boolean.class,
                            description = DOWNLOAD_DESCRIPTION),
            },
            responses = {
                    @OpenApiResponse(status = STATUS_200,
                            description = "Returns requested blob.",
                            content = {
                                    @OpenApiContent(type = "application/octet-stream", from = byte[].class)
                            })
            },
            security = @OpenApiSecurity(name = OpenApiSchemeProcessor.ANONYMOUS_ALLOWED),
            tags = {TAG},
            path = "/blobs/{" + BLOB_ID + "}"
    )
    @Override
    public void getOne(@NotNull Context ctx, @NotNull String blobId) {
        String office = ctx.queryParam(OFFICE);
        ctx.attribute(OFFICE, office);
        super.getOne(ctx, blobId);
    }

    @OpenApi(
            description = "Create new Blob",
            requestBody = @OpenApiRequestBody(
                    content = {
                            @OpenApiContent(from = Blob.class, type = Formats.JSONV2)
                    },
                    required = true),
            queryParams = {
                    @OpenApiParam(name = FAIL_IF_EXISTS, type = Boolean.class,
                            description = "Create will fail if provided ID already exists. Default: true")
            },
            methods = HttpMethod.POST,
            tags = {TAG},
            path = "/blobs"
    )
    @Override
    public void create(@NotNull Context ctx) {
        super.create(ctx);
    }

    @OpenApi(
            description = "Update an existing Blob",
            pathParams = {
                    @OpenApiParam(name = BLOB_ID, description = "The blob identifier to be updated"),
            },
            requestBody = @OpenApiRequestBody(
                    content = {
                            @OpenApiContent(from = Blob.class, type = Formats.JSONV2),
                            @OpenApiContent(from = Blob.class, type = Formats.JSON)
                    },
                    required = true),
            queryParams = {
                    @OpenApiParam(name = BLOB_ID, description = "If this _query_ parameter is provided the id _path_ parameter "
                            + "is ignored and the value of the query parameter is used.   "
                            + "Note: this query parameter is necessary for id's that contain '/' or other special "
                            + "characters. This is due to limitations in path pattern matching. "
                            + "We will likely add support for encoding the ID in the path in the future. For now use the id field for those IDs. "
                            + "Client libraries should detect slashes and choose the appropriate field. \"ignored\" is suggested for the path endpoint."),
            },
            methods = HttpMethod.PATCH,
            tags = {TAG},
            path = "/blobs/{" + BLOB_ID + "}"
    )
    @Override
    public void update(@NotNull Context ctx, @NotNull String blobId) {
        super.update(ctx, blobId);
    }

    @OpenApi(
            description = "Deletes requested blob",
            pathParams = {
                    @OpenApiParam(name = BLOB_ID, description = "The blob identifier to be deleted"),
            },
            queryParams = {
                    @OpenApiParam(name = OFFICE, required = true, description = "Specifies the "
                            + "owning office of the blob to be deleted"),
                    @OpenApiParam(name = BLOB_ID, description = "If this _query_ parameter is provided the id _path_ parameter "
                            + "is ignored and the value of the query parameter is used.   "
                            + "Note: this query parameter is necessary for id's that contain '/' or other special "
                            + "characters. This is due to limitations in path pattern matching. "
                            + "We will likely add support for encoding the ID in the path in the future. For now use the id field for those IDs. "
                            + "Client libraries should detect slashes and choose the appropriate field. \"ignored\" is suggested for the path endpoint."),
            },
            methods = HttpMethod.DELETE,
            tags = {TAG},
            path = "/blobs/{" + BLOB_ID + "}"
    )
    @Override
    public void delete(@NotNull Context ctx, @NotNull String blobId) {
        String office = requiredParam(ctx, OFFICE);
        ctx.attribute(OFFICE, office);
        super.delete(ctx, blobId);
    }
}
