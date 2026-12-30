package cwms.cda.api;

import static cwms.cda.api.Controllers.DOWNLOAD;

import com.google.common.flogger.FluentLogger;
import cwms.cda.api.errors.CdaError;
import cwms.cda.data.dao.StreamConsumer;
import io.javalin.http.ContentType;
import io.javalin.http.Context;
import io.javalin.http.Header;
import io.javalin.http.HttpStatus;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.LongConsumer;
import org.apache.commons.io.IOUtils;

public class RangeRequestUtil {
    private static final Set<String> UNSANDBOXED_TYPES = Set.of(
            ContentType.APPLICATION_PDF.getMimeType(),
            ContentType.IMAGE_PNG.getMimeType(),
            ContentType.IMAGE_JPEG.getMimeType(),
            ContentType.IMAGE_GIF.getMimeType(),
            ContentType.TEXT_PLAIN.getMimeType());
    static FluentLogger logger = FluentLogger.forEnclosingClass();

    private RangeRequestUtil() {
        // utility class
    }

    /**
     * Creates a stored-file response consumer, including missing-file handling.
     * @param ctx the HTTP request context
     * @param onContent receives the content length before the response is written
     * @return a consumer that streams the stored-file response
     */
    public static StreamConsumer storedContentConsumer(Context ctx, LongConsumer onContent) {
        return (stream, position, mediaType, length) -> {
            if (stream == null) {
                ctx.status(HttpStatus.NOT_FOUND);
                ctx.json(new CdaError("Unable to find blob based on given parameters"));
                return;
            }
            onContent.accept(length);
            seekableStream(ctx, stream, position, mediaType, length);
        };
    }

    public static void seekableStream(Context ctx, InputStream is, String mediaType, long totalBytes)
            throws IOException {
        seekableStream(ctx, is, 0, mediaType, totalBytes);
    }

    /**
     * Streams stored content synchronously so DAO-owned streams remain open until the response is written.
     * If the request has a Range header the first range is served; extra ranges are ignored.
     * @param ctx the HTTP request context
     * @param is the input stream
     * @param isPosition the current position in the input stream
     * @param mediaType the stored content type
     * @param totalBytes the total length of the stored content
     * @throws IOException if reading or writing fails
     */
    public static void seekableStream(Context ctx, InputStream is, long isPosition, String mediaType, long totalBytes)
            throws IOException {
        String rangeHeader = ctx.header(Header.RANGE);
        if (rangeHeader == null) {
            if (isPosition > 0) {
                throw new IllegalArgumentException("Input stream position must be 0 for non-range requests");
            }
            setStoredContentHeaders(ctx, mediaType);
            ctx.header(Header.CONTENT_LENGTH, String.valueOf(totalBytes));
            IOUtils.copyLarge(is, ctx.outputStream(), 0, totalBytes);
            return;
        }

        long[] range = RangeParser.interpret(firstRequestedRange(rangeHeader), totalBytes);
        long from = range[0];
        long length = range[1] - from + 1;
        ctx.status(HttpStatus.PARTIAL_CONTENT);
        ctx.header(Header.CONTENT_RANGE, "bytes " + from + "-" + range[1] + "/" + totalBytes);
        setStoredContentHeaders(ctx, mediaType);
        ctx.header(Header.CONTENT_LENGTH, String.valueOf(length));
        // Skip here rather than through IOUtils, which skips by reading every byte across the network.
        skip(is, from - isPosition);
        IOUtils.copyLarge(is, ctx.outputStream(), 0, length);
    }

    private static long[] firstRequestedRange(String rangeHeader) {
        List<long[]> ranges = RangeParser.parse(rangeHeader);
        if (ranges.size() > 1) {
            // we support range requests but we not currently supporting multiple ranges.
            // Range request are optional so we have choices what to do if multiple ranges are requested:
            // We could return 416 and hope the client figures out to only send one range
            // We could service the first range with 206 and ignore the other ranges
            // We could ignore the range request entirely and return the full body with 200
            // We could implement support for multiple ranges
            logger.atInfo().log("Multiple ranges requested, using first and ignoring additional ranges");
        }
        return ranges.get(0);
    }

    private static void setStoredContentHeaders(Context ctx, String mediaType) {
        ctx.contentType(mediaType);
        ctx.header(Header.ACCEPT_RANGES, "bytes");
        // Match the whole value: browsers may use the last type in "application/pdf, text/html".
        if (mediaType == null || !UNSANDBOXED_TYPES.contains(mediaType.toLowerCase(Locale.ROOT))) {
            ctx.header("Content-Security-Policy", "sandbox");
        }
        if ("true".equalsIgnoreCase(ctx.queryParam(DOWNLOAD))) {
            ctx.header(Header.CONTENT_DISPOSITION, "attachment");
        }
    }

    private static void skip(InputStream is, long toSkip) throws IOException {
        while (toSkip > 0) {
            long skipped = is.skip(toSkip);
            if (skipped <= 0) {
                // skip() may return 0 without being at the end, so check with a read.
                if (is.read() == -1) {
                    throw new EOFException("Range starts beyond end of stream");
                }
                skipped = 1;
            }
            toSkip -= skipped;
        }
    }
}
