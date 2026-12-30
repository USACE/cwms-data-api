package cwms.cda.api;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import cwms.cda.data.dto.Blob;
import cwms.cda.formatters.Formats;
import cwms.cda.formatters.json.JsonV2;
import fixtures.TestAccounts;
import io.restassured.filter.log.LogDetail;
import io.restassured.response.Response;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.stream.Stream;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@Tag("integration")
public class BlobControllerTestIT extends DataApiTestIT {

    public static final String SPK = "SPK";
    private static final String EXISTING_BLOB_ID = "TEST_BLOBIT2";
    private static final String EXISTING_BLOB_VALUE = "test value";

    @BeforeAll
    static void setup() throws Exception {
        createExistingBlob();
    }


    static void createExistingBlob() throws Exception
    {
        String origDesc = "test description";
        byte[] origBytes = EXISTING_BLOB_VALUE.getBytes();

        String mediaType = "application/octet-stream";
        Blob blob = new Blob(SPK, EXISTING_BLOB_ID, origDesc, mediaType, origBytes);
        ObjectMapper om = JsonV2.buildObjectMapper();
        String serializedBlob = om.writeValueAsString(blob);
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.JSONV2)
            .body(serializedBlob)
            .header("Authorization",user.toHeaderValue())
            .queryParam(Controllers.OFFICE,SPK)
            .queryParam(Controllers.FAIL_IF_EXISTS,false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/blobs/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
    }

    @ParameterizedTest
    @ValueSource(strings = { "/blobs/", "/v2/blobs/SPK/" })
    void test_getOne_not_found(String path) {
        String blobId = "TEST";
        String urlencoded = URLEncoder.encode(blobId, StandardCharsets.UTF_8);

        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSONV2)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path + urlencoded)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }


    @ParameterizedTest
    @ValueSource(strings = { "/blobs/", "/v2/blobs/SPK/" })
    void test_create_getOne(String path)
    {
        /* There is an issue with how javalin handles / in the path that are actually part
        of the object name (NOTE: good candidate for actually having a GUID or other "code"
        as part of the path and the actual name as a query parameter.
        */

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .accept(Formats.JSONV2)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path + EXISTING_BLOB_ID)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(is(EXISTING_BLOB_VALUE));
    }

    @ParameterizedTest
    @ValueSource(strings = { "/blobs/", "/v2/blobs/SPK/" })
    void test_blob_get_one_default(String path)
    {
        given()
            .log()
            .ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path + EXISTING_BLOB_ID)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(is(EXISTING_BLOB_VALUE));
    }

    @ParameterizedTest
    @ValueSource(strings = { "/blobs/", "/v2/blobs/SPK/" })
    void test_blob_range(String path)
    {
        // We can now do Range requests!
        // Our example blob above has a value "test value"

        // If we ask for byte 0 to the _end_ that is like a normal request for the whole file, we should get "test value"
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .header("Range", " bytes=0-")
        .when()
            .get(path + EXISTING_BLOB_ID)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_PARTIAL_CONTENT))
            .body( is(EXISTING_BLOB_VALUE));

        // Our test value is 10 bytes so if we ask for 0-9 we should get the whole value
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .header("Range", " bytes=0-9")
        .when()
            .get(path + EXISTING_BLOB_ID)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_PARTIAL_CONTENT))
            .body( is(EXISTING_BLOB_VALUE));

        // If we ask for byte 3 to the end we should get "t value"
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .header("Range", " bytes=3-")
        .when()
            .get(path + EXISTING_BLOB_ID)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_PARTIAL_CONTENT))
            .body( is("t value"));

        // If we ask for byte 3 to 7 we should get "t val"
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .header("Range", " bytes=3-7")
        .when()
            .get(path + EXISTING_BLOB_ID)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_PARTIAL_CONTENT))
            .body( is("t val"));

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .header("Range", "bytes=100-")
        .when()
            .get(path + EXISTING_BLOB_ID)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_REQUESTED_RANGE_NOT_SATISFIABLE))
            .header("Content-Range", "bytes */" + EXISTING_BLOB_VALUE.length());
    }

    @ParameterizedTest
    @ValueSource(strings = {"/blobs/", "/v2/blobs/SPK/"})
    void testCreateUpdateDelete(String path) throws Exception
    {
        String blobId = "TEST_BLOBIT_ID";
        String blobValue = "testing value";
        String origDesc = "testing description";
        byte[] origBytes = blobValue.getBytes();

        String mediaType = "application/octet-stream";
        Blob blob = new Blob(SPK, blobId, origDesc, mediaType, origBytes);
        ObjectMapper om = JsonV2.buildObjectMapper();
        String serializedBlob = om.writeValueAsString(blob);
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        // Store new blob
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.JSONV2)
            .body(serializedBlob)
            .header("Authorization", user.toHeaderValue())
            .queryParam(Controllers.OFFICE, SPK)
            .queryParam(Controllers.FAIL_IF_EXISTS,false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post(path)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        // retrieve blob, assert value matches expected
        given()
            .log()
            .ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path + blobId)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(is(blobValue));

        // update blob
        String newDescription = "new description";
        String newBlobValue = "new blob value";
        byte[] newBlobBytes = newBlobValue.getBytes();
        blob = new Blob(SPK, blobId, newDescription, mediaType, newBlobBytes);
        serializedBlob = om.writeValueAsString(blob);

        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.JSONV2)
            .body(serializedBlob)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch(path + blobId)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));

        // retrieve blob, assert value matches expected
        given()
            .log()
            .ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path + blobId)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(is(newBlobValue));

        // delete blob
        given()
            .log()
            .ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .header("Authorization", user.toHeaderValue())
        .when()
            .delete(path + blobId)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));

        // retrieve blob, assert not found
        given()
            .log()
            .ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path + blobId)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }

    @ParameterizedTest
    @ValueSource(strings = {"/blobs/", "/v2/blobs/SPK/"})
    void testIdCase(String path) throws Exception
    {
        String blobId = "test_blob_id_case";
        String blobValue = "testing value";
        String origDesc = "testing description";
        byte[] origBytes = blobValue.getBytes();

        String mediaType = "application/octet-stream";
        Blob blob = new Blob(SPK, blobId, origDesc, mediaType, origBytes);
        ObjectMapper om = JsonV2.buildObjectMapper();
        String serializedBlob = om.writeValueAsString(blob);
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        // Store new blob
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.JSONV2)
            .body(serializedBlob)
            .header("Authorization", user.toHeaderValue())
            .queryParam(Controllers.OFFICE, SPK)
            .queryParam(Controllers.FAIL_IF_EXISTS,false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post(path)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        // retrieve blob, assert value matches expected
        given()
            .log()
            .ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path + blobId)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(is(blobValue));

        // delete blob
        given()
            .log()
            .ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .header("Authorization", user.toHeaderValue())
        .when()
            .delete(path + blobId)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));

        // retrieve blob, assert not found
        given()
            .log()
            .ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path + blobId)
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }

    @ParameterizedTest
    @MethodSource("provideBlobGetAllArgs")
    void test_blob_get_all_default_alias(GetAllTest test, String path)
    {
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(test._accept)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(path)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .contentType(is(test._expectedContentType));
    }

    private static Stream<Arguments> provideBlobGetAllArgs() {
        return Stream.of(GetAllTest.values())
            .flatMap(test -> Stream.of("/blobs/", String.format("/v2/blobs/%s/", SPK))
                .map(version -> Arguments.of(test, version)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"/blobs/", "/v2/blobs/SPK/"})
    void test_create_too_long_name(String path) throws Exception
    {
        String blobId = RandomStringUtils.randomAlphabetic(300);
        String blobValue = "test value";
        String origDesc = "test description";
        byte[] origBytes = blobValue.getBytes();

        String mediaType = "application/octet-stream";
        Blob blob = new Blob(SPK, blobId, origDesc, mediaType, origBytes);
        ObjectMapper om = JsonV2.buildObjectMapper();
        String serializedBlob = om.writeValueAsString(blob);
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.JSONV2)
            .body(serializedBlob)
            .header("Authorization",user.toHeaderValue())
            .queryParam("office",SPK)
            .queryParam("fail-if-exists",false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post(path)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST))
            .body("message", containsString("One or more provided values exceeds the maximum length for the parameter."));
    }


    @ParameterizedTest
    @ValueSource(strings = {"/blobs/", "/v2/blobs/SPK/"})
    void test_pagination_works(String path) {
        int count = 11;
        String prefix = "test_blob_pagination_";
        assertTimeout(Duration.ofMinutes(5), () -> {

            createBlobs(count, prefix);

            final int pageSize = 5;
            Response initialResponse =
                    given()
                        .log()
                        .ifValidationFails(LogDetail.ALL, true)
                        .queryParam(Controllers.OFFICE, SPK)
                        .queryParam(Controllers.PAGE_SIZE, pageSize)
                        .queryParam(Controllers.LIKE, prefix + ".+")
                    .when()
                        .get(path)
                    .then()
                        .log().ifValidationFails(LogDetail.ALL, true)
                    .assertThat()
                        .statusCode(is(HttpServletResponse.SC_OK))
                        .extract().response();

            String nextPage = initialResponse.path("next-page");
            assertNotNull(nextPage, "Expected a next page to be returned");
            int totalRetrieved = initialResponse.path("blobs.size()");
            assertEquals(pageSize, totalRetrieved, "Expected the first page to return the configured page size");

            do {
                Response pageN =
                        given()
                            .log()
                            .ifValidationFails(LogDetail.ALL, true)
                            .queryParam(Controllers.OFFICE, SPK)
                            .queryParam("page", nextPage)
                        .when()
                            .get(path)
                        .then()
                            .log().ifValidationFails(LogDetail.ALL, true)
                        .assertThat()
                            .statusCode(is(HttpServletResponse.SC_OK))
                            .extract().response();

                nextPage = pageN.path("next-page");
                int pageTotal = pageN.path("blobs.size()");
                assertTrue(pageTotal <= pageSize, "Expected the page to return no more than the configured page size. Expected " + pageTotal + "<=" + pageSize);

                totalRetrieved += pageTotal;
            } while( nextPage != null );

            assertTrue(totalRetrieved > pageSize, "Expected more than one page of blobs");
            assertEquals(count, totalRetrieved, "Expected to retrieve the blobs we created. ");


        }, "Blobs retrieval got stuck; possibly in endless loop");
    }

    private static void createBlobs(int count, String prefix) throws JsonProcessingException {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String mediaType = "application/octet-stream";
        ObjectMapper om = JsonV2.buildObjectMapper();
        for( int i = 0; i < count; i++ ) {
            String testValue = "test value " + i ;
            Blob blob = new Blob(SPK, prefix + i, "test blob number "+i, mediaType, testValue.getBytes() );
            String serializedBlob = om.writeValueAsString(blob);
            given()
                    .log().ifValidationFails(LogDetail.ALL,true)
                    .contentType(Formats.JSONV2)
                    .body(serializedBlob)
                    .header("Authorization",user.toHeaderValue())
                    .queryParam("office",SPK)
                    .queryParam("fail-if-exists",false)
                    .when()
                    .redirects().follow(true)
                    .redirects().max(3)
                    .post("/blobs/")
                    .then()
                    .log().ifValidationFails(LogDetail.ALL,true)
                    .assertThat()
                    .statusCode(is(HttpServletResponse.SC_CREATED));
        }
    }

    //---------------------//
    // V2 Only tests below //
    //---------------------//

    @Test
    void testCreateMultipartFormData() {
        String blobId = "TEST_BLOBIT_CREATE_MULTIPART_ID";
        String description = "multipart create description";
        String blobValue = "multipart create blob value";
        String mediaType = "application/octet-stream";
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .header("Authorization", user.toHeaderValue())
            .contentType(Formats.MULTIPART_FORM_DATA)
            .queryParam(Controllers.FAIL_IF_EXISTS, false)
            .multiPart("office-id", SPK)
            .multiPart("id", blobId)
            .multiPart("description", description)
            .multiPart("media-type-id", mediaType)
            .multiPart("value", "blob.bin", blobValue.getBytes(), mediaType)
        .when()
            .post(String.format("/v2/blobs/%s/", SPK))
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(String.format("/v2/blobs/%s/%s/", SPK, blobId))
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(is(blobValue));

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .header("Authorization", user.toHeaderValue())
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .delete(String.format("/v2/blobs/%s/%s", SPK, blobId))
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
    }

    @Test
    void testUpdateMultipartFormData() throws Exception
    {
        String blobId = "TEST_BLOBIT_MULTIPART_ID";
        String blobValue = "initial value";
        String origDesc = "testing description";
        byte[] origBytes = blobValue.getBytes();

        String mediaType = "application/octet-stream";
        Blob blob = new Blob(SPK, blobId, origDesc, mediaType, origBytes);
        ObjectMapper om = JsonV2.buildObjectMapper();
        String serializedBlob = om.writeValueAsString(blob);
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV2)
            .body(serializedBlob)
            .header("Authorization", user.toHeaderValue())
            .queryParam(Controllers.OFFICE, SPK)
            .queryParam(Controllers.FAIL_IF_EXISTS, false)
        .when()
            .post(String.format("/v2/blobs/%s/", SPK))
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        String newDescription = "multipart description";
        String newBlobValue = "multipart blob value";

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .header("Authorization", user.toHeaderValue())
            .contentType("multipart/form-data")
            .multiPart("office-id", SPK)
            .multiPart("id", blobId)
            .multiPart("description", newDescription)
            .multiPart("media-type-id", mediaType)
            .multiPart("value", "blob.bin", newBlobValue.getBytes(), mediaType)
        .when()
            .patch(String.format("/v2/blobs/%s/%s/", SPK, blobId))
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get(String.format("/v2/blobs/%s/%s/", SPK, blobId))
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(is(newBlobValue));

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .header("Authorization", user.toHeaderValue())
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .delete(String.format("/v2/blobs/%s/%s", SPK, blobId))
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
    }

    enum GetAllTest
    {
        DEFAULT(Formats.DEFAULT, Formats.JSONV2),
        JSON(Formats.JSON, Formats.JSONV2),
        JSONV2(Formats.JSONV2, Formats.JSONV2),
        ;
        final String _accept;
        final String _expectedContentType;

        GetAllTest(String accept, String expectedContentType)
        {
            _accept = accept;
            _expectedContentType = expectedContentType;
        }
    }
}
