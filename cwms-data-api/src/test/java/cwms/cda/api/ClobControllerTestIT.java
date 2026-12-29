package cwms.cda.api;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;

import com.fasterxml.jackson.databind.ObjectMapper;
import cwms.cda.data.dto.Clob;
import cwms.cda.formatters.Formats;
import cwms.cda.formatters.json.JsonV2;
import fixtures.TestAccounts;
import io.javalin.http.Header;
import io.restassured.filter.log.LogDetail;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import jakarta.servlet.http.HttpServletResponse;

import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

@Tag("integration")
public class ClobControllerTestIT extends DataApiTestIT {

    public static final String SPK = "SPK";

    private static final String EXISTING_CLOB_ID = "TEST/TEST_CLOBIT2";
    private static final String EXISTING_CLOB_VALUE = "test value";
    private static final String EXISTING_CLOB_DESC = "test description";

    @BeforeAll
    static void createExistingClob() throws Exception
    {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        ObjectMapper om = JsonV2.buildObjectMapper();

        Clob clob = new Clob(SPK, EXISTING_CLOB_ID, EXISTING_CLOB_DESC, EXISTING_CLOB_VALUE);
        String serializedClob = om.writeValueAsString(clob);
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSONV2)
            .contentType(Formats.JSONV2)
            .body(serializedClob)
            .header("Authorization",user.toHeaderValue())
            .queryParam("office", clob.getOfficeId())
            .queryParam("fail-if-exists",false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/clobs/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Need to verify that getAll filters to a specific office
        user = TestAccounts.KeyUser.SWT_NORMAL;
        clob = new Clob(user.getOperatingOffice(), EXISTING_CLOB_ID, EXISTING_CLOB_DESC, EXISTING_CLOB_VALUE);
        serializedClob = om.writeValueAsString(clob);
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .accept(Formats.JSONV2)
            .contentType(Formats.JSONV2)
            .body(serializedClob)
            .header("Authorization", user.toHeaderValue())
            .queryParam("office", SPK)
            .queryParam("fail-if-exists", false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/clobs/")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
    }

    @Test
    void test_failIfExists() throws Exception {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        ObjectMapper om = JsonV2.buildObjectMapper();

        Clob clob = new Clob(SPK, EXISTING_CLOB_ID, EXISTING_CLOB_DESC, EXISTING_CLOB_VALUE);
        String serializedClob = om.writeValueAsString(clob);

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .accept(Formats.JSONV2)
            .contentType(Formats.JSONV2)
            .body(serializedClob)
            .header("Authorization", user.toHeaderValue())
            .queryParam("office", clob.getOfficeId())
            .queryParam("fail-if-exists", true) // This time we fail if it already exists
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/clobs/")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(HttpServletResponse.SC_CONFLICT); // Expect 409 Conflict
    }

    @Test
    void test_getOne_notFound() throws UnsupportedEncodingException {
        String clobId = "TEST";
        String urlencoded = URLEncoder.encode(clobId, StandardCharsets.UTF_8);

        given()
        .log().ifValidationFails(LogDetail.ALL, true)
            .accept(Formats.JSONV2)
            .queryParam(Controllers.OFFICE, SPK)
        .when()
            .get("/clobs/" + urlencoded)
        .then()
        .log().ifValidationFails(LogDetail.ALL, true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }

    @Test
    void test_getOne_jsonv2()
	{
        /* There is an issue with how javalin handles / in the path that are actually part
        of the object name (NOTE: good candidate for actually having a GUID or other "code"
        as part of the path and the actual name as a query parameter.
        */

        given()
            .accept(Formats.JSONV2)
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .queryParam(Controllers.CLOB_ID, EXISTING_CLOB_ID)
        .when()
            .get("/clobs/ignored")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", is(SPK))
            .body("id", is(EXISTING_CLOB_ID))
            .body("description", is(EXISTING_CLOB_DESC))
            .body("value", is(EXISTING_CLOB_VALUE));
    }

    @Test
    void test_getOne_plainText_withRange()
    {
        // We can now do Range requests!

        // If we ask for byte 0 to the _end_ that is like a normal request for the whole file, we should get "test value"
        given()
                .accept("text/plain")
                .log().ifValidationFails(LogDetail.ALL, true)
                .queryParam(Controllers.OFFICE, SPK)
                .queryParam(Controllers.CLOB_ID, EXISTING_CLOB_ID)
                .header("Range", " bytes=0-")
                .when()
                .get("/clobs/ignored")
                .then()
                .log().ifValidationFails(LogDetail.ALL,true)
                .assertThat()
                .statusCode(is(HttpServletResponse.SC_PARTIAL_CONTENT))
                .body( is(EXISTING_CLOB_VALUE));

        // Our test value is 10 bytes so if we ask for 0-9 we should get the whole value
        given()
                .accept("text/plain")
                .log().ifValidationFails(LogDetail.ALL, true)
                .queryParam(Controllers.OFFICE, SPK)
                .queryParam(Controllers.CLOB_ID, EXISTING_CLOB_ID)
                .header("Range", " bytes=0-9")
                .when()
                .get("/clobs/ignored")
                .then()
                .log().ifValidationFails(LogDetail.ALL,true)
                .assertThat()
                .statusCode(is(HttpServletResponse.SC_PARTIAL_CONTENT))
                .body( is(EXISTING_CLOB_VALUE));

        // If we ask for byte 3 to the end we should get "t value"
        given()
                .accept("text/plain")
                .log().ifValidationFails(LogDetail.ALL, true)
                .queryParam(Controllers.OFFICE, SPK)
                .queryParam(Controllers.CLOB_ID, EXISTING_CLOB_ID)
                .header("Range", " bytes=3-")
                .when()
                .get("/clobs/ignored")
                .then()
                .log().ifValidationFails(LogDetail.ALL,true)
                .assertThat()
                .statusCode(is(HttpServletResponse.SC_PARTIAL_CONTENT))
                .body( is("t value"));

        // If we ask for byte 3 to 7 we should get "t val"
        given()
                .accept("text/plain")
                .log().ifValidationFails(LogDetail.ALL, true)
                .queryParam(Controllers.OFFICE, SPK)
                .queryParam(Controllers.CLOB_ID, EXISTING_CLOB_ID)
                .header("Range", " bytes=3-7")
                .when()
                .get("/clobs/ignored")
                .then()
                .log().ifValidationFails(LogDetail.ALL,true)
                .assertThat()
                .statusCode(is(HttpServletResponse.SC_PARTIAL_CONTENT))
                .body( is("t val"));


    }

    @Test
    void test_getOne_plain_text()
    {
        given()
            .accept("text/plain")
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .queryParam(Controllers.CLOB_ID, EXISTING_CLOB_ID)
        .when()
            .get("/clobs/ignored")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body( is(EXISTING_CLOB_VALUE));
    }

    @Test
    void test_getAll_specific_office()
    {
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .accept(Formats.JSON)
        .when()
            .get("/clobs/")
            .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("clobs.office-id", hasItem(SPK));

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, TestAccounts.KeyUser.SWT_NORMAL.getOperatingOffice())
            .accept(Formats.JSON)
        .when()
            .get("/clobs/")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("clobs.office-id", hasItem(TestAccounts.KeyUser.SWT_NORMAL.getOperatingOffice()));
    }

    @Test
    void test_id_case() throws Exception {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        ObjectMapper om = JsonV2.buildObjectMapper();
        String clobId = "clob_test_id_case";

        Clob clob = new Clob(SPK, clobId, EXISTING_CLOB_DESC, EXISTING_CLOB_VALUE);
        String serializedClob = om.writeValueAsString(clob);
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSONV2)
            .contentType(Formats.JSONV2)
            .body(serializedClob)
            .header("Authorization",user.toHeaderValue())
            .queryParam("office", clob.getOfficeId())
            .queryParam("fail-if-exists",false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/clobs/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        given()
            .accept(Formats.JSONV2)
            .log().ifValidationFails(LogDetail.ALL, true)
            .queryParam(Controllers.OFFICE, SPK)
            .queryParam(Controllers.CLOB_ID, clobId)
        .when()
            .get("/clobs/ignored")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", is(SPK))
            .body("id", is(clobId.toUpperCase()))
            .body("description", is(EXISTING_CLOB_DESC))
            .body("value", is(EXISTING_CLOB_VALUE));
    }


    @ParameterizedTest
    @EnumSource(GetAllTest.class)
    void test_getAll_aliases(GetAllTest test)
    {
        given()
                .accept("text/plain")
                .log().ifValidationFails(LogDetail.ALL, true)
                .queryParam(Controllers.OFFICE, SPK)
                .accept(test._accept)
            .when()
                .get("/clobs/")
            .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .assertThat()
                .statusCode(is(HttpServletResponse.SC_OK))
                .contentType(is(test._expectedContentType));
    }

    @Test
    void test_create_with_long_name() throws Exception
    {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        ObjectMapper om = JsonV2.buildObjectMapper();

        String invalidClobId = RandomStringUtils.randomAlphabetic(300);

        Clob clob = new Clob(SPK, invalidClobId, EXISTING_CLOB_DESC, EXISTING_CLOB_VALUE);
        String serializedClob = om.writeValueAsString(clob);
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSONV2)
            .contentType(Formats.JSONV2)
            .body(serializedClob)
            .header("Authorization",user.toHeaderValue())
            .queryParam("office", clob.getOfficeId())
            .queryParam("fail-if-exists",false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/clobs/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST))
            .body("message", containsString("One or more provided values exceeds the maximum length for the parameter."));
    }

    @ParameterizedTest
    @CsvSource({
        ", 200",
        "bytes=0-3, 206",
        "bytes=-5, 206",        
        "99999999-, 400",
        "-,400",
    })
    void TestRange(String range, int code) {
        var req = given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.PLAIN)
            .queryParam("office", "CWMS")
            .queryParam("clob-id", "/STANDARD TEXT/A")
            .header("X-Test", "space\r\n");
        if (range != null && !range.isBlank()) {
            req.header(Header.RANGE, range);
        }
        req.when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/clobs/ignored")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(code));
    }

    enum GetAllTest
    {
        DEFAULT(Formats.DEFAULT, Formats.JSONV2),
        JSON(Formats.JSON, Formats.JSONV2),
        JSONV1(Formats.JSONV1, Formats.JSONV1),
        JSONV2(Formats.JSONV2, Formats.JSONV2),
        XML(Formats.XML, Formats.XMLV2),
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
