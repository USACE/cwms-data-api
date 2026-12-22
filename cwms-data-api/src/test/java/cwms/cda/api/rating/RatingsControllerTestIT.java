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

import static cwms.cda.api.Controllers.*;
import static io.restassured.RestAssured.given;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import cwms.cda.api.DataApiTestIT;
import cwms.cda.data.dao.JooqDao;
import cwms.cda.data.dao.JsonRatingUtils;
import cwms.cda.data.dao.VerticalDatum;
import cwms.cda.formatters.Formats;
import fixtures.TestAccounts;
import hec.data.cwmsRating.io.RatingSetContainer;
import hec.data.cwmsRating.io.RatingSpecContainer;
import io.restassured.filter.log.LogDetail;
import io.restassured.path.xml.XmlPath;
import io.restassured.response.ExtractableResponse;
import io.restassured.response.Response;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Stream;
import mil.army.usace.hec.cwms.rating.io.xml.RatingContainerXmlFactory;
import mil.army.usace.hec.cwms.rating.io.xml.RatingSetContainerXmlFactory;
import mil.army.usace.hec.cwms.rating.io.xml.RatingSpecXmlFactory;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@Tag("integration")
class RatingsControllerTestIT extends DataApiTestIT
{
	static final String EXISTING_LOC = "RatingsControllerTestIT";
    static final String EXISTING_LOC_LONG = "RatingsControlTestLong";
	private static final String EXISTING_SPEC = EXISTING_LOC + ".Stage;Flow.COE.Production";
    private static final String EXISTING_SPEC_LONG = EXISTING_LOC_LONG + ".Stage;Flow.COE.Production";
	private static final String TEMPLATE = "Stage;Flow.COE";
	static final String SPK = "SPK";

	@BeforeAll
	static void beforeAll() throws Exception {
		store(false);
        storeLong();
	}

	@AfterAll
	static void cleanUp()
	{
		TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

		// Delete Template
		given()
				.log().ifValidationFails(LogDetail.ALL,true)
				.contentType(Formats.XMLV2)
				.header("Authorization", user.toHeaderValue())
				.queryParam(OFFICE, SPK)
				.queryParam(METHOD, JooqDao.DeleteMethod.DELETE_ALL)
		.when()
				.redirects().follow(true)
				.redirects().max(3)
				.delete("/ratings/template/" + TEMPLATE)
		.then()
				.log().ifValidationFails(LogDetail.ALL,true)
		.assertThat()
				.statusCode(is(HttpServletResponse.SC_NO_CONTENT));
	}

	static void store(boolean storeTemplate) throws Exception
	{
		//Make sure we always have something.
		createLocationWithVerticalDatum(EXISTING_LOC, true, SPK, VerticalDatum.NAVD88);

		String ratingXml = readResourceFile("cwms/cda/api/Zanesville_Stage_Flow_COE_Production.xml");
		ratingXml = ratingXml.replace("Zanesville", EXISTING_LOC);
		String ratingXml2 = ratingXml.replace("2002-04-09T13:53:01Z", "2016-06-06T00:00:00Z");
		String ratingXml3 = ratingXml.replace("2002-04-09T13:53:01Z", "2085-06-06T00:00:00Z");
		RatingSetContainer container = RatingSetContainerXmlFactory.ratingSetContainerFromXml(ratingXml);
		RatingSetContainer container2 = RatingSetContainerXmlFactory.ratingSetContainerFromXml(ratingXml2);
		RatingSetContainer container3 = RatingSetContainerXmlFactory.ratingSetContainerFromXml(ratingXml3);
		RatingSpecContainer specContainer = container.ratingSpecContainer;
		specContainer.officeId = SPK;
		specContainer.specOfficeId = SPK;
		specContainer.locationId = EXISTING_LOC;
		String specXml = RatingSpecXmlFactory.toXml(specContainer, "", 0, true);
		String templateXml = RatingSpecXmlFactory.toXml(specContainer, "", 0);
		String setXml = RatingContainerXmlFactory.toXml(container, "", 0, true, false);
		String setXml2 = RatingContainerXmlFactory.toXml(container2, "", 0, true, false);
		String setXml3 = RatingContainerXmlFactory.toXml(container3, "", 0, true, false);
		TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

		//Create Template
		given()
			.log().ifValidationFails(LogDetail.ALL,true)
			.contentType(Formats.XMLV2)
			.body(templateXml)
			.header("Authorization", user.toHeaderValue())
			.queryParam(OFFICE, SPK)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.post("/ratings/template")
		.then()
			.assertThat()
			.log().ifValidationFails(LogDetail.ALL,true)
			.statusCode(is(HttpServletResponse.SC_CREATED));

		//Create Spec
		given()
				.log().ifValidationFails(LogDetail.ALL,true)
				.contentType(Formats.XMLV2)
				.body(specXml)
				.header("Authorization", user.toHeaderValue())
				.queryParam(OFFICE, SPK)
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.post("/ratings/spec")
			.then()
				.assertThat()
				.log().ifValidationFails(LogDetail.ALL,true)
				.statusCode(is(HttpServletResponse.SC_CREATED));

		//Create the set
		given()
			.log().ifValidationFails(LogDetail.ALL,true)
			.contentType(Formats.XMLV2)
			.body(setXml)
			.header("Authorization", user.toHeaderValue())
			.queryParam(OFFICE, SPK)
			.queryParam(STORE_TEMPLATE, storeTemplate)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.post("/ratings")
		.then()
			.assertThat()
			.log().ifValidationFails(LogDetail.ALL,true)
			.statusCode(is(HttpServletResponse.SC_CREATED));

		//Create the second set
		given()
			.log().ifValidationFails(LogDetail.ALL,true)
			.contentType(Formats.XMLV2)
			.body(setXml2)
			.header("Authorization", user.toHeaderValue())
			.queryParam(OFFICE, SPK)
			.queryParam(STORE_TEMPLATE, storeTemplate)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.post("/ratings")
		.then()
			.log().ifValidationFails(LogDetail.ALL,true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_CREATED));

		// Create the third set
		given()
			.log().ifValidationFails(LogDetail.ALL,true)
			.contentType(Formats.XMLV2)
			.body(setXml3)
			.header("Authorization", user.toHeaderValue())
			.queryParam(OFFICE, SPK)
			.queryParam(STORE_TEMPLATE, storeTemplate)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.post("/ratings")
		.then()
			.log().ifValidationFails(LogDetail.ALL,true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_CREATED));
	}

    static void storeLong() throws Exception
    {
        //Make sure we always have something.
        createLocationWithVerticalDatum(EXISTING_LOC_LONG, true, SPK, VerticalDatum.NAVD88);

        String ratingXml = readResourceFile("cwms/cda/api/long-rating.xml");
        ratingXml = ratingXml.replace("Zanesville", EXISTING_LOC_LONG);
        String ratingXml2 = ratingXml.replace("2002-04-09T13:53:01Z", "2016-06-06T00:00:00Z");
        String ratingXml3 = ratingXml.replace("2002-04-09T13:53:01Z", "2085-06-06T00:00:00Z");
        RatingSetContainer container = RatingSetContainerXmlFactory.ratingSetContainerFromXml(ratingXml);
        RatingSetContainer container2 = RatingSetContainerXmlFactory.ratingSetContainerFromXml(ratingXml2);
        RatingSetContainer container3 = RatingSetContainerXmlFactory.ratingSetContainerFromXml(ratingXml3);
        RatingSpecContainer specContainer = container.ratingSpecContainer;
        specContainer.officeId = SPK;
        specContainer.specOfficeId = SPK;
        specContainer.locationId = EXISTING_LOC_LONG;
        String specXml = RatingSpecXmlFactory.toXml(specContainer, "", 0, true);
        String templateXml = RatingSpecXmlFactory.toXml(specContainer, "", 0);
        String setXml = RatingContainerXmlFactory.toXml(container, "", 0, true, false);
        String setXml2 = RatingContainerXmlFactory.toXml(container2, "", 0, true, false);
        String setXml3 = RatingContainerXmlFactory.toXml(container3, "", 0, true, false);
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        //Create Template
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.XMLV2)
            .body(templateXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, SPK)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/ratings/template")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Create Spec
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.XMLV2)
            .body(specXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, SPK)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/ratings/spec")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Create the set
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.XMLV2)
            .body(setXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, SPK)
            .queryParam(STORE_TEMPLATE, false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/ratings")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Create the second set
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.XMLV2)
            .body(setXml2)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, SPK)
            .queryParam(STORE_TEMPLATE, false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/ratings")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        // Create the third set
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .contentType(Formats.XMLV2)
            .body(setXml3)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, SPK)
            .queryParam(STORE_TEMPLATE, false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/ratings")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
    }

	@ParameterizedTest
	@EnumSource(GetAllLegacyTest.class)
	void test_getAll_legacy(GetAllLegacyTest test) {
		given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .queryParam(FORMAT, test.queryParam)
		.when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/ratings")
		.then()
		.assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST))
            .body("message", equalTo("Bad Request"))
            .body("source", equalTo("User Input"))
            .body("details.message", equalTo("Invalid format. V1 formats no longer supported: " + test.queryParam));
	}

	@ParameterizedTest
	@EnumSource(GetAllTest.class)
	void test_getAll(GetAllTest test) {
		given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(test.accept)
		.when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/ratings")
		.then()
		.assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK))
            .contentType(is(test.expectedContentType));
	}

	@ParameterizedTest
	@EnumSource(GetOneTest.class)
	void test_getOne(GetOneTest test) {
		given()
				.log().ifValidationFails(LogDetail.ALL,true)
				.accept(test.accept)
				.queryParam(OFFICE, SPK)
		.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("/ratings/" + EXISTING_SPEC)
		.then()
		.assertThat()
				.log().ifValidationFails(LogDetail.ALL,true)
				.statusCode(is(HttpServletResponse.SC_OK))
				.contentType(is(test.expectedContentType));
	}

	@ParameterizedTest
	@EnumSource(GetAllTest.class)
	void test_getAll_NATIVE_units(GetAllTest test)
	{
		given()
			.log().ifValidationFails(LogDetail.ALL,true)
			.accept(test.accept)
			.queryParam(UNIT, "NATIVE")
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.get("/ratings")
		.then()
			.log().ifValidationFails(LogDetail.ALL,true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_OK))
			.contentType(is(test.expectedContentType));
	}

	@Test
	void test_get_one_latest() {
		// get latest json
		ExtractableResponse<Response> response = given()
				.log().ifValidationFails(LogDetail.ALL,true)
				.contentType(Formats.JSONV2)
				.queryParam(OFFICE, SPK)
		.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("/ratings/" + EXISTING_SPEC + "/latest")
		.then()
		.assertThat()
				.log().ifValidationFails(LogDetail.ALL,true)
				.statusCode(is(HttpServletResponse.SC_OK))
				.contentType(is(Formats.JSONV2))
				.extract();

		String effectiveDate = response.path("ratings.simple-rating[0].effective-date");
		if (effectiveDate == null) {
			effectiveDate = response.path("simple-rating.effective-date");
		}
		assertNotNull(effectiveDate);
		assertEquals("2016-06-06T00:00:00Z", effectiveDate);

		// get latest xml
		response = given()
				.log().ifValidationFails(LogDetail.ALL,true)
				.contentType(Formats.XMLV2)
				.queryParam(OFFICE, SPK)
		.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("/ratings/" + EXISTING_SPEC + "/latest")
		.then()
				.log().ifValidationFails(LogDetail.ALL,true)
		.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.contentType(is(Formats.XMLV2))
				.extract();

		effectiveDate = response.path("ratings.simple-rating[0].effective-date");
		if (effectiveDate == null) {
			effectiveDate = response.path("simple-rating.effective-date");
		}
		assertNotNull(effectiveDate);
		assertEquals("2016-06-06T00:00:00Z", effectiveDate);
	}

    @Test
    void get_one_with_content_length() {
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .queryParam(OFFICE, SPK)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/ratings/" + EXISTING_SPEC_LONG)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .header("Content-Length", is("19831"))
            .contentType(is(Formats.JSONV2));
    }

    @ParameterizedTest
    @EnumSource(GetOneTest.class)
    void test_get_one_spec_not_found_returns_404(GetOneTest test) {
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(test.accept)
            .queryParam(OFFICE, SPK)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/ratings/NoSuchLoc.Stage;Flow.Standard.NoSuchSpec")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }

	enum GetOneTest
	{
		DEFAULT(Formats.DEFAULT, Formats.XMLV2),
		XMLV2(Formats.XMLV2, Formats.XMLV2),
		JSONV2(Formats.JSONV2, Formats.JSONV2),
		;

		final String accept;
		final String expectedContentType;

		GetOneTest(String accept, String expectedContentType)
		{
			this.accept = accept;
			this.expectedContentType = expectedContentType;
		}
	}

	enum GetAllLegacyTest
	{
		JSON(Formats.JSON_LEGACY, Formats.JSON),
		XML(Formats.XML_LEGACY, Formats.XML),
		;

		final String queryParam;
		final String expectedContentType;

		GetAllLegacyTest(String queryParam, String expectedContentType)
		{
			this.queryParam = queryParam;
			this.expectedContentType = expectedContentType;
		}
	}

	enum GetAllTest
	{
		DEFAULT(Formats.DEFAULT, Formats.XMLV2),
		XMLV2(Formats.XMLV2, Formats.XMLV2),
		JSONV2(Formats.JSONV2, Formats.JSONV2),
		;

		final String accept;
		final String expectedContentType;

		GetAllTest(String accept, String expectedContentType)
		{
			this.accept = accept;
			this.expectedContentType = expectedContentType;
		}
	}

    @Test
    void test_1206_rating_create_json() throws IOException {
        // example from 1206 but office changed to SPK
        String body = readResourceFile("cwms/cda/api/spk/ratings_ind.json");
        body = body.replace("Barren", EXISTING_LOC);
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        // Create the set
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType(Formats.JSONV2)
                .body(body)
                .header("Authorization", user.toHeaderValue())
                .queryParam(OFFICE, SPK)
            .when()
                .redirects().follow(true)
                .redirects().max(3)
                .post("/ratings")
            .then()
            .assertThat()
                .log().ifValidationFails(LogDetail.ALL,true)
                .statusCode(is(HttpServletResponse.SC_CREATED));
    }

    @Test
    void test_1206_rating_create_xml() throws IOException {
        // example from 1206 but office changed to SPK and converted to xml
        String body = readResourceFile("cwms/cda/api/spk/ratings_ind.xml");
        body = body.replace("Barren", EXISTING_LOC);
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;

        // Create the set
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType(Formats.XMLV2)
                .body(body)
                .header("Authorization", user.toHeaderValue())
                .queryParam(OFFICE, SPK)
            .when()
                .redirects().follow(true)
                .redirects().max(3)
                .post("/ratings")
            .then()
            .assertThat()
                .log().ifValidationFails(LogDetail.ALL,true)
                .statusCode(is(HttpServletResponse.SC_CREATED));
    }

    @Test
    void test_1758_rating_post() throws IOException {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String ratingId = "FSMI.Stage;Flow.EXSA.PRODUCTION";
        ratingId = ratingId.replace("FSMI", EXISTING_LOC);
        String body = readResourceFile("cwms/cda/data/dto/rating/rating_post.json");
        body = body.replace("FSMI", EXISTING_LOC);
        String template = readResourceFile("cwms/cda/api/spk/rating_template.json");

        //Create Template
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType(Formats.JSONV2)
                .body(template)
                .header("Authorization", user.toHeaderValue())
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .post("/ratings/template")
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_CREATED));

        // Create the set
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType(Formats.JSONV2)
                .accept(Formats.JSONV2)
                .body(body)
                .header("Authorization", user.toHeaderValue())
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .post("/ratings")
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_CREATED));

        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .accept(Formats.JSONV2)
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .get("/ratings/" + ratingId)
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_OK))
                .contentType(is(Formats.JSONV2))
                .body("rating-spec.office-id", is(SPK))
                .body("simple-rating.office-id", is(SPK));
    }

    @Test
    void test_1758_rating_post_usgs_stream_rating() throws IOException {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String ratingId = "USGSTEST.Stage;Flow.USGS-EXSA.USGS-NWIS".replace("USGSTEST", EXISTING_LOC);
        // json as returned by GET /ratings
        String body = readResourceFile("cwms/cda/data/dto/rating/rating_post_usgs.json")
                .replace("USGSTEST", EXISTING_LOC);

        // Create the set
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType(Formats.JSONV2)
                .body(body)
                .header("Authorization", user.toHeaderValue())
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .post("/ratings")
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_CREATED));

        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .accept(Formats.JSONV2)
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .get("/ratings/" + ratingId)
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_OK))
                .contentType(is(Formats.JSONV2))
                .body("rating-spec.office-id", is(SPK))
                .body("rating-spec.source-agency", is("USGS"))
                .body("usgs-stream-rating.office-id", is(SPK))
                .body("usgs-stream-rating.rating-spec-id", is(ratingId))
                .body("usgs-stream-rating.units-id", is("ft;cfs"))
                .body("usgs-stream-rating.height-shifts.point.size()", is(2))
                .body("usgs-stream-rating.rating-points.point.size()", is(4));
    }

    @Test
    void test_1758_rating_post_virtual_rating() throws IOException {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String ratingId = "VIRTTEST.Stage;Flow.Virtual.Production".replace("VIRTTEST", EXISTING_LOC);
        // json as returned by GET /ratings, including the source ratings the virtual rating references
        String body = readResourceFile("cwms/cda/data/dto/rating/rating_post_virtual.json")
                .replace("VIRTTEST", EXISTING_LOC);

        // Create the set
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType(Formats.JSONV2)
                .body(body)
                .header("Authorization", user.toHeaderValue())
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .post("/ratings")
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_CREATED));

        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .accept(Formats.JSONV2)
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .get("/ratings/" + ratingId)
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_OK))
                .contentType(is(Formats.JSONV2))
                .body("virtual-rating.office-id", is(SPK))
                .body("virtual-rating.rating-spec-id", is(ratingId))
                .body("virtual-rating.connections", is("R2I1=R1D"))
                .body("virtual-rating.source-ratings.source-rating.size()", is(2));
    }

    @Test
    void test_1758_rating_post_transitional_rating() throws IOException {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String ratingId = "TRANSTEST.Stage;Flow.Transitional.Production".replace("TRANSTEST", EXISTING_LOC);
        // json as returned by GET /ratings, including the source ratings the transitional rating references
        String body = readResourceFile("cwms/cda/data/dto/rating/rating_post_transitional.json")
                .replace("TRANSTEST", EXISTING_LOC);

        // Create the set
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType(Formats.JSONV2)
                .body(body)
                .header("Authorization", user.toHeaderValue())
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .post("/ratings")
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_CREATED));

        String retrieved = given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .accept(Formats.JSONV2)
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .get("/ratings/" + ratingId)
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_OK))
                .contentType(is(Formats.JSONV2))
                .body("transitional-rating.office-id", is(SPK))
                .body("transitional-rating.rating-spec-id", is(ratingId))
                .body("transitional-rating.units-id", is("ft;cfs"))
                // the database normalizes the condition from "I1 GT 20"
                .body("transitional-rating.select.case.when", is("I1 gt 20.0"))
                .body("transitional-rating.select.default", is("R1"))
                .body("transitional-rating.source-ratings.rating-spec-id.size()", is(2))
                .extract()
                .asString();

        // The source rating spec ids in that json keep the whitespace from the rating xml
        // (e.g. "\n    LOC.Stage;Flow.TransSrc.Low\n   "), make sure it can still be stored as is.
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType(Formats.JSONV2)
                .body(retrieved)
                .header("Authorization", user.toHeaderValue())
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .patch("/ratings/" + ratingId)
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_OK));

        // The sources still resolve, so the whitespace wasn't stored with the ids
        given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .accept(Formats.JSONV2)
                .queryParam(OFFICE, SPK)
        .when()
                .redirects().follow(true)
                .redirects().max(3)
                .get("/ratings/" + ratingId)
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
                .statusCode(is(HttpServletResponse.SC_OK))
                .body("transitional-rating.source-ratings.rating-spec-id.element-value.collect { it.trim() }",
                        is(Arrays.asList(EXISTING_LOC + ".Stage;Flow.TransSrc.Low",
                                EXISTING_LOC + ".Stage;Flow.TransSrc.High")));
    }


    @ParameterizedTest(name = "{0} PATCH as {1}")
    @MethodSource("ratingPatchFormats")
    void test_rating_patch_round_trip(RatingPatchFixture fixture, String writeFormat) throws Exception {
        assertPatchRoundTrip(fixture, writeFormat, false);
    }

    @Test
    void test_collection_xml_patch_round_trip() throws Exception {
        assertPatchRoundTrip(RatingPatchFixture.TABULAR, Formats.XMLV2, true);
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV2, Formats.XMLV2})
    void test_export_delete_and_recreate_rating(String format) throws IOException, java.sql.SQLException {
        boolean xml = Formats.XMLV2.equals(format);
        String location = xml ? "RatingExportXml" : "RatingExportJson";
        String ratingId = location + ".Opening-L1,Opening-BP1,Elev;Flow-BP1.Standard.Production";
        createLocationWithVerticalDatum(location, true, SPK, VerticalDatum.NAVD88);
        String fixture = readResourceFile("cwms/cda/api/spk/ratings_ind.xml").replace("Barren", location);
        String authorization = TestAccounts.KeyUser.SPK_NORMAL.toHeaderValue();
        postRatingDocument(fixture, Formats.XMLV2, authorization);
        String exported = getRatingResource("/ratings/{id}", ratingId, format, HttpServletResponse.SC_OK);

        deleteRatingResource("/ratings/spec/{id}", ratingId, authorization);
        getRatingResource("/ratings/{id}", ratingId, format, HttpServletResponse.SC_NOT_FOUND);

        postRatingDocument(exported, format, authorization);
        String restored = getRatingResource("/ratings/{id}", ratingId, format, HttpServletResponse.SC_OK);

        // Normalize only for comparison. The POST above uses the original GET body verbatim.
        ObjectMapper mapper = new ObjectMapper();
        JsonNode originalRating = mapper.readTree(xml ? JsonRatingUtils.xmlToJson(exported) : exported)
                .path("simple-rating");
        JsonNode restoredRating = mapper.readTree(xml ? JsonRatingUtils.xmlToJson(restored) : restored)
                .path("simple-rating");
        assertEquals(ratingId, restoredRating.path("rating-spec-id").asText());
        assertEquals(SPK, restoredRating.path("office-id").asText());
        assertEquals(originalRating.path("effective-date"), restoredRating.path("effective-date"));
        assertEquals(originalRating.path("units-id"), restoredRating.path("units-id"));
        JsonNode originalPoints = originalRating.path("rating-points");
        assertEquals(1, originalPoints.findValues("other-ind").size());
        assertEquals(2, originalPoints.findValue("other-ind").size());
        assertEquals(originalPoints, restoredRating.path("rating-points"));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV2, Formats.XMLV2})
    void test_export_and_recreate_rating_with_template(String format) throws IOException, java.sql.SQLException {
        boolean xml = Formats.XMLV2.equals(format);
        String location = xml ? "RatingReplayXml" : "RatingReplayJson";
        String version = xml ? "ReplayXml" : "ReplayJson";
        String parameters = "Opening-L1,Opening-BP1,Elev;Flow-BP1";
        String templateId = parameters + "." + version;
        String ratingId = location + "." + templateId + ".Production";
        createLocationWithVerticalDatum(location, true, SPK, VerticalDatum.NAVD88);
        String fixture = readResourceFile("cwms/cda/api/spk/ratings_ind.xml")
                .replace("Barren", location)
                .replace("Standard", version);
        String authorization = TestAccounts.KeyUser.SPK_NORMAL.toHeaderValue();
        postRatingDocument(fixture, Formats.XMLV2, authorization);
        assertExportAndRecreate(templateId, ratingId, "simple-rating", format, authorization);
    }

    @ParameterizedTest(name = "{0} export and recreate as {1}")
    @MethodSource("derivedRatingExportFormats")
    void test_export_and_recreate_derived_rating(RatingPatchFixture fixture, String format)
            throws IOException, java.sql.SQLException {
        boolean xml = Formats.XMLV2.equals(format);
        String originalVersion = fixture == RatingPatchFixture.VIRTUAL ? "Virtual" : "Transitional";
        String version = originalVersion + (xml ? "ReplayXml" : "ReplayJson");
        String location = "Replay" + (fixture == RatingPatchFixture.VIRTUAL ? "Virt" : "Trans")
                + (xml ? "Xml" : "Json");
        String templateId = "Stage;Flow." + version;
        String ratingId = location + "." + templateId + ".Production";
        createLocationWithVerticalDatum(location, true, SPK, VerticalDatum.NAVD88);
        String fixtureBody = readResourceFile("cwms/cda/data/dto/rating/" + fixture.file)
                .replace(fixture.location, location)
                .replace("Stage;Flow." + originalVersion, templateId)
                .replace("\"" + originalVersion + "\"", "\"" + version + "\"");
        String authorization = TestAccounts.KeyUser.SPK_NORMAL.toHeaderValue();
        postRatingDocument(fixtureBody, Formats.JSONV2, authorization);

        // The source curves have separate specs and templates and remain available during replay.
        assertExportAndRecreate(templateId, ratingId, fixture.element, format, authorization);
    }

    private static Stream<Arguments> derivedRatingExportFormats() {
        return Stream.of(RatingPatchFixture.VIRTUAL, RatingPatchFixture.TRANSITIONAL).flatMap(fixture ->
                Stream.of(Arguments.of(fixture, Formats.JSONV2), Arguments.of(fixture, Formats.XMLV2)));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV2, Formats.XMLV2})
    void test_export_and_recreate_usgs_rating(String format) throws IOException, java.sql.SQLException {
        boolean xml = Formats.XMLV2.equals(format);
        String location = xml ? "ReplayUsgsXml" : "ReplayUsgsJson";
        String version = xml ? "USGS-ReplayXml" : "USGS-ReplayJson";
        String templateId = "Stage;Flow." + version;
        String ratingId = location + "." + templateId + ".USGS-NWIS";

        createLocationWithVerticalDatum(location, true, SPK, VerticalDatum.NAVD88);
        String fixture = readResourceFile("cwms/cda/data/dto/rating/rating_post_usgs.json")
                .replace("USGSTEST", location)
                .replace("USGS-EXSA", version);
        String authorization = TestAccounts.KeyUser.SPK_NORMAL.toHeaderValue();
        postRatingDocument(fixture, Formats.JSONV2, authorization);
        assertExportAndRecreate(templateId, ratingId, "usgs-stream-rating", format, authorization);
    }

    private static void assertExportAndRecreate(String templateId, String ratingId, String element,
                                                 String format, String authorization) throws IOException {
        String templatePath = "/ratings/template/{id}";
        String specPath = "/ratings/spec/{id}";
        String ratingPath = "/ratings/{id}";
        boolean xml = Formats.XMLV2.equals(format);
        String exported = getRatingResource(ratingPath, ratingId, format, HttpServletResponse.SC_OK);

        deleteRatingResource(specPath, ratingId, authorization);
        deleteRatingResource(templatePath, templateId, authorization);
        getRatingResource(templatePath, templateId, Formats.JSONV2, HttpServletResponse.SC_NOT_FOUND);
        getRatingResource(specPath, ratingId, Formats.JSONV2, HttpServletResponse.SC_NOT_FOUND);
        getRatingResource(ratingPath, ratingId, format, HttpServletResponse.SC_NOT_FOUND);

        postRatingDocument(exported, format, authorization);
        getRatingResource(templatePath, templateId, Formats.JSONV2, HttpServletResponse.SC_OK);
        getRatingResource(specPath, ratingId, Formats.JSONV2, HttpServletResponse.SC_OK);
        String restored = getRatingResource(ratingPath, ratingId, format, HttpServletResponse.SC_OK);

        ObjectMapper mapper = new ObjectMapper();
        JsonNode original = mapper.readTree(xml ? JsonRatingUtils.xmlToJson(exported) : exported);
        JsonNode replayed = mapper.readTree(xml ? JsonRatingUtils.xmlToJson(restored) : restored);
        Function<JsonNode, String> templateKey = template -> template.path("parameters-id").asText()
                + "." + template.path("version").asText();
        assertEquals(findRatingDefinition(original.path("rating-template"), templateId, templateKey),
                findRatingDefinition(replayed.path("rating-template"), templateId, templateKey));
        Function<JsonNode, String> specKey = spec -> spec.path("rating-spec-id").asText();
        JsonNode restoredSpec = findRatingDefinition(replayed.path("rating-spec"), ratingId, specKey);
        assertEquals(templateId, restoredSpec.path("template-id").asText());
        assertEquals(findRatingDefinition(original.path("rating-spec"), ratingId, specKey), restoredSpec);
        JsonNode rating = replayed.path(element);
        JsonNode originalRating = original.path(element);
        assertEquals(ratingId, rating.path("rating-spec-id").asText());
        assertEquals(SPK, rating.path("office-id").asText());
        assertEquals(originalRating.path("units-id"), rating.path("units-id"));
        assertEquals(originalRating.path("effective-date"), rating.path("effective-date"));
        if ("simple-rating".equals(element)) {
            assertEquals(originalRating.path("rating-points"), rating.path("rating-points"));
        } else if ("usgs-stream-rating".equals(element)) {
            assertEquals(4, rating.path("rating-points").findPath("point").size());
            assertEquals(2, rating.path("height-shifts").findPath("point").size());
            assertEquals(originalRating.path("rating-points"), rating.path("rating-points"));
            assertEquals(originalRating.path("height-shifts"), rating.path("height-shifts"));
            assertEquals(originalRating.path("height-offsets"), rating.path("height-offsets"));
        } else {
            String sourceElement = "virtual-rating".equals(element) ? "source-rating" : "rating-spec-id";
            String rules = "virtual-rating".equals(element) ? "connections" : "select";
            assertEquals(2, rating.path("source-ratings").path(sourceElement).size());
            assertEquals(originalRating.path("source-ratings"), rating.path("source-ratings"));
            assertEquals(originalRating.path(rules), rating.path(rules));
        }
    }

    private static JsonNode findRatingDefinition(JsonNode definitions, String id, Function<JsonNode, String> key) {
        Iterable<JsonNode> entries = definitions.isArray() ? definitions : List.of(definitions);
        for (JsonNode entry : entries) {
            if (id.equals(key.apply(entry))) {
                return entry;
            }
        }
        throw new AssertionError("Missing rating definition " + id);
    }

    private static void deleteRatingResource(String path, String id, String authorization) {
        given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .header("Authorization", authorization)
                .queryParam(OFFICE, SPK)
                .queryParam(METHOD, JooqDao.DeleteMethod.DELETE_ALL)
        .when()
                .delete(path, id)
        .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .statusCode(HttpServletResponse.SC_NO_CONTENT);
    }

    private static void postRatingDocument(String body, String format, String authorization) {
        given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .contentType(format)
                .header("Authorization", authorization)
                .queryParam(OFFICE, SPK)
                .body(body)
        .when()
                .post("/ratings")
        .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .statusCode(HttpServletResponse.SC_CREATED);
    }

    private static String getRatingResource(String path, String id, String format, int statusCode) {
        return given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .accept(format)
                .queryParam(OFFICE, SPK)
        .when()
                .get(path, id)
        .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .statusCode(statusCode)
                .extract()
                .asString();
    }

    private void assertPatchRoundTrip(RatingPatchFixture fixture, String writeFormat,
                                       boolean patchFromCollection) throws Exception {
        String location = (patchFromCollection ? "CollectionPatch-" : "RatingPatch-")
                + fixture.name() + (Formats.XMLV2.equals(writeFormat) ? "-XML" : "-JSON");
        createLocationWithVerticalDatum(location, true, SPK, VerticalDatum.NAVD88);
        String ratingId = location + fixture.idSuffix;
        String initialDescription = "Original rating description";
        String updatedDescription = "Updated rating description";

        ObjectMapper mapper = new ObjectMapper();
        JsonNode body = mapper.readTree(readResourceFile("cwms/cda/data/dto/rating/" + fixture.file)
                .replace(fixture.location, location));
        for (JsonNode entry : body.path("ratings").path("ratings")) {
            JsonNode rating = entry.path(fixture.element);
            if (ratingId.equals(rating.path("name").asText())) {
                ObjectNode target = (ObjectNode) rating;
                target.put("description", initialDescription);
                if (fixture == RatingPatchFixture.FORMULA) {
                    target.remove("values");
                    target.put("formula", "I1 * 2");
                }
            }
        }

        String authorization = TestAccounts.KeyUser.SPK_NORMAL.toHeaderValue();

		// First we POST the rating from the resources
        given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .contentType(Formats.JSONV2)
                .header("Authorization", authorization)
                .queryParam(OFFICE, SPK)
                .body(mapper.writeValueAsString(body))
        .when()
                .post("/ratings")
        .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .statusCode(HttpServletResponse.SC_CREATED);

		// Do a GET and assert that the rating has our expectd Description
        String patchBody = patchFromCollection
                ? assertCollectionRating(fixture, ratingId, writeFormat, initialDescription)
                : assertSingleRating(fixture, ratingId, writeFormat, initialDescription);

		// update the description
		patchBody = patchBody.replace(initialDescription, updatedDescription);
        if (patchFromCollection) {
            assertFirstTabularPoint(patchBody, 17, 114000);
            patchBody = patchBody.replaceFirst("<point>\\s*<ind>[^<]+</ind>\\s*<dep>[^<]+</dep>\\s*</point>",
                    "<point><ind>17.25</ind><dep>114250</dep></point>");
        }

		// send the updated body as PATCH
        given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .contentType(writeFormat)
                .header("Authorization", authorization)
                .queryParam(OFFICE, SPK)
                .queryParam(REPLACE_BASE_CURVE, true)
                .body(patchBody)
        .when()
                .patch("/ratings/{rating-id}", ratingId)
        .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .statusCode(HttpServletResponse.SC_OK);

        for (String readFormat : Arrays.asList(Formats.JSONV2, Formats.XMLV2)) {
			// make sure the updated description stuck
            String single = assertSingleRating(fixture, ratingId, readFormat, updatedDescription);
            String collection = assertCollectionRating(fixture, ratingId, readFormat, updatedDescription);
            if (patchFromCollection && Formats.XMLV2.equals(readFormat)) {
                assertFirstTabularPoint(single, 17.25, 114250);
                assertFirstTabularPoint(collection, 17.25, 114250);
            }
        }
    }

    private static void assertFirstTabularPoint(String body, double stage, double discharge) {
        XmlPath xml = new XmlPath(body);
        String point = "ratings.simple-rating.rating-points.point[0]";
        assertEquals(stage, xml.getDouble(point + ".ind"), 0.00001);
        assertEquals(discharge, xml.getDouble(point + ".dep"), 0.00001);
    }

    private static Stream<Arguments> ratingPatchFormats() {
        return Arrays.stream(RatingPatchFixture.values()).flatMap(fixture ->
                Stream.of(Arguments.of(fixture, Formats.JSONV2), Arguments.of(fixture, Formats.XMLV2)));
    }

    private static String assertSingleRating(RatingPatchFixture fixture, String ratingId, String format,
                                             String description) {
        boolean json = Formats.JSONV2.equals(format);
        String path = json ? fixture.element : "ratings." + fixture.element;
        String officePath = json ? ".office-id" : ".@office-id";
        return given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .accept(format)
                .queryParam(OFFICE, SPK)
        .when()
                .get("/ratings/{rating-id}", ratingId)
        .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .statusCode(HttpServletResponse.SC_OK)
                .contentType(format)
                .body(path + officePath, is(SPK))
                .body(path + ".rating-spec-id", is(ratingId))
                .body(path + ".description", is(description))
                .body(path + fixture.detailPath, notNullValue())
                .extract()
                .asString();
    }

    private static String assertCollectionRating(RatingPatchFixture fixture, String ratingId, String format,
                                               String description) {
        boolean json = Formats.JSONV2.equals(format);
        String path = (json ? "ratings.ratings." : "ratings.") + fixture.element;
        return given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .accept(format)
                .queryParam(OFFICE, SPK)
                .queryParam(NAME, ratingId)
                .queryParam(AT, "2000-01-01T00:00:00Z")
                .queryParam(END, "2021-01-01T00:00:00Z")
        .when()
                .get("/ratings")
        .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .statusCode(HttpServletResponse.SC_OK)
                .contentType(format)
                .body(json ? path + ".name" : path + ".rating-spec-id",
                        is(json ? Collections.singletonList(ratingId) : ratingId))
                .body(json ? path + ".office" : path + ".@office-id",
                        is(json ? Collections.singletonList(SPK) : SPK))
                .body(path + ".description", is(json ? Collections.singletonList(description) : description))
                .extract()
                .asString();
    }

    private enum RatingPatchFixture {
        TABULAR("rating_post.json", "FSMI", ".Stage;Flow.EXSA.PRODUCTION", "simple-rating",
                ".rating-points.point[0].ind"),
        FORMULA("rating_post.json", "FSMI", ".Stage;Flow.EXSA.PRODUCTION", "simple-rating", ".formula"),
        USGS("rating_post_usgs.json", "USGSTEST", ".Stage;Flow.USGS-EXSA.USGS-NWIS", "usgs-stream-rating",
                ".height-shifts.point[0].ind"),
        VIRTUAL("rating_post_virtual.json", "VIRTTEST", ".Stage;Flow.Virtual.Production", "virtual-rating",
                ".connections"),
        TRANSITIONAL("rating_post_transitional.json", "TRANSTEST", ".Stage;Flow.Transitional.Production",
                "transitional-rating", ".select.default");

        private final String file;
        private final String location;
        private final String idSuffix;
        private final String element;
        private final String detailPath;

        RatingPatchFixture(String file, String location, String idSuffix, String element, String detailPath) {
            this.file = file;
            this.location = location;
            this.idSuffix = idSuffix;
            this.element = element;
            this.detailPath = detailPath;
        }
    }
}

