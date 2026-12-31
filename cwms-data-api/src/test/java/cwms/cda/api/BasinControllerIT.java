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

import cwms.cda.api.enums.Nation;
import cwms.cda.data.dao.DeleteRule;
import cwms.cda.data.dao.LocationsDao;
import cwms.cda.data.dao.LocationsDaoFactory;
import cwms.cda.data.dao.basin.BasinDao;
import cwms.cda.data.dto.Location;
import cwms.cda.data.dto.CwmsId;
import cwms.cda.data.dto.basin.Basin;
import cwms.cda.formatters.Formats;
import cwms.cda.formatters.json.JsonV1;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import fixtures.CwmsDataApiSetupCallback;
import fixtures.TestAccounts;
import io.restassured.filter.log.LogDetail;
import mil.army.usace.hec.test.database.CwmsDatabaseContainer;
import org.jooq.DSLContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static cwms.cda.api.Controllers.*;
import static cwms.cda.security.ApiKeyIdentityProvider.AUTH_HEADER;

import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static cwms.cda.data.dao.DaoTest.getDslContext;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

@Tag("integration")
class BasinControllerIT extends DataApiTestIT
{
	private static final String OFFICE = "SWT";
	private static final Basin BASIN;
	private static final Basin BASIN_CONNECT;
	private static final String OFFICE_ID = "office-id";
	private static final String MESSAGE = "message";
	private static final String IDENTIFIER = "identifier";
	static {
		try {
			BASIN = new Basin.Builder()
					.withBasinId(new CwmsId.Builder()
							.withName("TEST_BASIN_LOCATION")
							.withOfficeId(OFFICE)
							.build())
					.withSortOrder(1.0)
					.withTotalDrainageArea(1000.0)
					.withContributingDrainageArea(500.0)
					.withAreaUnit("mi2")
					.build();

			BASIN_CONNECT = new Basin.Builder()
					.withBasinId(new CwmsId.Builder()
							.withName("TEST_BASIN_LOCATION_2")
							.withOfficeId(OFFICE)
							.build())
					.withSortOrder(2.0)
					.withTotalDrainageArea(2000.0)
					.withContributingDrainageArea(750.0)
					.withAreaUnit("mi2")
					.build();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@BeforeAll
	static void setup() throws Exception {
		CwmsDatabaseContainer<?> databaseLink = CwmsDataApiSetupCallback.getDatabaseLink();
		databaseLink.connection(c -> {
			DSLContext ctx = getDslContext(c, OFFICE);
			BasinDao basinDao = new BasinDao(ctx);
   LocationsDao locationsDao = LocationsDaoFactory.getLocationsDao(ctx);
			Location loc = new Location.Builder(BASIN.getBasinId().getOfficeId(), BASIN.getBasinId().getName())
					.withStateInitial("CA")
					.withNation(Nation.US)
					.withLocationKind("BASIN")
					.withCountyName("Sacramento")
					.withLatitude(38.5)
					.withLongitude(-121.5)
					.withElevation(0.0)
					.withTimeZoneName(ZoneId.of("UTC"))
					.withHorizontalDatum("WGS84")
					.withActive(true)
					.withNearestCity("Davis")
					.build();
			Location loc2 = new Location.Builder(BASIN_CONNECT.getBasinId().getOfficeId(),
				BASIN_CONNECT.getBasinId().getName())
					.withStateInitial("CO")
					.withNation(Nation.US)
					.withLocationKind("BASIN")
					.withCountyName("Douglas")
					.withLatitude(45.5)
					.withLongitude(-150.9)
					.withElevation(0.0)
					.withTimeZoneName(ZoneId.of("UTC"))
					.withHorizontalDatum("WGS84")
					.withActive(true)
					.withNearestCity("Denver")
					.build();
			try {
				locationsDao.storeLocation(loc, false);
				locationsDao.storeLocation(loc2, false);
				basinDao.storeBasin(BASIN_CONNECT);
			} catch (IOException e) {
				throw new RuntimeException(e);
			}
		}, CwmsDataApiSetupCallback.getWebUser());


	}

	@AfterAll
	static void tearDown() throws Exception {
		CwmsDatabaseContainer<?> databaseLink = CwmsDataApiSetupCallback.getDatabaseLink();
		databaseLink.connection(c -> {
			DSLContext ctx = getDslContext(c, OFFICE);
   LocationsDao locationsDao = LocationsDaoFactory.getLocationsDao(ctx);
			BasinDao basinDao = new BasinDao(ctx);
			locationsDao.deleteLocation(BASIN.getBasinId().getName(), OFFICE, true);
			basinDao.deleteBasin(BASIN_CONNECT.getBasinId(), DeleteRule.DELETE_ALL);
			locationsDao.deleteLocation(BASIN_CONNECT.getBasinId().getName(), OFFICE, true);
		}, CwmsDataApiSetupCallback.getWebUser());
	}

	@Test
	void test_get_create_delete() {

		// Test structure:
		// Create Basin
		// Retrieve Basin, assert that it exists
		// Delete Basin
		// Retrieve Basin, assert that it does not exist

		TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
		String json = Formats.format(Formats.parseHeader(Formats.JSON, Basin.class), BASIN);

		// Create basin
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.contentType(Formats.JSONV1)
			.body(json)
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.post("basins/")
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_CREATED))
			.body(OFFICE_ID, equalTo(BASIN.getBasinId().getOfficeId()))
			.body(MESSAGE, equalTo("Basin successfully stored to CWMS."))
			.body(IDENTIFIER, equalTo(BASIN.getBasinId().getName()))
		;

		if(BASIN.getParentBasinId() != null && BASIN.getPrimaryStreamId() != null){
			// Retrieve basin and assert that it exists
			given()
				.log().ifValidationFails(LogDetail.ALL, true)
				.accept(Formats.JSONV1)
				.queryParam(Controllers.OFFICE, OFFICE)
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("basins/" + BASIN.getBasinId().getName())
			.then()
				.log().ifValidationFails(LogDetail.ALL, true)
			.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.body("basin-id[0].name", equalTo(BASIN.getBasinId().getName()))
				.body("basin-id[0].office-id", equalTo(BASIN.getBasinId().getOfficeId()))
				.body("[0].sort-order", equalTo(BASIN.getSortOrder().floatValue()))
				.body("[0].area-unit", equalTo(BASIN.getAreaUnit()))
				.body("[0].total-drainage-area", equalTo(BASIN.getTotalDrainageArea().floatValue()))
				.body("[0].contributing-drainage-area", equalTo(BASIN.getContributingDrainageArea().floatValue()))
				.body("parent-basin-id[0].name", equalTo(BASIN.getParentBasinId().getName()))
				.body("parent-basin-id[0].office-id", equalTo(BASIN.getParentBasinId().getOfficeId()))
				.body("primary-stream-id[0].name", equalTo(BASIN.getPrimaryStreamId().getName()))
				.body("primary-stream-id[0].office-id", equalTo(BASIN.getPrimaryStreamId().getOfficeId()))
			;
		} else if (BASIN.getPrimaryStreamId() != null) {
			// Retrieve basin and assert that it exists
			given()
				.log().ifValidationFails(LogDetail.ALL, true)
				.accept(Formats.JSONV1)
				.queryParam(Controllers.OFFICE, OFFICE)
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("basins/" + BASIN.getBasinId().getName())
			.then()
				.log().ifValidationFails(LogDetail.ALL, true)
			.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.body("basin-id[0].name", equalTo(BASIN.getBasinId().getName()))
				.body("basin-id[0].office-id", equalTo(BASIN.getBasinId().getOfficeId()))
				.body("[0].sort-order", equalTo(BASIN.getSortOrder().floatValue()))
				.body("[0].area-unit", equalTo(BASIN.getAreaUnit()))
				.body("[0].total-drainage-area", equalTo(BASIN.getTotalDrainageArea().floatValue()))
				.body("[0].contributing-drainage-area", equalTo(BASIN.getContributingDrainageArea().floatValue()))
				.body("primary-stream-id[0].name", equalTo(BASIN.getPrimaryStreamId().getName()))
				.body("primary-stream-id[0].office-id", equalTo(BASIN.getPrimaryStreamId().getOfficeId()))
			;
		} else if (BASIN.getParentBasinId() != null) {
			// Retrieve basin and assert that it exists
			given()
				.log().ifValidationFails(LogDetail.ALL, true)
				.accept(Formats.JSONV1)
				.queryParam(Controllers.OFFICE, OFFICE)
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("basins/" + BASIN.getBasinId().getName())
			.then()
				.log().ifValidationFails(LogDetail.ALL, true)
			.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.body("basin-id[0].name", equalTo(BASIN.getBasinId().getName()))
				.body("basin-id[0].office-id", equalTo(BASIN.getBasinId().getOfficeId()))
				.body("[0].sort-order", equalTo(BASIN.getSortOrder().floatValue()))
				.body("[0].area-unit", equalTo(BASIN.getAreaUnit()))
				.body("[0].total-drainage-area", equalTo(BASIN.getTotalDrainageArea().floatValue()))
				.body("[0].contributing-drainage-area", equalTo(BASIN.getContributingDrainageArea().floatValue()))
				.body("parent-basin-id[0].name", equalTo(BASIN.getParentBasinId().getName()))
				.body("parent-basin-id[0].office-id", equalTo(BASIN.getParentBasinId().getOfficeId()))
			;
		} else {
			// Retrieve basin and assert that it exists
			given()
				.log().ifValidationFails(LogDetail.ALL, true)
				.accept(Formats.JSONV1)
				.queryParam(Controllers.OFFICE, OFFICE)
				.queryParam(UNIT, "mi2")
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("basins/" + BASIN.getBasinId().getName())
			.then()
				.log().ifValidationFails(LogDetail.ALL, true)
			.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.body("basin-id.name", equalTo(BASIN.getBasinId().getName()))
				.body("basin-id.office-id", equalTo(BASIN.getBasinId().getOfficeId()))
				.body("sort-order", equalTo(BASIN.getSortOrder().floatValue()))
				.body("area-unit", equalTo(BASIN.getAreaUnit()))
				.body("total-drainage-area", equalTo(BASIN.getTotalDrainageArea().floatValue()))
				.body("contributing-drainage-area", equalTo(BASIN.getContributingDrainageArea().floatValue()))
			;
		}

		// Delete basin
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.queryParam(Controllers.OFFICE, OFFICE)
			.queryParam(METHOD, DeleteRule.DELETE_ALL.getRule())
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.delete("basins/" + BASIN.getBasinId().getName())
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_OK))
			.body(OFFICE_ID, equalTo(BASIN.getBasinId().getOfficeId()))
			.body(MESSAGE, equalTo("Deleted CWMS Basin"))
			.body(IDENTIFIER, equalTo(BASIN.getBasinId().getName()))
		;

		// Retrieve basin and assert that it does not exist
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.queryParam(Controllers.OFFICE, OFFICE)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.get("basins/" + BASIN.getBasinId().getName())
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_NOT_FOUND))
		;
	}

	@Test
	void test_get_one_bad_units() {
		TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
		// Retrieve basin with bad units
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.queryParam(Controllers.OFFICE, OFFICE)
			.queryParam(UNIT, "F")
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.get("basins/" + BASIN_CONNECT.getBasinId().getName())
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_BAD_REQUEST))
			.body("details.message", equalTo("Cannot convert from unit m2 to unit F"))
		;
	}

	@Test
	void test_update_does_not_exist() {
		String json = Formats.format(Formats.parseHeader(Formats.JSON, Basin.class), BASIN);
		TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
		// Create basin
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.contentType(Formats.JSONV1)
			.queryParam(NAME, "newFakeName")
			.queryParam(Controllers.OFFICE, OFFICE)
			.body(json)
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.patch("basins/oldFakeName")
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_NOT_FOUND))
		;
	}

	@Test
	void test_delete_does_not_exist() {
		TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
		// Delete basin
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.queryParam(Controllers.OFFICE, OFFICE)
			.queryParam(METHOD, DeleteRule.DELETE_ALL.getRule())
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.delete("basins/" + Instant.now().toEpochMilli())
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_NOT_FOUND))
		;
	}

	@Test
	void test_get_all() {

		// Test structure:
		// Create Basin
		// Retrieve all Basins, assert that the created basin is in the list
		// Delete Basin

		TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
		String json = Formats.format(Formats.parseHeader(Formats.JSON, Basin.class), BASIN);

		// Create basin
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.contentType(Formats.JSONV1)
			.body(json)
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.post("basins/")
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_CREATED))
			.body(OFFICE_ID, equalTo(BASIN.getBasinId().getOfficeId()))
			.body(MESSAGE, equalTo("Basin successfully stored to CWMS."))
			.body(IDENTIFIER, equalTo(BASIN.getBasinId().getName()))
		;


		if (BASIN.getParentBasinId() != null && BASIN.getPrimaryStreamId() != null) {
			// Retrieve all basins and assert that the created basin is in the list
			given()
				.log().ifValidationFails(LogDetail.ALL, true)
				.accept(Formats.JSONV1)
				.queryParam(Controllers.OFFICE, OFFICE)
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("basins/")
			.then()
				.log().ifValidationFails(LogDetail.ALL, true)
			.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.body("basin-id[0].name", equalTo(BASIN.getBasinId().getName()))
				.body("basin-id[0].office-id", equalTo(BASIN.getBasinId().getOfficeId()))
				.body("[0].sort-order", equalTo(BASIN.getSortOrder().floatValue()))
				.body("[0].area-unit", equalTo(BASIN.getAreaUnit()))
				.body("[0].total-drainage-area", equalTo(BASIN.getTotalDrainageArea().floatValue()))
				.body("[0].contributing-drainage-area", equalTo(BASIN.getContributingDrainageArea().floatValue()))
				.body("parent-basin-id[0].name", equalTo(BASIN.getParentBasinId().getName()))
				.body("parent-basin-id[0].office-id", equalTo(BASIN.getParentBasinId().getOfficeId()))
				.body("primary-stream-id[0].name", equalTo(BASIN.getPrimaryStreamId().getName()))
				.body("primary-stream-id[0].office-id", equalTo(BASIN.getPrimaryStreamId().getOfficeId()))
			;
		} else if (BASIN.getPrimaryStreamId() != null) {
			// Retrieve all basins and assert that the created basin is in the list
			given()
				.log().ifValidationFails(LogDetail.ALL, true)
				.accept(Formats.JSONV1)
				.queryParam(Controllers.OFFICE, OFFICE)
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("basins/")
			.then()
				.log().ifValidationFails(LogDetail.ALL, true)
			.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.body("basin-id[0].name", equalTo(BASIN.getBasinId().getName()))
				.body("basin-id[0].office-id", equalTo(BASIN.getBasinId().getOfficeId()))
				.body("[0].sort-order", equalTo(BASIN.getSortOrder().floatValue()))
				.body("[0].area-unit", equalTo(BASIN.getAreaUnit()))
				.body("[0].total-drainage-area", equalTo(BASIN.getTotalDrainageArea().floatValue()))
				.body("[0].contributing-drainage-area", equalTo(BASIN.getContributingDrainageArea().floatValue()))
				.body("primary-stream-id[0].name", equalTo(BASIN.getPrimaryStreamId().getName()))
				.body("primary-stream-id[0].office-id", equalTo(BASIN.getPrimaryStreamId().getOfficeId()))
			;
		} else if (BASIN.getParentBasinId() != null) {
			// Retrieve all basins and assert that the created basin is in the list
			given()
				.log().ifValidationFails(LogDetail.ALL, true)
				.accept(Formats.JSONV1)
				.queryParam(Controllers.OFFICE, OFFICE)
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("basins/")
			.then()
				.log().ifValidationFails(LogDetail.ALL, true)
			.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.body("basin-id[0].name", equalTo(BASIN.getBasinId().getName()))
				.body("basin-id[0].office-id", equalTo(BASIN.getBasinId().getOfficeId()))
				.body("[0].sort-order", equalTo(BASIN.getSortOrder().floatValue()))
				.body("[0].area-unit", equalTo(BASIN.getAreaUnit()))
				.body("[0].total-drainage-area", equalTo(BASIN.getTotalDrainageArea().floatValue()))
				.body("[0].contributing-drainage-area", equalTo(BASIN.getContributingDrainageArea().floatValue()))
				.body("parent-basin-id[0].name", equalTo(BASIN.getParentBasinId().getName()))
				.body("parent-basin-id[0].office-id", equalTo(BASIN.getParentBasinId().getOfficeId()))
			;
		} else {
			// Retrieve all basins and assert that the created basin is in the list
			given()
				.log().ifValidationFails(LogDetail.ALL, true)
				.accept(Formats.JSONV1)
				.queryParam(Controllers.OFFICE, OFFICE)
				.queryParam(UNIT, "mi2")
			.when()
				.redirects().follow(true)
				.redirects().max(3)
				.get("basins/")
			.then()
				.log().ifValidationFails(LogDetail.ALL, true)
			.assertThat()
				.statusCode(is(HttpServletResponse.SC_OK))
				.body("basin-id[0].name", equalTo(BASIN.getBasinId().getName()))
				.body("basin-id[0].office-id", equalTo(BASIN.getBasinId().getOfficeId()))
				.body("[0].sort-order", equalTo(BASIN.getSortOrder().floatValue()))
				.body("[0].area-unit", equalTo(BASIN.getAreaUnit()))
				.body("[0].total-drainage-area", equalTo(BASIN.getTotalDrainageArea().floatValue()))
				.body("[0].contributing-drainage-area", equalTo(BASIN.getContributingDrainageArea().floatValue()))
			;
		}

		// Delete basin
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.queryParam(Controllers.OFFICE, OFFICE)
			.queryParam(METHOD, DeleteRule.DELETE_ALL.getRule())
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.delete("basins/" + BASIN.getBasinId().getName())
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_OK))
			.body(OFFICE_ID, equalTo(BASIN.getBasinId().getOfficeId()))
			.body(MESSAGE, equalTo("Deleted CWMS Basin"))
			.body(IDENTIFIER, equalTo(BASIN.getBasinId().getName()))
		;
	}

	@ParameterizedTest
	@ValueSource(strings = { Formats.NAMED_PGJSON, Formats.DEFAULT })
	void test_get_all_connectivity(String format) {
		// Retrieve all basins using legacy getter and assert that the created basin is in the list
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(format)
			.queryParam(Controllers.OFFICE, OFFICE)
			.queryParam(UNIT, "mi2")
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.get("basins/")
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_OK))
			.body("name", equalTo(BASIN_CONNECT.getBasinId().getName()))
		;
	}

	@ParameterizedTest
	@ValueSource(strings = { Formats.NAMED_PGJSON, Formats.DEFAULT })
	void test_get_one_connectivity(String format) {
		// Retrieve basin using legacy getter and assert that the created basin exists
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(format)
			.queryParam(Controllers.OFFICE, OFFICE)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.get("basins/" + BASIN_CONNECT.getBasinId().getName())
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_OK))
			.body("name", equalTo(BASIN_CONNECT.getBasinId().getName()))
		;

	}

	/**
	 * A brand new CWMS location is always created with a location kind of SITE, regardless of
	 * what kind is requested at creation time. Storing a Basin against an existing SITE location
	 * is what actually converts its kind in place. This test exercises that conversion through
	 * the REST API: create a plain SITE location, confirm its kind,
	 * then create a Basin against that same location and confirm the kind changed to BASIN.
	 */
	@Test
	void test_site_location_converts_to_basin() throws Exception {
		TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
		String basinId = "SiteConvertsToBasin";

		Location location = new Location.Builder(basinId, "SITE", ZoneId.of("UTC"),
				38.5613824, -121.7298432, "WGS84", OFFICE)
				.withActive(true)
				.build();
		String locationJson = JsonV1.buildObjectMapper().registerModule(new Jdk8Module())
				.writeValueAsString(location);

		// Create a plain location - the database always stores it with kind SITE
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.contentType(Formats.JSON)
			.body(locationJson)
			.header(AUTH_HEADER, user.toHeaderValue())
			.queryParam(FAIL_IF_EXISTS, false)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.post("/locations")
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_CREATED));

		// Confirm it starts out as SITE
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSON)
			.queryParam(Controllers.OFFICE, OFFICE)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.get("/locations/" + basinId)
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_OK))
			.body("location-kind", equalTo("SITE"));

		Basin basin = new Basin.Builder()
				.withBasinId(new CwmsId.Builder().withName(basinId).withOfficeId(OFFICE).build())
				.withSortOrder(1.0)
				.withTotalDrainageArea(100.0)
				.withAreaUnit("mi2")
				.build();
		String basinJson = Formats.format(Formats.parseHeader(Formats.JSON, Basin.class), basin);

		// Store a Basin against that same, existing SITE location
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.contentType(Formats.JSONV1)
			.body(basinJson)
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.post("basins/")
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_CREATED));

		// Confirm the location's kind was converted to BASIN
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSON)
			.queryParam(Controllers.OFFICE, OFFICE)
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.get("/locations/" + basinId)
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_OK))
			.body("location-kind", equalTo("BASIN"));

		// Cleanup
		given()
			.log().ifValidationFails(LogDetail.ALL, true)
			.accept(Formats.JSONV1)
			.queryParam(Controllers.OFFICE, OFFICE)
			.queryParam(METHOD, DeleteRule.DELETE_ALL.getRule())
			.header(AUTH_HEADER, user.toHeaderValue())
		.when()
			.redirects().follow(true)
			.redirects().max(3)
			.delete("basins/" + basinId)
		.then()
			.log().ifValidationFails(LogDetail.ALL, true)
		.assertThat()
			.statusCode(is(HttpServletResponse.SC_OK));
	}
}