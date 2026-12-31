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

package cwms.cda.api;

import static cwms.cda.api.Controllers.*;
import static cwms.cda.data.dao.DaoTest.getDslContext;
import static cwms.cda.security.ApiKeyIdentityProvider.AUTH_HEADER;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

import cwms.cda.api.enums.Nation;
import cwms.cda.data.dao.DeleteRule;
import cwms.cda.data.dao.JooqDao.DeleteMethod;
import cwms.cda.data.dao.LocationsDao;
import cwms.cda.data.dao.LocationsDaoFactory;
import cwms.cda.data.dao.project.ProjectDao;
import cwms.cda.data.dto.Location;
import cwms.cda.data.dto.project.Project;
import cwms.cda.data.dto.watersupply.WaterUser;
import cwms.cda.data.dto.watersupply.WaterUserContract;
import cwms.cda.formatters.ContentType;
import cwms.cda.formatters.Formats;
import cwms.cda.formatters.json.JsonV1;
import fixtures.CwmsDataApiSetupCallback;
import fixtures.TestAccounts;
import io.restassured.filter.log.LogDetail;
import mil.army.usace.hec.test.database.CwmsDatabaseContainer;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.jooq.DSLContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;


@Tag("integration")
class WaterUserControllerTestIT extends DataApiTestIT {
    private static final String OFFICE_ID = "SWT";
    private static final WaterUser WATER_USER;
    private static final String OFFICE_ID_TEXT = "office-id";
    private static final String MESSAGE = "message";
    private static final String IDENTIFIER = "identifier";
    static {
        try (InputStream userStream
                     = WaterUserContract.class.getResourceAsStream("/cwms/cda/api/wateruser.json")) {
            assert userStream != null;
            String contractJson = IOUtils.toString(userStream, StandardCharsets.UTF_8);
            WATER_USER = Formats.parseContent(new ContentType(Formats.JSONV1), contractJson, WaterUser.class);
        } catch(Exception ex) {
            throw new RuntimeException(ex);
        }
    }

    @BeforeAll
    static void setup() throws Exception {
        // Create test location and project
        Location projectLocation = new Location.Builder(WATER_USER.getProjectId())
            .withLocationKind("PROJECT")
            .withTimeZoneName(ZoneId.of("UTC"))
            .withHorizontalDatum("WGS84")
            .withLongitude(78.0)
            .withLatitude(67.9)
            .withVerticalDatum("WGS84")
            .withLongName("TEST CONTRACT LOCATION")
            .withActive(true)
            .withMapLabel("LABEL")
            .withNation(Nation.US)
            .withElevation(456.7)
            .withElevationUnits("m")
            .withPublishedLongitude(78.9)
            .withPublishedLatitude(45.3)
            .withLocationType("PROJECT")
            .withDescription("TEST PROJECT")
            .build();
        Project project = new Project.Builder().withLocation(projectLocation)
            .withFederalCost(BigDecimal.valueOf(123456789))
            .withAuthorizingLaw("NEW LAW")
            .withCostUnit("$")
            .withProjectOwner(WATER_USER.getEntityName())
            .build();

        CwmsDatabaseContainer<?> databaseLink = CwmsDataApiSetupCallback.getDatabaseLink();
        databaseLink.connection(c -> {
            DSLContext ctx = getDslContext(c, OFFICE_ID);
            LocationsDao locationsDao = LocationsDaoFactory.getLocationsDao(ctx);
            ProjectDao projectDao = new ProjectDao(ctx);
            try {
                locationsDao.storeLocation(projectLocation, false);
                projectDao.store(project, true);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }, CwmsDataApiSetupCallback.getWebUser());
    }

    @AfterAll
    static void cleanup() throws Exception {
        CwmsDatabaseContainer<?> databaseLink = CwmsDataApiSetupCallback.getDatabaseLink();
        databaseLink.connection(c -> {
            DSLContext ctx = getDslContext(c, OFFICE_ID);
            LocationsDao locationsDao = LocationsDaoFactory.getLocationsDao(ctx);
            ProjectDao projectDao = new ProjectDao(ctx);
            projectDao.delete(WATER_USER.getProjectId().getOfficeId(), WATER_USER.getProjectId().getName(),
                    DeleteRule.DELETE_ALL);
            locationsDao.deleteLocation(WATER_USER.getProjectId().getName(), WATER_USER.getProjectId().getOfficeId(), true);
        }, CwmsDataApiSetupCallback.getWebUser());
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV1, Formats.DEFAULT})
    void test_create_get_delete_WaterUser(String format) throws Exception {
        // Test Structure
        // 1) Create a WaterUser
        // 2) Get the WaterUser, assert that it exists
        // 3) Delete the WaterUser
        // 4) Get the WaterUser, assert that it does not exist

        TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(WATER_USER);

        // create WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(format)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName() + "/water-user")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
            .body(OFFICE_ID_TEXT, equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body(MESSAGE, equalTo("Water user successfully stored to CWMS."))
            .body(IDENTIFIER, equalTo(WATER_USER.getEntityName()))
        ;

        // get WaterUser, assert that it is correct
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(format)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(LOCATION_ID, WATER_USER.getProjectId().getName())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + WATER_USER.getEntityName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("entity-name", equalTo(WATER_USER.getEntityName()))
            .body("project-id.name", equalTo(WATER_USER.getProjectId().getName()))
            .body("project-id.office-id", equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body("water-right", equalTo(WATER_USER.getWaterRight()))
        ;

        // delete WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(LOCATION_ID, WATER_USER.getProjectId().getName())
            .queryParam(METHOD, DeleteMethod.DELETE_ALL)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + WATER_USER.getEntityName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(OFFICE_ID_TEXT, equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body(MESSAGE, equalTo("Water user deleted successfully."))
            .body(IDENTIFIER, equalTo(WATER_USER.getEntityName()))
        ;

        // get water user and assert that it does not exist
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(format)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(LOCATION_ID, WATER_USER.getProjectId().getName())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + WATER_USER.getEntityName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND))
        ;
    }

    @Test
    void test_rename_WaterUser() throws Exception {
        // Test Structure
        // 1) Create WaterUser
        // 2) Rename WaterUser
        // 3) Get WaterUser, assert name has changed
        // 4) Delete WaterUser

        TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(WATER_USER);

        // Create WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .accept(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
            .body(OFFICE_ID_TEXT, equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body(MESSAGE, equalTo("Water user successfully stored to CWMS."))
            .body(IDENTIFIER, equalTo(WATER_USER.getEntityName()))
        ;

        // Rename WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .accept(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(LOCATION_ID, WATER_USER.getProjectId().getName())
            .queryParam(NAME, "NEW USER NAME")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + WATER_USER.getEntityName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
                .body(OFFICE_ID_TEXT, equalTo(OFFICE_ID))
                .body(MESSAGE, equalTo("Water user successfully updated in CWMS."))
                .body(IDENTIFIER, equalTo("NEW USER NAME"))
        ;

        // Get WaterUser, assert name has changed
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + "NEW USER NAME")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("entity-name", equalTo("NEW USER NAME"))
        ;

        // get old water user and assert that it does not exist
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + WATER_USER.getEntityName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND))
        ;

        // delete WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(LOCATION_ID, WATER_USER.getProjectId().getName())
            .queryParam(METHOD, DeleteMethod.DELETE_ALL)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + WATER_USER.getEntityName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(OFFICE_ID_TEXT, equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body(MESSAGE, equalTo("Water user deleted successfully."))
            .body(IDENTIFIER, equalTo(WATER_USER.getEntityName()))
        ;

    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV1, Formats.DEFAULT})
    void test_getAllWaterUsers(String format) throws Exception {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(WATER_USER);

        WaterUser waterUser = new WaterUser.Builder().withEntityName("ENTITY_NAME")
                .withProjectId(WATER_USER.getProjectId()).withWaterRight("WATER_RIGHT").build();
        String json2 = JsonV1.buildObjectMapper().writeValueAsString(waterUser);

        // Create WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .accept(format)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName() + "/water-user")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
            .body(OFFICE_ID_TEXT, equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body(MESSAGE, equalTo("Water user successfully stored to CWMS."))
            .body(IDENTIFIER, equalTo(WATER_USER.getEntityName()))
        ;

        // Create WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json2)
            .accept(format)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName() + "/water-user")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
            .body(OFFICE_ID_TEXT, equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body(MESSAGE, equalTo("Water user successfully stored to CWMS."))
            .body(IDENTIFIER, equalTo(waterUser.getEntityName()))
        ;

        // get water users
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .accept(format)
            .header(AUTH_HEADER, TestAccounts.KeyUser.SWT_NORMAL.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName() + "/water-user")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("[0].entity-name", equalTo(waterUser.getEntityName()))
            .body("[0].project-id.name", equalTo(waterUser.getProjectId().getName()))
            .body("[0].project-id.office-id", equalTo(waterUser.getProjectId().getOfficeId()))
            .body("[0].water-right", equalTo(waterUser.getWaterRight()))
            .body("[1].entity-name", equalTo(WATER_USER.getEntityName()))
            .body("[1].project-id.name", equalTo(WATER_USER.getProjectId().getName()))
            .body("[1].project-id.office-id", equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body("[1].water-right", equalTo(WATER_USER.getWaterRight()))
        ;

        // delete WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(format)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(LOCATION_ID, WATER_USER.getProjectId().getName())
            .queryParam(METHOD, DeleteMethod.DELETE_ALL)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + WATER_USER.getEntityName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(OFFICE_ID_TEXT, equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body(MESSAGE, equalTo("Water user deleted successfully."))
            .body(IDENTIFIER, equalTo(WATER_USER.getEntityName()))
        ;

        // delete WaterUser
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(format)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(LOCATION_ID, WATER_USER.getProjectId().getName())
            .queryParam(METHOD, DeleteMethod.DELETE_ALL)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName()
                    + "/water-user/" + waterUser.getEntityName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(OFFICE_ID_TEXT, equalTo(WATER_USER.getProjectId().getOfficeId()))
            .body(MESSAGE, equalTo("Water user deleted successfully."))
            .body(IDENTIFIER, equalTo(waterUser.getEntityName()))
        ;
    }

    @Test
    void test_create_values_too_long() throws Exception
    {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SWT_NORMAL;

        String invalidEntityName = RandomStringUtils.randomAlphabetic(60);
        String invalidWaterRight = RandomStringUtils.randomAlphabetic(260);

        WaterUser invalidUser = new WaterUser.Builder().withEntityName(invalidEntityName)
                .withProjectId(WATER_USER.getProjectId())
                .withWaterRight(invalidWaterRight)
                .build();

        String json = JsonV1.buildObjectMapper().writeValueAsString(invalidUser);

        // create WaterUser, assert that it fails with long values
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + WATER_USER.getProjectId().getName() + "/water-user")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST))
            .body(containsString("One or more provided values exceeds the maximum length for the parameter."))
        ;
    }
}
