/*
 * MIT License
 *
 * Copyright (c) 2023 Hydrologic Engineering Center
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

import cwms.cda.api.errors.NotFoundException;
import cwms.cda.data.dto.AssignedLocation;
import cwms.cda.data.dto.LocationCategory;
import cwms.cda.data.dao.LocationCategoryDao;
import cwms.cda.data.dto.LocationGroup;
import cwms.cda.data.dao.LocationGroupDao;
import cwms.cda.formatters.ContentType;
import cwms.cda.formatters.Formats;
import fixtures.CwmsDataApiSetupCallback;
import fixtures.FunctionalSchemas;
import fixtures.MinimumSchema;
import fixtures.TestAccounts;
import io.javalin.http.HttpStatus;
import io.restassured.filter.log.LogDetail;
import io.restassured.response.ExtractableResponse;
import io.restassured.response.Response;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import com.google.common.flogger.FluentLogger;
import jakarta.servlet.http.HttpServletResponse;
import mil.army.usace.hec.test.database.CwmsDatabaseContainer;
import org.apache.commons.lang3.RandomStringUtils;
import org.jooq.Configuration;
import org.jooq.impl.DSL;
import org.jooq.util.oracle.OracleDSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import usace.cwms.db.jooq.codegen.packages.CWMS_ENV_PACKAGE;

import static cwms.cda.api.Controllers.*;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
class LocationGroupControllerTestIT extends DataApiTestIT {
    private static final FluentLogger LOGGER = FluentLogger.forEnclosingClass();
    private final List<LocationGroup> groupsToCleanup = new ArrayList<>();
    private final List<LocationCategory> categoriesToCleanup = new ArrayList<>();
    TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
    TestAccounts.KeyUser user2 = TestAccounts.KeyUser.SWT_NORMAL;

    @AfterEach
    void tearDown() throws Exception {
        CwmsDatabaseContainer<?> db = CwmsDataApiSetupCallback.getDatabaseLink();
        db.connection(c -> {

            Configuration configuration = OracleDSL.using(c).configuration();
            CWMS_ENV_PACKAGE.call_SET_SESSION_OFFICE_ID(DSL.using(c).configuration(), "SPK");
            LocationCategoryDao locationCategoryDao = new LocationCategoryDao(DSL.using(configuration));
            LocationGroupDao locationGroupDao = new LocationGroupDao(DSL.using(configuration));
            for (LocationGroup group : groupsToCleanup) {
                try {
                    locationGroupDao.unassignAllLocs(group, "SPK");
                    if (!group.getOfficeId().equalsIgnoreCase(CWMS_OFFICE) || !group.getId().equalsIgnoreCase("Default")) {
                        locationGroupDao.delete(group.getLocationCategory().getId(), group.getId(), true, group.getOfficeId());
                    }
                } catch (NotFoundException e) {
                    LOGGER.atConfig().withCause(e).log("Failed to delete location group: %s", group.getId());
                }
            }
            for (LocationCategory category : categoriesToCleanup) {
                try {
                    locationCategoryDao.delete(category.getId(), true, category.getOfficeId());
                } catch (NotFoundException e) {
                    LOGGER.atConfig().withCause(e).log("Failed to delete location category: %s", category.getId());
                }
            }
        }, CwmsDataApiSetupCallback.getWebUser());
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_getall(String format) throws Exception {
        String locationId = "LocationGroupTest";
        String officeId = user.getOperatingOffice();
        createLocation(locationId, true, officeId);
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId", 1, locationId);
        LocationCategory cat = new LocationCategory(officeId, "TestCategory", "IntegrationTesting");
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, LocationGroupControllerTestIT.class.getSimpleName(), "IntegrationTesting",
                "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        String groupXml = Formats.format(contentType, group);
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(INCLUDE_ASSIGNED, false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("[0].office-id", notNullValue())
            .body("[0].id", notNullValue());
        //Delete Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/category/" + group.getLocationCategory().getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
    }

    @Test
    void test_get_all_returns_empty_list_when_none_match() {
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .queryParam(CATEGORY_OFFICE_ID, user.getOperatingOffice())
            .queryParam(INCLUDE_ASSIGNED, false)
            .queryParam(LOCATION_CATEGORY_LIKE, "NoSuchCategory_" + System.nanoTime())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("$.size()", is(0));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_create_read_delete(String format) throws Exception {
        String officeId = user.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, officeId);
        LocationCategory cat = new LocationCategory(officeId, "TestCategory2", "IntegrationTesting");
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId1", 1, locationId);
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, LocationGroupControllerTestIT.class.getSimpleName(), "IntegrationTesting",
            "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        String groupXml = Formats.format(contentType, group);
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group.getOfficeId()))
            .body("id", equalTo(group.getId()))
            .body("description", equalTo(group.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId1"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Delete Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/group/" + group.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));

        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
        //Delete Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/category/" + group.getLocationCategory().getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_create_with_non_existent_locations(String format) throws Exception {
        String officeId = user.getOperatingOffice();
        String locationId = "LocationPostTest";
        createLocation(locationId, true, officeId);
        String nonExistentLocationId = "NonExistentLocation";
        String nonExistentLocationId2 = "NonExistentLocation2";
        LocationCategory cat = new LocationCategory(officeId, "TestCategory5", "IntegrationTesting");
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId2", 1, locationId);
        AssignedLocation assignLoc2 = new AssignedLocation(nonExistentLocationId, officeId, "NotALoc", 1, locationId);
        AssignedLocation assignLoc3 = new AssignedLocation(nonExistentLocationId2, officeId, "NotALoc2", 1, locationId);
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, LocationGroupControllerTestIT.class.getSimpleName(), "IntegrationTesting",
            "sharedLocAliasId", locationId, 123), List.of(assignLoc, assignLoc2, assignLoc3));
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        String groupXml = Formats.format(contentType, group);
        categoriesToCleanup.add(cat);

        // Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        // Create Group with invalid assigned locations
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND))
            .body("message", equalTo("Location group contains assigned locations that do not exist."));

        // Read, verify rollback occurred successfully
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));

        // Delete Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/category/" + group.getLocationCategory().getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_create_read_delete_agency_aliases_same_name(String format) throws Exception {
        // Create two location groups of the same name with an agency alias category
        String officeId = user.getOperatingOffice();
        String officeId2 = user2.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, officeId);
        createLocation(locationId, true, officeId2);
        LocationCategory cat = new LocationCategory(CWMS_OFFICE, "Default", "Default");
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId3", 1, locationId);
        AssignedLocation assignLoc2 = new AssignedLocation(locationId, officeId2, "AliasId4", 1, locationId);
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, LocationGroupControllerTestIT.class.getSimpleName(), "IntegrationTesting",
                "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        LocationGroup group2 = new LocationGroup(new LocationGroup(cat, officeId2, LocationGroupControllerTestIT.class.getSimpleName() + "2", "IntegrationTesting",
                "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc2));
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String groupXml = Formats.format(contentType, group);
        groupsToCleanup.add(group);
        groupsToCleanup.add(group2);
        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group 2
        groupXml = Formats.format(contentType, group2);
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user2.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group.getOfficeId()))
            .body("id", equalTo(group.getId()))
            .body("description", equalTo(group.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId3"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId2)
            .queryParam(CATEGORY_ID, group2.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, officeId2)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group2.getOfficeId()))
            .body("id", equalTo(group2.getId()))
            .body("description", equalTo(group2.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId4"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Delete Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
        //Delete Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user2.toHeaderValue())
            .queryParam(OFFICE, officeId2)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));

        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId2)
            .queryParam(CATEGORY_ID, group2.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID,CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, officeId2)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    @FunctionalSchemas(values = {"99.99.99.9-CDA_STAGING"})
    void test_create_read_delete_same_names_different_offices(String format) throws Exception {
        // Create two location groups of the same name with an agency alias category
        String officeId = user.getOperatingOffice();
        String officeId2 = user2.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, officeId);
        createLocation(locationId, true, officeId2);
        LocationCategory cat = new LocationCategory(officeId, "TestCategory2", "IntegrationTesting");
        LocationCategory cat2 = new LocationCategory(officeId2, "TestCategory2", "IntegrationTesting");
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId5", 1, locationId);
        AssignedLocation assignLoc2 = new AssignedLocation(locationId, officeId, "AliasId6", 1, locationId);
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, LocationGroupControllerTestIT.class.getSimpleName(), "IntegrationTesting",
                "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        LocationGroup group2 = new LocationGroup(new LocationGroup(cat2, officeId2, LocationGroupControllerTestIT.class.getSimpleName(), "IntegrationTesting",
                "sharedLocAliasId1", locationId, 123), Collections.singletonList(assignLoc2));
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String groupXml = Formats.format(contentType, group);
        groupsToCleanup.add(group);
        String categoryXml = Formats.format(contentType, cat);
        categoriesToCleanup.add(cat);
        categoriesToCleanup.add(cat2);
        registerCategory(cat);
        registerCategory(cat2);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        categoryXml = Formats.format(contentType, cat2);
        // Create Category 2
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group 2
        groupXml = Formats.format(contentType, group2);
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user2.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group.getOfficeId()))
            .body("id", equalTo(group.getId()))
            .body("description", equalTo(group.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId5"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId2)
            .queryParam(CATEGORY_ID, group2.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId2)
            .queryParam(GROUP_OFFICE_ID, officeId2)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group2.getOfficeId()))
            .body("id", equalTo(group2.getId()))
            .body("description", equalTo(group2.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId6"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Delete Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
        //Delete Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId2)
            .queryParam(CATEGORY_ID, cat2.getId())
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));

        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId2)
            .queryParam(CATEGORY_ID, group2.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId2)
            .queryParam(GROUP_OFFICE_ID, officeId2)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }


    @Test
    void test_create_read_delete_same_aliases_different_names() throws Exception {
        // Create two location groups of the same name with an agency alias category
        String officeId = user.getOperatingOffice();
        String locationId = "LocGrpTestN1";
        String locationId2 = "LocGrpTestN2";
        createLocation(locationId, true, officeId);
        createLocation(locationId2, true, officeId);
        LocationCategory cat = new LocationCategory(officeId, "AliasTestCategory", "AliasIntegrationTesting");
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasedId", 1, locationId);
        AssignedLocation assignLoc2 = new AssignedLocation(locationId2, officeId, "AliasedId", 1, locationId);
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, "LocationGroupTestIT", "IntegrationTesting",
            "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        LocationGroup group2 = new LocationGroup(new LocationGroup(cat, officeId, "LocationGroupTestIT1", "IntegrationTesting1",
            "sharedLocAliasId1", locationId, 123), Collections.singletonList(assignLoc2));
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String groupXml = Formats.format(contentType, group);
        groupsToCleanup.add(group);
        String categoryXml = Formats.format(contentType, cat);
        categoriesToCleanup.add(cat);
        registerCategory(cat);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group 2
        groupXml = Formats.format(contentType, group2);
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST))
            .body("message", equalTo("Bad Request"))
            .body("details.message", equalTo("Alias (AliasedId) would reference multiple locations.  " +
                "If you want to allow this, set the CWMSDB/Allow_multiple_locations_for_alias " +
                "property to T for office id SPK.  Note that this action will eliminate the " +
                "ability to look up a location using the alias or any others that reference multiple locations."));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group.getOfficeId()))
            .body("id", equalTo(group.getId()))
            .body("description", equalTo(group.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasedId"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group2.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));

        //Delete Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));

        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group2.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_create_read_delete_office_combinations(String format) throws Exception {
        // Test creating, storing and deleting location groups with different offices for category and group (CWMS cat),
        // and different offices for category and group (non-CWMS cat)
        String districtOffice = user.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, districtOffice);
        LocationCategory cat = new LocationCategory(CWMS_OFFICE, "Default", "Default");
        LocationCategory cat2 = new LocationCategory(districtOffice, "TestCategory2", "IntegrationTesting");
        AssignedLocation assignLoc = new AssignedLocation(locationId, districtOffice, "AliasId7", 1, locationId);
        LocationGroup group = new LocationGroup(new LocationGroup(cat, districtOffice, LocationGroupControllerTestIT.class.getSimpleName(), "IntegrationTesting",
                "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        LocationGroup group2 = new LocationGroup(new LocationGroup(cat2, districtOffice, LocationGroupControllerTestIT.class.getSimpleName(), "IntegrationTesting",
                "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String groupXml = Formats.format(contentType, group);
        groupsToCleanup.add(group);
        groupsToCleanup.add(group2);
        String categoryXml = Formats.format(contentType, cat2);
        categoriesToCleanup.add(cat2);
        // Create Category 2
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, districtOffice)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group 2
        groupXml = Formats.format(contentType, group2);
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, districtOffice)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, districtOffice)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group.getOfficeId()))
            .body("id", equalTo(group.getId()))
            .body("description", equalTo(group.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId7"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, districtOffice)
            .queryParam(CATEGORY_ID, group2.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, districtOffice)
            .queryParam(GROUP_OFFICE_ID, districtOffice)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group2.getOfficeId()))
            .body("id", equalTo(group2.getId()))
            .body("description", equalTo(group2.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId7"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Delete Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, districtOffice)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
        //Delete Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, districtOffice)
            .queryParam(CATEGORY_ID, cat2.getId())
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));

        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, districtOffice)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, districtOffice)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
        //Read Empty
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, districtOffice)
            .queryParam(CATEGORY_ID, group2.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, districtOffice)
            .queryParam(GROUP_OFFICE_ID, districtOffice)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group2.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_rename_group(String format) throws Exception {
        String officeId = user.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, officeId);
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId8", 1, locationId);
        LocationCategory cat = new LocationCategory(officeId, "test_rename_group", "IntegrationTesting");
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, "test_rename_group", "IntegrationTesting",
            "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        String groupXml = Formats.format(contentType, group);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category/")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));
        LocationGroup newGroup = new LocationGroup(cat, officeId, "test_rename_group_new", "IntegrationTesting",
            "sharedLocAliasId", locationId, 123);
        groupsToCleanup.add(newGroup);
        String newGroupXml = Formats.format(contentType, newGroup);
        //Rename Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(newGroupXml)
            .header("Authorization", user.toHeaderValue())
            .header(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(OFFICE, group.getOfficeId())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/"+ group.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + newGroup.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(newGroup.getOfficeId()))
            .body("id", equalTo(newGroup.getId()))
            .body("description", equalTo(newGroup.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId8"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
        //Delete Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CASCADE_DELETE, "true")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/category/" + group.getLocationCategory().getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_update_group_metadata(String format) throws Exception {
        // validate that we can update the group aliasID, description, and loc ref
        String officeId = user.getOperatingOffice();
        String locationId = "LocGroupMetaTest";
        createLocation(locationId, true, officeId);
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId9", 1, locationId);
        LocationCategory cat = new LocationCategory(officeId, "test_metadata_group", "IntegrationTesting");
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, "test_rename_group", null,
            null, null, null), Collections.singletonList(assignLoc));
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        String groupXml = Formats.format(contentType, group);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        String sharedLocAliasId = "sharedLocAliasId";
        LocationGroup newGroup = new LocationGroup(cat, officeId, "test_metadata_group_new", "IntegrationTesting",
            sharedLocAliasId, locationId, 123);
        groupsToCleanup.add(newGroup);
        String newGroupXml = Formats.format(contentType, newGroup);
        //Rename Group, including metadata
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(newGroupXml)
            .header("Authorization", user.toHeaderValue())
            .header(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(OFFICE, group.getOfficeId())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/"+ group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + newGroup.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(newGroup.getOfficeId()))
            .body("id", equalTo(newGroup.getId()))
            .body("description", equalTo(newGroup.getDescription()))
            .body("location-category.office-id", equalTo(officeId))
            .body("location-category.id", equalTo(group.getLocationCategory().getId()))
            .body("location-category.description", equalTo(group.getLocationCategory().getDescription()))
            .body("shared-loc-alias-id", equalTo(sharedLocAliasId))
            .body("shared-ref-location-id", equalTo(locationId))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", equalTo("AliasId9"))
            .body("assigned-locations[0].ref-location-id", equalTo(locationId));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_add_assigned_locs(String format) throws Exception {
        String officeId = user.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, officeId);
        String locationId2 = "LocationGroupTest2";
        createLocation(locationId2, true, officeId);
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId10", 1, locationId);
        LocationCategory cat = new LocationCategory(officeId, "test_add_assigned_locs", "IntegrationTesting");
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, "test_add_assigned_locs", "IntegrationTesting",
            "sharedLocAliasId", locationId, 123), Collections.singletonList(assignLoc));
        List<AssignedLocation> assignedLocations = group.getAssignedLocations();
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        String groupXml = Formats.format(contentType, group);
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category/")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));
        assignedLocations.clear();
        assignedLocations.add(new AssignedLocation(locationId2, officeId, "AliasId11", 2, locationId2));
        LocationGroup newGroup = new LocationGroup(group, assignedLocations);
        groupsToCleanup.add(newGroup);
        String newGroupJson = Formats.format(contentType, newGroup);
        //Add Assigned Locs
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(newGroupJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(REPLACE_ASSIGNED_LOCS, "true")
            .queryParam(OFFICE, group.getOfficeId())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/"+ group.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK));
        //Read
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, group.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(group.getOfficeId()))
            .body("id", equalTo(group.getId()))
            .body("description", equalTo(group.getDescription()))
            .body("assigned-locations[1].location-id", equalTo(locationId2))
            .body("assigned-locations[1].alias-id", equalTo("AliasId11"))
            .body("assigned-locations[1].ref-location-id", equalTo(locationId2));
        //Delete Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
            .queryParam(CASCADE_DELETE, true)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .delete("/location/category/" + group.getLocationCategory().getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_NO_CONTENT));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_partial_patch(String format) throws Exception {
        // Verify that a PATCH body containing only a subset of fields updates just those fields
        // and leaves everything else on the existing group untouched (JSON merge patch semantics).
        String officeId = user.getOperatingOffice();
        String locationId = "LocGrpPartialPatch1";
        String locationId2 = "LocGrpPartialPatch2";
        createLocation(locationId, true, officeId);
        createLocation(locationId2, true, officeId);
        String sharedLocAliasId = "sharedLocAliasId";
        String originalDescription = "IntegrationTesting";
        String patchedDescription = "Partially Patched Description";
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId12", 1, locationId);
        LocationCategory cat = new LocationCategory(officeId, "test_partial_patch", "PartialPatchCategoryDesc");
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, "test_partial_patch", originalDescription,
            sharedLocAliasId, locationId, 123), Collections.singletonList(assignLoc));
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryJson = Formats.format(contentType, cat);
        String groupJson = Formats.format(contentType, group);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryJson)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupJson)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        // Partial body: only the identifying/required fields, a new description, and one additional
        // assigned location. shared-loc-alias-id, shared-ref-location-id, loc-group-attribute, the
        // category description, and the existing assigned location are intentionally omitted.
        String partialPatchJson = "{"
            + "\"office-id\":\"" + officeId + "\","
            + "\"id\":\"" + group.getId() + "\","
            + "\"location-category\":{"
            +     "\"office-id\":\"" + officeId + "\","
            +     "\"id\":\"" + cat.getId() + "\""
            + "},"
            + "\"description\":\"" + patchedDescription + "\","
            + "\"assigned-locations\":[{"
            +     "\"location-id\":\"" + locationId2 + "\","
            +     "\"office-id\":\"" + officeId + "\","
            +     "\"alias-id\":\"AliasId13\","
            +     "\"attribute\":2,"
            +     "\"ref-location-id\":\"" + locationId2 + "\""
            + "}]"
            + "}";

        //Partial Patch
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(partialPatchJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));

        //Read, verify only the patched fields changed
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            // patched field
            .body("description", equalTo(patchedDescription))
            // untouched fields retained from the original group
            .body("office-id", equalTo(officeId))
            .body("id", equalTo(group.getId()))
            .body("shared-loc-alias-id", equalTo(sharedLocAliasId))
            .body("shared-ref-location-id", equalTo(locationId))
            .body("location-category.office-id", equalTo(officeId))
            .body("location-category.id", equalTo(cat.getId()))
            .body("location-category.description", equalTo(cat.getDescription()))
            // assigned locations merged by identity: original kept, new one added
            .body("assigned-locations.size()", is(2))
            .body("assigned-locations.location-id", hasItems(locationId, locationId2))
            .body("'assigned-locations'.find { it.'location-id' == '" + locationId + "' }.'alias-id'",
                equalTo("AliasId12"))
            .body("'assigned-locations'.find { it.'location-id' == '" + locationId2 + "' }.'alias-id'",
                equalTo("AliasId13"))
            .body("'assigned-locations'.find { it.'location-id' == '" + locationId2 + "' }.'ref-location-id'",
                equalTo(locationId2));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_partial_failed_patch(String format) throws Exception {
        // Verify that a PATCH body containing only a subset of fields updates just those fields
        // and leaves everything else on the existing group untouched (JSON merge patch semantics).
        String officeId = user.getOperatingOffice();
        String locationId = "LocGrpPartialPatch3";
        String locationId2 = "LocGrpPartialPatch4";
        createLocation(locationId, true, officeId);
        createLocation(locationId2, true, officeId);
        String sharedLocAliasId = "sharedLocAliasId";
        String originalDescription = "IntegrationTesting";
        String patchedDescription = "Partially Patched Description";
        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, "AliasId14", 1, locationId);
        LocationCategory cat = new LocationCategory(officeId, "test_partial_patch1", "PartialPatchCategoryDesc");
        LocationGroup group = new LocationGroup(new LocationGroup(cat, officeId, "test_partial_patch2", originalDescription,
            sharedLocAliasId, locationId, 123), Collections.singletonList(assignLoc));
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryJson = Formats.format(contentType, cat);
        String groupJson = Formats.format(contentType, group);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryJson)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));
        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupJson)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        // Partial body: only the identifying/required fields, a new description, and one additional
        // assigned location. shared-loc-alias-id, shared-ref-location-id, loc-group-attribute, the
        // category description, and the existing assigned location are intentionally omitted.
        String partialPatchJson = "{"
            + "\"office-id\":\"" + officeId + "\","
            + "\"id\":\"" + group.getId() + "\","
            + "\"description\":\"" + patchedDescription + "\","
            + "\"assigned-locations\":[{"
            +     "\"location-id\":\"" + locationId2 + "\","
            +     "\"office-id\":\"" + officeId + "\","
            +     "\"alias-id\":\"AliasId15\","
            +     "\"attribute\":2,"
            +     "\"ref-location-id\":\"" + locationId2 + "\""
            + "}]"
            + "}";

        //Partial Patch
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(partialPatchJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_district_permissions(String format) throws Exception {
        String officeId = user.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, officeId);

        LocationCategory cat = new LocationCategory(officeId, "test_CWMS_permissions", "Loc Group Integration Testing");

        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, null, null, null);
        LocationGroup group = new LocationGroup(cat, officeId, "test_CWMS_permissions", "Loc Group Integration Testing",
            null, locationId, null);
        LocationGroup newLocGroup = new LocationGroup(new LocationGroup(cat, officeId, "test_new_CWMS_permissions", "Second Loc Group IT",
            null, locationId, null), Collections.singletonList(assignLoc));
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        groupsToCleanup.add(newLocGroup);

        String catJson = Formats.format(new ContentType(Formats.JSON), cat);
        String groupJson = Formats.format(new ContentType(Formats.JSON), group);
        String newGroupJson = Formats.format(new ContentType(Formats.JSON), newLocGroup);

        // create a location category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(catJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(FAIL_IF_EXISTS, false)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category/")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));

        // create a location group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupJson)
            .header("Authorization", user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group/")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));

        // patch the location group owned by district office
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(newGroupJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(FAIL_IF_EXISTS, false)
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/" + group.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK));

        // get the location group and assert that changes were made
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, newLocGroup.getLocationCategory().getId())
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(GROUP_OFFICE_ID, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + newLocGroup.getId())
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("office-id", equalTo(newLocGroup.getOfficeId()))
            .body("id", equalTo(newLocGroup.getId()))
            .body("description", equalTo(newLocGroup.getDescription()))
            .body("assigned-locations[0].location-id", equalTo(locationId))
            .body("assigned-locations[0].alias-id", nullValue())
            .body("assigned-locations[0].ref-location-id", nullValue());
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_CWMS_permissions(String format) throws Exception {
        String officeId = user.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, officeId);

        LocationCategory cat = new LocationCategory(CWMS_OFFICE, "Default", "Default");

        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, null, null,  null);
        LocationGroup group = new LocationGroup(cat, CWMS_OFFICE, "Default", "All Locations",
                null, null, null);
        LocationGroup newLocGroup = new LocationGroup(group, Collections.singletonList(assignLoc));

        groupsToCleanup.add(group);

        String newGroupJson = Formats.format(new ContentType(Formats.JSON), newLocGroup);
        String groupJson = Formats.format(new ContentType(Formats.JSON), group);

        // get the location group and assert that changes were made
        ExtractableResponse<Response> response = given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, CWMS_OFFICE)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, CWMS_OFFICE)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .extract()
        ;
        int expectedSize = response.body().jsonPath().getInt("assigned-locations.size()");

        // patch the location group owned by CWMS office
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(newGroupJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(REPLACE_ASSIGNED_LOCS, true)
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/" + newLocGroup.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));

        // get the location group and assert that changes were made
        ExtractableResponse<Response> otherResponse = given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, CWMS_OFFICE)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, CWMS_OFFICE)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + newLocGroup.getId())
        .then()
                .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .extract();

        assertEquals(otherResponse.body().jsonPath().getString("office-id"), group.getOfficeId());
        assertEquals(otherResponse.body().jsonPath().getString("id"), group.getId());
        assertEquals(otherResponse.body().jsonPath().getString("description"), newLocGroup.getDescription());
        List<AssignedLocation> assignedLocations = otherResponse.body().jsonPath().getList("assigned-locations", AssignedLocation.class);
        boolean found = false;
        for (AssignedLocation assignedLocation : assignedLocations) {
            if (assignedLocation.getLocationId().equals(locationId)) {
                assertEquals(locationId, assignedLocation.getLocationId());
                assertNull(assignedLocation.getAliasId());
                assertNull(assignedLocation.getRefLocationId());
                found = true;
            }
        }
        assertTrue(found);

        // patch the location group owned by CWMS office
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(REPLACE_ASSIGNED_LOCS, true)
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/" + newLocGroup.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));

        // get the location group and assert that there are no assigned locations
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, CWMS_OFFICE)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, CWMS_OFFICE)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("assigned-locations.size()", equalTo(expectedSize + 1));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_CWMS_permissions_with_replacement(String format) throws Exception {
        String officeId = user.getOperatingOffice();
        String locationId = "LocationGroupTest";
        createLocation(locationId, true, officeId);

        LocationCategory cat = new LocationCategory(CWMS_OFFICE, "Default", "Default");

        AssignedLocation assignLoc = new AssignedLocation(locationId, officeId, null, null, null);
        LocationGroup group = new LocationGroup(cat, CWMS_OFFICE, "Default", "All Locations",
                null, null, null);
        LocationGroup newLocGroup = new LocationGroup(group, Collections.singletonList(assignLoc));

        groupsToCleanup.add(group);

        String newGroupJson = Formats.format(new ContentType(Formats.JSON), newLocGroup);
        String groupJson = Formats.format(new ContentType(Formats.JSON), group);

        // get the starting size of the assigned locations
        ExtractableResponse<Response> response = given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, CWMS_OFFICE)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, CWMS_OFFICE)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .extract();

        int expectedSize = response.body().jsonPath().getInt("assigned-locations.size()");

        // patch the location group owned by CWMS office
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(newGroupJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(REPLACE_ASSIGNED_LOCS, true)
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));

        // get the location group and assert that changes were made
        ExtractableResponse<Response> otherResponse = given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, CWMS_OFFICE)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, CWMS_OFFICE)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .extract();

        assertEquals(otherResponse.body().jsonPath().getString("office-id"), group.getOfficeId());
        assertEquals(otherResponse.body().jsonPath().getString("id"), group.getId());
        assertEquals(otherResponse.body().jsonPath().getString("description"), newLocGroup.getDescription());
        List<AssignedLocation> assignedLocations = otherResponse.body().jsonPath().getList("assigned-locations", AssignedLocation.class);
        boolean found = false;
        for (AssignedLocation assignedLocation : assignedLocations) {
            if (assignedLocation.getLocationId().equals(locationId)) {
                assertEquals(locationId, assignedLocation.getLocationId());
                assertNull(assignedLocation.getAliasId());
                assertNull(assignedLocation.getRefLocationId());
                found = true;
            }
        }
        assertTrue(found);

        // patch the location group owned by CWMS office
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupJson)
            .header("Authorization", user.toHeaderValue())
            .queryParam(REPLACE_ASSIGNED_LOCS, true)
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .patch("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));

        // get the location group and assert that changes were made
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, CWMS_OFFICE)
            .queryParam(CATEGORY_ID, cat.getId())
            .queryParam(CATEGORY_OFFICE_ID, CWMS_OFFICE)
            .queryParam(GROUP_OFFICE_ID, CWMS_OFFICE)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("assigned-locations.size()", equalTo(expectedSize + 1));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_ID_too_long(String format)
    {
        String officeId = user.getOperatingOffice();
        String invalidId = RandomStringUtils.randomAlphabetic(65);
        LocationCategory cat = new LocationCategory(officeId, invalidId, "IntegrationTesting");
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST))
            .body("message", containsString("One or more provided values exceeds the maximum length for the parameter."));
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_post_does_not_write_on_assigned_location_fail(String format) throws Exception {
        // Test for issue #1188: https://github.com/USACE/cwms-data-api/issues/1188
        String officeId = user.getOperatingOffice();
        String locationId = "LocGroupPostFail";
        createLocation(locationId, true, officeId);
        String groupId = "LocGroupPostFailGrp";
        String categoryId = "LocGroupPostFailCat";
        LocationCategory cat = new LocationCategory(officeId, categoryId, "IntegrationTesting");
        InputStream grpStream = this.getClass().getResourceAsStream("/cwms/cda/api/location_group_post_fail.json");
        LocationGroup group = Formats.parseContent(new ContentType(Formats.JSON), grpStream, LocationGroup.class);
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        String groupXml = Formats.format(contentType, group);

        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category/")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .assertThat()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST));

        //Retrieve Group, assert not found
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + groupId)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));

        grpStream = this.getClass().getResourceAsStream("/cwms/cda/api/location_group_post_fail_simple.json");
        group = Formats.parseContent(new ContentType(Formats.JSON), grpStream, LocationGroup.class);
        groupsToCleanup.add(group);
        groupXml = Formats.format(contentType, group);

        //Create Group without assigned location field
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Retrieve Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
            .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("id", is(group.getId()));
    }

    @MinimumSchema(260716)
    @ParameterizedTest
    @ValueSource(strings = {Formats.JSON, Formats.DEFAULT})
    void test_ignore_missing(String format) throws Exception {
        String officeId = user.getOperatingOffice();
        String locationId = "LocMissLocs";
        createLocation(locationId, true, officeId);
        String groupId = "LocMissGrp";
        String categoryId = "LocMissCat";
        LocationCategory cat = new LocationCategory(officeId, categoryId, "IntegrTesting");
        InputStream grpStream = this.getClass().getResourceAsStream("/cwms/cda/api/location_group_missing_assignments.json");
        LocationGroup group = Formats.parseContent(new ContentType(Formats.JSON), grpStream, LocationGroup.class);
        groupsToCleanup.add(group);
        categoriesToCleanup.add(cat);
        ContentType contentType = Formats.parseHeader(Formats.JSON, LocationCategory.class);
        String categoryXml = Formats.format(contentType, cat);
        String groupXml = Formats.format(contentType, group);

        //Create Category
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(categoryXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/category/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED));

        //Create Group without ignoring missing locations
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND))
            .body("message", containsString("Location group contains assigned locations that do not exist."))
            .body("details.missing-locations", is("The Location: \"notReal-loc\" does not exist."));

        //Retrieve Group, assert not found
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + groupId)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));

        //Create Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .contentType(Formats.JSON)
            .body(groupXml)
            .header("Authorization", user.toHeaderValue())
            .queryParam(IGNORE_MISSING, true)
            .queryParam(OFFICE, officeId)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/location/group")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpStatus.MULTI_STATUS.getCode()))
            .body("missing-locations", equalTo("notReal-loc"));

        //Retrieve Group
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(format)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_ID, cat.getId())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/" + group.getId())
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("id", is(group.getId()))
            .body("assigned-locations.size()", is(0));
    }

    @Test
    void testRetrievalTiming() {
        String officeId = user.getOperatingOffice();

        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .accept(Formats.JSON)
            .contentType(Formats.JSON)
            .queryParam(OFFICE, officeId)
            .queryParam(CATEGORY_OFFICE_ID, officeId)
            .queryParam(INCLUDE_ASSIGNED, true)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/location/group/")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("assigned-time-series.size()", greaterThan(0))
            .time(lessThan(300L)); // should be pretty quick, under 0.3 seconds.
    }
}
