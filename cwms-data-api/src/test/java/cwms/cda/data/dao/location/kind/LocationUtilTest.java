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

package cwms.cda.data.dao.location.kind;

import cwms.cda.api.enums.Nation;
import cwms.cda.data.dto.CwmsId;
import cwms.cda.data.dto.Location;
import cwms.cda.data.dto.LookupType;
import cwms.cda.helpers.DTOMatch;
import org.junit.jupiter.api.Test;
import org.jooq.Geometry;
import org.geojson.Point;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.io.WKTReader;
import usace.cwms.db.jooq.codegen.udt.records.LOCATION_OBJ_T;
import usace.cwms.db.jooq.codegen.udt.records.LOCATION_REF_T;
import usace.cwms.db.jooq.codegen.udt.records.LOOKUP_TYPE_OBJ_T;

import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.*;

final class LocationUtilTest {

    @Test
    void geometryCollectionRoundTrip() throws Exception {
        String wkt = "GEOMETRYCOLLECTION (POINT (1.123456789 2), LINESTRING (0 0, 3 4), "
                + "POLYGON ((0 0, 4 0, 4 4, 0 0)), GEOMETRYCOLLECTION (POINT (5 6)))";
        org.locationtech.jts.geom.Geometry expected = new WKTReader().read(wkt);
        org.geojson.GeometryCollection collection = LocationUtil.toGeometryCollection(Geometry.valueOf(wkt));
        org.locationtech.jts.geom.Geometry actual = new WKTReader().read(LocationUtil.toJooqGeometry(collection).data());
        assertTrue(expected.equalsExact(actual));
        String wkb = WKBWriter.toHex(new WKBWriter().write(expected));
        assertTrue(expected.equalsExact(new WKTReader().read(
                LocationUtil.toJooqGeometry(LocationUtil.toGeometryCollection(Geometry.valueOf(wkb))).data())));
    }

    @Test
    void geometryCollectionEmptyAndNull() {
        assertNull(LocationUtil.toGeometryCollection(null));
        assertNull(LocationUtil.toJooqGeometry(null));
        assertTrue(LocationUtil.toGeometryCollection(Geometry.valueOf("GEOMETRYCOLLECTION EMPTY"))
                .getGeometries().isEmpty());
    }

    @Test
    void geometryCollectionPreservesAltitude() throws Exception {
        String wkt = "GEOMETRYCOLLECTION Z (POINT Z (1 2 3))";
        org.locationtech.jts.geom.Geometry expected = new WKTReader().read(wkt);
        org.locationtech.jts.geom.Geometry actual = new WKTReader().read(LocationUtil.toJooqGeometry(
                LocationUtil.toGeometryCollection(Geometry.valueOf(wkt))).data());
        assertEquals(expected.getCoordinate().getZ(), actual.getCoordinate().getZ());
    }

    @Test
    void geometryCollectionRejectsInvalidInput() {
        assertThrows(IllegalArgumentException.class,
                () -> LocationUtil.toGeometryCollection(Geometry.valueOf("not geometry")));
        assertThrows(IllegalArgumentException.class,
                () -> LocationUtil.toGeometryCollection(Geometry.valueOf("POINT (1 2)")));
    }

    @Test
    void fromGeoJsonReturnsGeometryCollection() {
        String json = "{\"type\":\"GeometryCollection\",\"geometries\":["
                + "{\"type\":\"Point\",\"coordinates\":[1.0,2.0]}]}";

        org.geojson.GeometryCollection collection = LocationUtil.fromGeoJson(json);

        assertEquals(1, collection.getGeometries().size());
        assertInstanceOf(Point.class, collection.getGeometries().get(0));
    }

    @Test
    void fromGeoJsonWrapsSingleGeometry() {
        org.geojson.GeometryCollection collection = LocationUtil.fromGeoJson(
                "{\"type\":\"Point\",\"coordinates\":[1.0,2.0]}");

        assertEquals(1, collection.getGeometries().size());
        assertInstanceOf(Point.class, collection.getGeometries().get(0));
    }

    @Test
    void fromGeoJsonHandlesNullAndBlank() {
        assertNull(LocationUtil.fromGeoJson(null));
        assertNull(LocationUtil.fromGeoJson(" \t"));
    }

    @Test
    void fromGeoJsonRejectsInvalidJsonAndNonGeometry() {
        assertThrows(IllegalArgumentException.class, () -> LocationUtil.fromGeoJson("not json"));
        assertThrows(IllegalArgumentException.class, () -> LocationUtil.fromGeoJson(
                "{\"type\":\"Feature\",\"geometry\":null,\"properties\":{}}"));
    }

    @Test
    void testLocationObjConversion() {
        Location expected = buildTestLocation();
        LOCATION_OBJ_T locationObj = LocationUtil.getLocation(expected);
        Location location = LocationUtil.getLocation(locationObj);
        assertEquals(expected, location, "Conversion of Location to jOOQ type and back failed.");
    }

    @Test
    void testLocationRefBaseSub() {
        LOCATION_REF_T locationRef = LocationUtil.getLocationRef("BASE-SUB", "SPK");
        assertAll(() -> assertEquals("SPK", locationRef.getOFFICE_ID()),
                () -> assertEquals("BASE", locationRef.getBASE_LOCATION_ID()),
                () -> assertEquals("SUB", locationRef.getSUB_LOCATION_ID()));
        assertEquals("BASE-SUB", LocationUtil.getLocationId(locationRef));
    }

    @Test
    void testLocationRefBaseOnly() {
        LOCATION_REF_T locationRef = LocationUtil.getLocationRef("BASE", "SPK");
        assertAll(() -> assertEquals("SPK", locationRef.getOFFICE_ID()),
                () -> assertEquals("BASE", locationRef.getBASE_LOCATION_ID()),
                () -> assertNull(locationRef.getSUB_LOCATION_ID()));
        assertEquals("BASE", LocationUtil.getLocationId(locationRef));
    }

    @Test
    void testLookupTypeObjConversion() {
        LookupType expected = buildTestLookupType();
        LOOKUP_TYPE_OBJ_T lookupTypeObjT = LocationUtil.getLookupType(expected);
        LookupType lookupType = LocationUtil.getLookupType(lookupTypeObjT);
        DTOMatch.assertMatch(expected, lookupType);
    }

    private LookupType buildTestLookupType() {
        return new LookupType.Builder()
                .withActive(true)
                .withDisplayValue("display")
                .withOfficeId("SPK")
                .withTooltip("tooltip")
                .build();
    }

    private Location buildTestLocation() {
        return new Location.Builder("TEST_LOCATION2", "EMBANKMENT", ZoneId.of("UTC"),
                50.0, 50.0, "NGVD29", "LRL")
                .withElevation(10.0)
                .withElevationUnits("m")
                .withLocationType("SITE")
                .withCountyName("Sacramento")
                .withNation(Nation.US)
                .withActive(true)
                .withStateInitial("CA")
                .withBoundingOfficeId("LRL")
                .withLongName("TEST_LOCATION")
                .withPublishedLatitude(50.0)
                .withPublishedLongitude(50.0)
                .withDescription("for testing")
                .build();
    }

    @Test
    void getLocationRefWithBaseLocationOnly() {
        LOCATION_REF_T ref = LocationUtil.getLocationRef("Okatibbee", "SAM");

        assertEquals("Okatibbee", ref.getBASE_LOCATION_ID());
        assertNull(ref.getSUB_LOCATION_ID());
        assertEquals("SAM", ref.getOFFICE_ID());
    }

    @Test
    void getLocationRefWithSubLocation() {
        LOCATION_REF_T ref =
              LocationUtil.getLocationRef("Okatibbee-Spillway", "SAM");

        assertEquals("Okatibbee", ref.getBASE_LOCATION_ID());
        assertEquals("Spillway", ref.getSUB_LOCATION_ID());
        assertEquals("SAM", ref.getOFFICE_ID());
    }

    @Test
    void getLocationRefWithHyphenatedSubLocation() {
        LOCATION_REF_T ref =
              LocationUtil.getLocationRef("Okatibbee-Spillway-Gate2", "SAM");

        assertEquals("Okatibbee", ref.getBASE_LOCATION_ID());
        assertEquals("Spillway-Gate2", ref.getSUB_LOCATION_ID());
        assertEquals("SAM", ref.getOFFICE_ID());
    }

    @Test
    void getLocationRefFromCwmsIdPreservesHyphenatedSubLocation() {
        CwmsId cwmsId = new CwmsId.Builder()
              .withName("Okatibbee-Spillway-Gate2")
              .withOfficeId("SAM")
              .build();

        LOCATION_REF_T ref = LocationUtil.getLocationRef(cwmsId);

        assertEquals("Okatibbee", ref.getBASE_LOCATION_ID());
        assertEquals("Spillway-Gate2", ref.getSUB_LOCATION_ID());
        assertEquals("SAM", ref.getOFFICE_ID());
    }

    @Test
    void getLocationRefWithNullCwmsIdReturnsNull() {
        assertNull(LocationUtil.getLocationRef(null));
    }

    @Test
    void getLocationRefWithNullLocationIdReturnsNull() {
        assertNull(LocationUtil.getLocationRef((String) null, "SAM"));
    }

    @Test
    void getLocationRefWithEmptyLocationIdReturnsNull() {
        assertNull(LocationUtil.getLocationRef("", "SAM"));
    }

    @Test
    void locationRefRoundTripPreservesHyphenatedSubLocation() {
        String locationId = "Okatibbee-Spillway-Gate2";

        LOCATION_REF_T ref = LocationUtil.getLocationRef(locationId, "SAM");

        assertEquals(locationId, LocationUtil.getLocationId(ref));
    }
}
