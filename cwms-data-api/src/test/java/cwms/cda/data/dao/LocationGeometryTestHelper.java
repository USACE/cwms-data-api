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

package cwms.cda.data.dao;

import cwms.cda.data.dao.location.kind.LocationUtil;
import cwms.cda.data.dto.Location;
import cwms.cda.features.CdaFeatures;
import java.util.function.Supplier;
import org.geojson.GeometryCollection;
import org.geojson.Point;
import org.togglz.core.context.FeatureContext;
import org.togglz.core.manager.FeatureManager;

import static org.junit.jupiter.api.Assertions.*;

public final class LocationGeometryTestHelper {
    private static final String TEST_GEOMETRY_JSON = "{\"type\":\"GeometryCollection\",\"geometries\":["
            + "{\"type\":\"Point\",\"coordinates\":[-121.5,38.5]}]}";
    private static final double TEST_LONGITUDE = -121.5;
    private static final double TEST_LATITUDE = 38.5;

    private LocationGeometryTestHelper() {
        throw new AssertionError("Utility class");
    }

    public static boolean setLocationGeometryFeature(boolean active) {
        FeatureManager featureManager = FeatureContext.getFeatureManager();
        boolean wasActive = featureManager.isActive(CdaFeatures.LOCATION_GEOMETRY);
        if (active) {
            featureManager.enable(CdaFeatures.LOCATION_GEOMETRY);
        } else {
            featureManager.disable(CdaFeatures.LOCATION_GEOMETRY);
        }
        return wasActive;
    }

    public static <T> T withLocationGeometryFeature(boolean active, Supplier<T> action) {
        boolean wasActive = setLocationGeometryFeature(active);
        try {
            return action.get();
        } finally {
            setLocationGeometryFeature(wasActive);
        }
    }

    public static Location withTestGeometry(Location location) {
        GeometryCollection geometry = LocationUtil.fromGeoJson(TEST_GEOMETRY_JSON);
        return new Location.Builder(location).withGeometry(geometry).build();
    }

    public static void assertTestGeometry(Location location) {
        assertNotNull(location);
        assertTrue(location.getGeometry().isPresent(), "Expected location geometry");
        GeometryCollection geometry = location.getGeometry().get();
        assertEquals(1, geometry.getGeometries().size());
        assertInstanceOf(Point.class, geometry.getGeometries().get(0));
        Point point = (Point) geometry.getGeometries().get(0);
        assertEquals(TEST_LONGITUDE, point.getCoordinates().getLongitude(), 0.000001);
        assertEquals(TEST_LATITUDE, point.getCoordinates().getLatitude(), 0.000001);
    }

    public static void assertNoTestGeometry(Location location) {
        assertNotNull(location);
        assertFalse(location.getGeometry().isPresent(), "Expected location geometry to be omitted");
    }
}