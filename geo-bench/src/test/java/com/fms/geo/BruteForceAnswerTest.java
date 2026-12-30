package com.fms.geo;

import com.fms.common.geo.BruteForceGeofenceIndex;
import com.fms.common.geo.Geofence;
import com.fms.common.geo.GeofenceIndex;

import java.util.List;

class BruteForceAnswerTest extends GeofenceAnswerTest {

    @Override
    protected GeofenceIndex create(List<Geofence> geofences) {
        return new BruteForceGeofenceIndex(geofences);
    }
}
