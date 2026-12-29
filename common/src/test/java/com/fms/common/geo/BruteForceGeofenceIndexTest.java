package com.fms.common.geo;

import java.util.List;

class BruteForceGeofenceIndexTest extends GeofenceIndexContractTest {

    @Override
    protected GeofenceIndex create(List<Geofence> geofences) {
        return new BruteForceGeofenceIndex(geofences);
    }
}
