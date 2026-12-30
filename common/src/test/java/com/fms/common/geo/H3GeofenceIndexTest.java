package com.fms.common.geo;

import java.util.List;

class H3GeofenceIndexTest extends GeofenceIndexContractTest {

    @Override
    protected GeofenceIndex create(List<Geofence> geofences) {
        return new H3GeofenceIndex(geofences, 11, H3GeofenceIndex.Mode.OVERLAPPING);
    }
}