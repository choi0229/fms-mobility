package com.fms.common.geo;

import java.util.List;

class StrTreeGeofenceIndexTest extends GeofenceIndexContractTest {

    @Override
    protected GeofenceIndex create(List<Geofence> geofences) {
        return new StrTreeGeofenceIndex(geofences);
    }
}