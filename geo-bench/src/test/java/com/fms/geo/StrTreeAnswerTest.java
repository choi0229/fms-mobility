package com.fms.geo;

import java.util.List;

import com.fms.common.geo.Geofence;
import com.fms.common.geo.GeofenceIndex;
import com.fms.common.geo.StrTreeGeofenceIndex;

class StrTreeAnswerTest extends GeofenceAnswerTest {

    @Override
    protected GeofenceIndex create(List<Geofence> geofences) {
        return new StrTreeGeofenceIndex(geofences);
    }
}