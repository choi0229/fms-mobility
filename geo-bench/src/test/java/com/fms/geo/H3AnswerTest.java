package com.fms.geo;

import java.util.List;

import com.fms.common.geo.Geofence;
import com.fms.common.geo.GeofenceIndex;
import com.fms.common.geo.H3GeofenceIndex;

class H3AnswerTest extends GeofenceAnswerTest {

    @Override
    protected GeofenceIndex create(List<Geofence> geofences) {
        return new H3GeofenceIndex(geofences, 11, H3GeofenceIndex.Mode.OVERLAPPING);
    }
}