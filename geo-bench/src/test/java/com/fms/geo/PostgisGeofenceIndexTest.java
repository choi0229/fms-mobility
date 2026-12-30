package com.fms.geo;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.List;

import org.junit.jupiter.api.BeforeAll;

import com.fms.common.geo.Geofence;
import com.fms.common.geo.GeofenceIndex;
import com.fms.common.geo.GeofenceIndexContractTest;

class PostgisGeofenceIndexTest extends GeofenceIndexContractTest {

    @BeforeAll
    static void requireDatabase() {
        assumeTrue(PostgisTestDb.available(), "PostgreSQL에 연결할 수 없어 건너뜀");
    }

    @Override
    protected GeofenceIndex create(List<Geofence> geofences) {
        return PostgisGeofenceIndex.load(PostgisTestDb.dataSource(), "geo_test.contract", geofences);
    }
}