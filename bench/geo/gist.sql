CREATE INDEX parking_lot_geom_gist ON geo.parking_lot USING GIST (geom);
ANALYZE geo.parking_lot;