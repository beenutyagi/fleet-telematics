/**
 * Values drawn on the map and charts. They must match `processor.alerts` in the processor's
 * application.yml, which decides when alerts are raised.
 */
export const GEOFENCE = { latitude: 12.9716, longitude: 77.5946, radiusKm: 20 };
export const SPEED_LIMIT_KMH = 80;
export const ENGINE_LIMIT_C = 110;

/** Slowest speed shown as moving. Matches `processor.moving-speed-kmh`. */
export const MOVING_SPEED_KMH = 5;
