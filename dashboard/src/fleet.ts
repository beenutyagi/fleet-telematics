import type { Alert, AlertType, Vehicle } from './api';
import { MOVING_SPEED_KMH } from './config';

/** Resolved alerts kept for the alert list. Open alerts are always kept. */
const RESOLVED_KEPT = 100;

export type VehicleStatus = 'moving' | 'stopped' | 'offline';

export function mergeVehicles(current: Map<string, Vehicle>, updates: Vehicle[]): Map<string, Vehicle> {
  const merged = new Map(current);
  for (const update of updates) {
    const known = merged.get(update.vehicleId);
    if (!known || Date.parse(update.eventTime) > Date.parse(known.eventTime)) merged.set(update.vehicleId, update);
  }
  return merged;
}

/** Combines alert lists, newest first. An alert never goes back from resolved to open. */
export function mergeAlerts(...lists: Alert[][]): Alert[] {
  const byId = new Map<string, Alert>();
  for (const alert of lists.flat()) {
    if (!byId.get(alert.alertId)?.resolvedAt) byId.set(alert.alertId, alert);
  }
  let resolved = 0;
  return [...byId.values()]
    .sort((a, b) => Date.parse(b.openedAt) - Date.parse(a.openedAt))
    .filter((alert) => !alert.resolvedAt || ++resolved <= RESOLVED_KEPT);
}

export function openAlertsByVehicle(alerts: Alert[]): Map<string, Alert[]> {
  const result = new Map<string, Alert[]>();
  for (const alert of alerts) {
    if (!alert.resolvedAt) result.set(alert.vehicleId, [...(result.get(alert.vehicleId) ?? []), alert]);
  }
  return result;
}

export function statusOf(vehicle: Vehicle, openAlerts: Alert[] = []): VehicleStatus {
  if (openAlerts.some((alert) => alert.type === 'OFFLINE')) return 'offline';
  return vehicle.speedKmh >= MOVING_SPEED_KMH ? 'moving' : 'stopped';
}

export const STATUS_LABEL: Record<VehicleStatus, string> = {
  moving: 'Moving',
  stopped: 'Stopped',
  offline: 'Offline',
};

export const ALERT_LABEL: Record<AlertType, string> = {
  OVERSPEED: 'Overspeed',
  ENGINE_OVERHEAT: 'Engine overheating',
  FUEL_DROP: 'Sudden fuel drop',
  GEOFENCE_EXIT: 'Left the geofence',
  OFFLINE: 'Offline',
};

export function describeAlert({ type, value, threshold }: Alert): string {
  switch (type) {
    case 'OVERSPEED':
      return `${value.toFixed(0)} km/h, limit ${threshold}`;
    case 'ENGINE_OVERHEAT':
      return `${value.toFixed(0)} °C, limit ${threshold}`;
    case 'FUEL_DROP':
      // The value is only the drop when the alert opened, and the level may have kept falling.
      return `Fell more than ${threshold}% within 2 minutes`;
    case 'GEOFENCE_EXIT':
      return `${value.toFixed(1)} km from the centre, limit ${threshold}`;
    case 'OFFLINE':
      return `No data for ${threshold} s`;
  }
}

export interface ChartPoint {
  time: number;
  speed: number | null;
  temperature: number | null;
  fuel: number | null;
}

const GAP_MS = 10_000;

/**
 * Prepares readings, oldest first, for the charts. Long histories are thinned to about `maxPoints`. An
 * empty point goes into each gap, so the line breaks instead of suggesting data that does not exist.
 */
export function chartPoints(readings: Vehicle[], maxPoints = 600): ChartPoint[] {
  const step = Math.ceil(readings.length / maxPoints) || 1;
  const points: ChartPoint[] = [];
  let previous: number | null = null;
  readings.forEach((reading, index) => {
    const time = Date.parse(reading.eventTime);
    const afterGap = previous !== null && time - previous > GAP_MS;
    if (afterGap) points.push({ time: previous! + 1, speed: null, temperature: null, fuel: null });
    if (afterGap || index % step === 0 || index === readings.length - 1) {
      points.push({ time, speed: reading.speedKmh, temperature: reading.engineTempC, fuel: reading.fuelLevelPct });
    }
    previous = time;
  });
  return points;
}

export const formatTime = (time: string | number) =>
  new Date(time).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });

export const formatMinute = (time: string | number) =>
  new Date(time).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
