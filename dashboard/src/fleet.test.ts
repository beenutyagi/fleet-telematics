import { describe, expect, test } from 'vitest';
import type { Alert, Vehicle } from './api';
import { chartPoints, describeAlert, mergeAlerts, mergeVehicles, openAlertsByVehicle, statusOf } from './fleet';

const at = (second: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, second)).toISOString();

const vehicle = (second: number, speedKmh = 40): Vehicle => ({
  vehicleId: 'V-1', eventTime: at(second), speedKmh, latitude: 1, longitude: 1, fuelLevelPct: 50, engineTempC: 90, odometerKm: 1,
});

const alert = (alertId: string, second: number, resolvedAt: string | null = null): Alert => ({
  alertId, vehicleId: 'V-1', type: 'OVERSPEED', openedAt: at(second), resolvedAt, value: 95.4, threshold: 80, latitude: 1, longitude: 1,
});

test('an older reading never replaces a newer one', () => {
  const current = mergeVehicles(new Map(), [vehicle(10, 60)]);
  expect(mergeVehicles(current, [vehicle(5, 10)]).get('V-1')?.speedKmh).toBe(60);
  expect(mergeVehicles(current, [vehicle(11, 20)]).get('V-1')?.speedKmh).toBe(20);
});

test('compares times by value, because their text can have different lengths', () => {
  const current = mergeVehicles(new Map(), [{ ...vehicle(0, 1), eventTime: '2026-01-01T00:00:00Z' }]);
  const later = { ...vehicle(0, 2), eventTime: '2026-01-01T00:00:00.500Z' };
  expect(mergeVehicles(current, [later]).get('V-1')?.speedKmh).toBe(2);
});

describe('mergeAlerts', () => {
  test('sorts newest first and shows each alert once', () => {
    expect(mergeAlerts([alert('a', 1)], [alert('b', 2), alert('a', 1)]).map((a) => a.alertId)).toEqual(['b', 'a']);
  });

  test('a resolved alert stays resolved when an old copy arrives', () => {
    const merged = mergeAlerts([alert('a', 1, at(5))], [alert('a', 1)]);
    expect(merged[0].resolvedAt).toBe(at(5));
  });

  test('drops old resolved alerts but no open ones', () => {
    const resolved = Array.from({ length: 150 }, (_, i) => alert(`r${i}`, i + 1, at(999)));
    const merged = mergeAlerts([alert('open', 0)], resolved);
    expect(merged).toHaveLength(101);
    expect(merged.at(-1)?.alertId).toBe('open');
  });
});

test('status comes from the offline alert first, then the speed', () => {
  const open = openAlertsByVehicle([{ ...alert('a', 1), type: 'OFFLINE' }, alert('b', 1, at(2))]).get('V-1');
  expect(open).toHaveLength(1);
  expect(statusOf(vehicle(1), open)).toBe('offline');
  expect(statusOf(vehicle(1))).toBe('moving');
  expect(statusOf(vehicle(1, 0))).toBe('stopped');
});

test('describes an alert with its value and limit', () => {
  expect(describeAlert(alert('a', 1))).toBe('95 km/h, limit 80');
});

describe('chartPoints', () => {
  test('breaks the line where readings are missing', () => {
    const points = chartPoints([vehicle(0), vehicle(1), vehicle(30)]);
    expect(points.map((p) => p.speed)).toEqual([40, 40, null, 40]);
  });

  test('thins long histories but keeps the newest reading', () => {
    const points = chartPoints(Array.from({ length: 3600 }, (_, i) => vehicle(i, i)));
    expect(points.length).toBeLessThanOrEqual(601);
    expect(points.at(-1)?.speed).toBe(3599);
    expect(points.every((p) => p.speed !== null)).toBe(true);
  });
});
