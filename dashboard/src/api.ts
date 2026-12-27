export interface Vehicle {
  vehicleId: string;
  eventTime: string;
  speedKmh: number;
  latitude: number;
  longitude: number;
  fuelLevelPct: number;
  engineTempC: number;
  odometerKm: number;
}

export type AlertType = 'OVERSPEED' | 'ENGINE_OVERHEAT' | 'FUEL_DROP' | 'GEOFENCE_EXIT' | 'OFFLINE';

export interface Alert {
  alertId: string;
  vehicleId: string;
  type: AlertType;
  openedAt: string;
  resolvedAt: string | null;
  value: number;
  threshold: number;
  latitude: number;
  longitude: number;
}

export interface Trip {
  tripId: string;
  startTime: string;
  endTime: string;
  distanceKm: number;
  maxSpeedKmh: number;
  provisional: boolean;
}

export interface MinuteStats {
  windowStart: string;
  avgSpeedKmh: number;
  maxSpeedKmh: number;
  maxEngineTempC: number;
  minFuelLevelPct: number;
  distanceKm: number;
}

interface Page<T> {
  items: T[];
  nextCursor: string | null;
}

type Params = Record<string, string | number>;

async function getPage<T>(path: string, params: Params, signal?: AbortSignal): Promise<Page<T>> {
  const query = new URLSearchParams(Object.entries(params).map(([key, value]) => [key, String(value)]));
  const response = await fetch(`/api/v1${path}?${query}`, { signal });
  if (!response.ok) throw new Error(`The API answered ${response.status}`);
  return response.json();
}

async function getAll<T>(path: string, params: Params, signal?: AbortSignal): Promise<T[]> {
  const items: T[] = [];
  let cursor: string | null = null;
  do {
    const page: Page<T> = await getPage<T>(path, cursor ? { ...params, cursor } : params, signal);
    items.push(...page.items);
    cursor = page.nextCursor;
  } while (cursor);
  return items;
}

const vehiclePath = (id: string) => `/vehicles/${encodeURIComponent(id)}`;

export const getVehicles = (signal?: AbortSignal) => getAll<Vehicle>('/vehicles', { limit: 500 }, signal);

export const getOpenAlerts = (signal?: AbortSignal) =>
  getAll<Alert>('/alerts', { status: 'OPEN', limit: 500 }, signal);

export const getRecentAlerts = async (signal?: AbortSignal) =>
  (await getPage<Alert>('/alerts', { limit: 50 }, signal)).items;

/** Newest first. */
export const getReadings = async (id: string, from: Date, signal?: AbortSignal) =>
  (await getPage<Vehicle>(`${vehiclePath(id)}/telemetry`, { from: from.toISOString(), limit: 3600 }, signal)).items;

export const getMinuteStats = async (id: string, from: Date, signal?: AbortSignal) =>
  (await getPage<MinuteStats>(`${vehiclePath(id)}/stats`, { from: from.toISOString(), limit: 60 }, signal)).items;

export const getTrips = async (id: string, signal?: AbortSignal) =>
  (await getPage<Trip>(`${vehiclePath(id)}/trips`, { limit: 5 }, signal)).items;
