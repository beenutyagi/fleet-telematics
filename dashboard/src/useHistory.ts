import { useEffect, useState } from 'react';
import { getMinuteStats, getReadings, getTrips, type MinuteStats, type Trip, type Vehicle } from './api';

const REFRESH_MS = 30_000;

interface History {
  key: string;
  /** Oldest first. */
  readings: Vehicle[];
  stats: MinuteStats[];
  trips: Trip[];
}

/** History of one vehicle for the last minutes, extended by its live readings. */
export function useHistory(vehicle: Vehicle, minutes: number) {
  const { vehicleId } = vehicle;
  const key = `${vehicleId}/${minutes}`;
  const [history, setHistory] = useState<History | null>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    async function load() {
      const from = new Date(Date.now() - minutes * 60_000);
      try {
        const [readings, stats, trips] = await Promise.all([
          getReadings(vehicleId, from, controller.signal),
          getMinuteStats(vehicleId, from, controller.signal),
          getTrips(vehicleId, controller.signal),
        ]);
        readings.reverse();
        setHistory((current) => {
          // Keep live readings that the database did not have yet.
          const last = readings.at(-1);
          const newer = current?.key === key
            ? current.readings.filter((r) => !last || Date.parse(r.eventTime) > Date.parse(last.eventTime))
            : [];
          return { key, readings: [...readings, ...newer], stats, trips };
        });
        setFailed(false);
      } catch {
        if (!controller.signal.aborted) setFailed(true);
      }
    }
    void load();
    // Readings that a vehicle buffered while offline only appear in the database.
    const refresh = setInterval(load, REFRESH_MS);
    return () => {
      controller.abort();
      clearInterval(refresh);
    };
  }, [key, vehicleId, minutes]);

  useEffect(() => {
    setHistory((current) => {
      if (current?.key !== key) return current;
      const oldest = Date.now() - minutes * 60_000;
      const time = Date.parse(vehicle.eventTime);
      const last = current.readings.at(-1);
      if (time < oldest || (last && time <= Date.parse(last.eventTime))) return current;
      const kept = current.readings.filter((r) => Date.parse(r.eventTime) >= oldest);
      return { ...current, readings: [...kept, vehicle] };
    });
  }, [vehicle, key, minutes]);

  return { history: history?.key === key ? history : null, failed };
}
