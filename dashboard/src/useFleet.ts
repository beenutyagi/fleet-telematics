import { useEffect, useState } from 'react';
import { getOpenAlerts, getRecentAlerts, getVehicles, type Alert, type Vehicle } from './api';
import { mergeAlerts, mergeVehicles } from './fleet';

export type Connection = 'connecting' | 'live' | 'lost';

const REFRESH_MS = 30_000;
const RECONNECT_MS = 3_000;

/**
 * Current vehicles and alerts. The REST API gives the starting point and the live stream keeps it up to
 * date. A regular reload corrects anything missed, because the stream does not repeat messages.
 */
export function useFleet() {
  const [vehicles, setVehicles] = useState<Map<string, Vehicle>>(new Map());
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [connection, setConnection] = useState<Connection>('connecting');

  useEffect(() => {
    const controller = new AbortController();
    let source: EventSource;
    let reconnect: ReturnType<typeof setTimeout>;
    // Alerts can reach the stream before the database, so keep the latest ones when reloading.
    let sinceReload: Alert[] = [];

    async function reload() {
      const before = sinceReload;
      sinceReload = [];
      try {
        const [loaded, open, recent] = await Promise.all([
          getVehicles(controller.signal),
          getOpenAlerts(controller.signal),
          getRecentAlerts(controller.signal),
        ]);
        setVehicles((current) => mergeVehicles(current, loaded));
        setAlerts(mergeAlerts(open, recent, before, sinceReload));
      } catch {
        // Keep showing the last known data. The next reload tries again.
        sinceReload = [...before, ...sinceReload];
      }
    }

    function connect() {
      source = new EventSource('/api/v1/stream');
      source.addEventListener('ready', () => {
        setConnection('live');
        void reload();
      });
      source.addEventListener('vehicles', (event) => {
        const updates: Vehicle[] = JSON.parse(event.data);
        setVehicles((current) => mergeVehicles(current, updates));
      });
      source.addEventListener('alert', (event) => {
        const alert: Alert = JSON.parse(event.data);
        sinceReload.push(alert);
        setAlerts((current) => mergeAlerts(current, [alert]));
      });
      source.addEventListener('error', () => {
        setConnection('lost');
        // Browsers retry a dropped connection, but give up after an error status such as 502.
        if (source.readyState === EventSource.CLOSED) {
          clearTimeout(reconnect);
          reconnect = setTimeout(connect, RECONNECT_MS);
        }
      });
    }

    connect();
    const refresh = setInterval(reload, REFRESH_MS);
    return () => {
      controller.abort();
      clearInterval(refresh);
      clearTimeout(reconnect);
      source.close();
    };
  }, []);

  return { vehicles, alerts, connection };
}
