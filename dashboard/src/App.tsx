import { lazy, Suspense, useMemo, useState } from 'react';
import { AlertList } from './components/AlertList';
import { FleetList } from './components/FleetList';
import { FleetMap } from './components/FleetMap';
import { openAlertsByVehicle, statusOf } from './fleet';
import { useFleet, type Connection } from './useFleet';

// The chart library is large, so it loads when the first vehicle is opened.
const VehicleDetail = lazy(() => import('./components/VehicleDetail').then((m) => ({ default: m.VehicleDetail })));

const CONNECTION_LABEL: Record<Connection, string> = {
  connecting: 'Connecting',
  live: 'Live',
  lost: 'Connection lost, retrying',
};

export function App() {
  const { vehicles, alerts, connection } = useFleet();
  const [selectedId, setSelectedId] = useState<string | null>(null);

  const list = useMemo(
    () => [...vehicles.values()].sort((a, b) => a.vehicleId.localeCompare(b.vehicleId, undefined, { numeric: true })),
    [vehicles],
  );
  const openAlerts = useMemo(() => openAlertsByVehicle(alerts), [alerts]);
  const selected = selectedId ? vehicles.get(selectedId) : undefined;

  const count = { moving: 0, stopped: 0, offline: 0 };
  for (const vehicle of list) count[statusOf(vehicle, openAlerts.get(vehicle.vehicleId))]++;
  const tiles = [
    ['Vehicles', list.length],
    ['Moving', count.moving],
    ['Stopped', count.stopped],
    ['Offline', count.offline],
    ['Open alerts', alerts.filter((a) => !a.resolvedAt).length],
  ] as const;

  return (
    <main>
      <header className="top">
        <h1>Fleet Telematics</h1>
        <span className="muted">Simulated vehicles</span>
        <span role="status" className={`connection ${connection}`}>
          <span className="dot" aria-hidden="true" />{CONNECTION_LABEL[connection]}
        </span>
      </header>
      <dl className="tiles">
        {tiles.map(([label, value]) => (
          <div key={label}><dt>{label}</dt><dd>{value}</dd></div>
        ))}
      </dl>
      <div className="overview">
        <FleetList vehicles={list} openAlerts={openAlerts} selectedId={selectedId} onSelect={setSelectedId} />
        <FleetMap vehicles={list} openAlerts={openAlerts} selectedId={selectedId} onSelect={setSelectedId} />
        <AlertList alerts={alerts} onSelect={setSelectedId} />
      </div>
      {selected
        ? (
          <Suspense fallback={<p className="panel empty">Loading charts…</p>}>
            <VehicleDetail vehicle={selected} openAlerts={openAlerts.get(selected.vehicleId) ?? []} />
          </Suspense>
        )
        : <p className="panel empty">Select a vehicle to see its charts and trips.</p>}
    </main>
  );
}
