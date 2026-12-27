import { useState } from 'react';
import type { Alert, Vehicle } from '../api';
import { STATUS_LABEL, statusOf, type VehicleStatus } from '../fleet';

interface Props {
  vehicles: Vehicle[];
  openAlerts: Map<string, Alert[]>;
  selectedId: string | null;
  onSelect: (id: string) => void;
}

type Filter = 'all' | 'alerts' | VehicleStatus;

export function FleetList({ vehicles, openAlerts, selectedId, onSelect }: Props) {
  const [search, setSearch] = useState('');
  const [filter, setFilter] = useState<Filter>('all');

  const shown = vehicles.filter((vehicle) => {
    const alerts = openAlerts.get(vehicle.vehicleId);
    const matches = filter === 'all' || (filter === 'alerts' ? !!alerts : statusOf(vehicle, alerts) === filter);
    return matches && vehicle.vehicleId.toLowerCase().includes(search.trim().toLowerCase());
  });

  return (
    <section className="panel fleet" aria-labelledby="fleet-title">
      <h2 id="fleet-title">Fleet</h2>
      <div className="filters">
        <input type="search" placeholder="Find a vehicle" aria-label="Find a vehicle" value={search}
          onChange={(e) => setSearch(e.target.value)} />
        <select aria-label="Show" value={filter} onChange={(e) => setFilter(e.target.value as Filter)}>
          <option value="all">All</option>
          <option value="alerts">With alerts</option>
          <option value="moving">Moving</option>
          <option value="stopped">Stopped</option>
          <option value="offline">Offline</option>
        </select>
      </div>
      <div className="scroll">
        <table>
          <thead>
            <tr><th>Vehicle</th><th>Status</th><th className="number">km/h</th><th className="number">Fuel</th></tr>
          </thead>
          <tbody>
            {shown.map((vehicle) => {
              const alerts = openAlerts.get(vehicle.vehicleId) ?? [];
              const status = statusOf(vehicle, alerts);
              // The offline alert is already visible as the status.
              const others = alerts.filter((a) => a.type !== 'OFFLINE').length;
              return (
                <tr key={vehicle.vehicleId} className={vehicle.vehicleId === selectedId ? 'selected' : undefined}
                  onClick={() => onSelect(vehicle.vehicleId)}>
                  <td>
                    <button type="button" aria-pressed={vehicle.vehicleId === selectedId}>{vehicle.vehicleId}</button>
                  </td>
                  <td>
                    <span className={`dot ${others ? 'alert' : status}`} aria-hidden="true" />
                    {STATUS_LABEL[status]}
                    {others > 0 && <span className="badge">{others} {others === 1 ? 'alert' : 'alerts'}</span>}
                  </td>
                  <td className="number">{status === 'offline' ? '–' : vehicle.speedKmh.toFixed(0)}</td>
                  <td className="number">{vehicle.fuelLevelPct.toFixed(0)}%</td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {shown.length === 0 && <p className="empty">No vehicles match.</p>}
      </div>
    </section>
  );
}
