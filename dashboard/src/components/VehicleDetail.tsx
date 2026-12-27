import { useMemo, useState } from 'react';
import type { Alert, Vehicle } from '../api';
import { ENGINE_LIMIT_C, SPEED_LIMIT_KMH } from '../config';
import { chartPoints, formatMinute, formatTime, STATUS_LABEL, statusOf } from '../fleet';
import { useHistory } from '../useHistory';
import { MetricChart } from './MetricChart';

const RANGES = [5, 15, 60];

export function VehicleDetail({ vehicle, openAlerts }: { vehicle: Vehicle; openAlerts: Alert[] }) {
  const [minutes, setMinutes] = useState(15);
  const { history, failed } = useHistory(vehicle, minutes);
  const points = useMemo(() => chartPoints(history?.readings ?? []), [history?.readings]);
  const end = Math.max(Date.now(), points.at(-1)?.time ?? 0);
  const chart = { points, range: [end - minutes * 60_000, end] as [number, number] };

  return (
    <section className="panel detail" aria-labelledby="detail-title">
      <header>
        <h2 id="detail-title">{vehicle.vehicleId}</h2>
        <span className="muted">
          {STATUS_LABEL[statusOf(vehicle, openAlerts)]} · last reading {formatTime(vehicle.eventTime)} ·{' '}
          {vehicle.odometerKm.toLocaleString([], { maximumFractionDigits: 0 })} km in total
        </span>
        <div className="ranges" role="group" aria-label="Time range">
          {RANGES.map((range) => (
            <button key={range} type="button" aria-pressed={range === minutes} onClick={() => setMinutes(range)}>
              {range === 60 ? '1 hour' : `${range} min`}
            </button>
          ))}
        </div>
      </header>

      {failed && <p className="error" role="alert">The history could not be loaded. Trying again shortly.</p>}
      {history && points.length === 0 && <p className="empty">No readings in this period.</p>}

      <div className="charts">
        <MetricChart {...chart} title="Speed" unit="km/h" metric="speed" domain={[0, 120]} ticks={[0, 40, 80, 120]}
          limit={SPEED_LIMIT_KMH} />
        <MetricChart {...chart} title="Engine temperature" unit="°C" metric="temperature" domain={[0, 150]}
          ticks={[0, 50, 100, 150]} limit={ENGINE_LIMIT_C} />
        <MetricChart {...chart} title="Fuel level" unit="%" metric="fuel" domain={[0, 100]} ticks={[0, 25, 50, 75, 100]} />
      </div>

      <div className="tables">
        <div>
          <h3>Recent trips</h3>
          {history?.trips.length ? (
            <table>
              <thead>
                <tr><th>Start</th><th>End</th><th className="number">Distance</th><th className="number">Top speed</th></tr>
              </thead>
              <tbody>
                {history.trips.map((trip) => (
                  <tr key={trip.tripId}>
                    <td>{new Date(trip.startTime).toLocaleDateString()} {formatMinute(trip.startTime)}</td>
                    <td>{formatMinute(trip.endTime)}{trip.provisional && ' (may continue)'}</td>
                    <td className="number">{trip.distanceKm.toFixed(1)} km</td>
                    <td className="number">{trip.maxSpeedKmh.toFixed(0)} km/h</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : <p className="empty">No finished trips yet.</p>}
        </div>
        <details>
          <summary>Values per minute</summary>
          <table>
            <thead>
              <tr>
                <th>Minute</th><th className="number">Average km/h</th><th className="number">Top km/h</th>
                <th className="number">Highest °C</th><th className="number">Lowest fuel</th><th className="number">km</th>
              </tr>
            </thead>
            <tbody>
              {history?.stats.map((row) => (
                <tr key={row.windowStart}>
                  <td>{formatMinute(row.windowStart)}</td>
                  <td className="number">{row.avgSpeedKmh.toFixed(0)}</td>
                  <td className="number">{row.maxSpeedKmh.toFixed(0)}</td>
                  <td className="number">{row.maxEngineTempC.toFixed(0)}</td>
                  <td className="number">{row.minFuelLevelPct.toFixed(0)}%</td>
                  <td className="number">{row.distanceKm.toFixed(2)}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="muted">A minute appears about 2 minutes after it ends, once late readings have arrived.</p>
        </details>
      </div>
    </section>
  );
}
