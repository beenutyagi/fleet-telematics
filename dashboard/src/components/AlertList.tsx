import type { Alert } from '../api';
import { ALERT_LABEL, describeAlert, formatTime } from '../fleet';

interface Props {
  alerts: Alert[];
  onSelect: (vehicleId: string) => void;
}

const SHOWN = 100;

export function AlertList({ alerts, onSelect }: Props) {
  const open = alerts.filter((a) => !a.resolvedAt);
  const ordered = [...open, ...alerts.filter((a) => a.resolvedAt)].slice(0, SHOWN);

  return (
    <section className="panel alerts" aria-labelledby="alerts-title">
      <h2 id="alerts-title">Alerts <span className="muted">{open.length} open</span></h2>
      <div className="scroll">
        <ul>
          {ordered.map((alert) => (
            <li key={alert.alertId}>
              <button type="button" className={alert.resolvedAt ? 'resolved' : 'open'}
                onClick={() => onSelect(alert.vehicleId)}>
                <span className="alert-title">
                  <span className={`dot ${alert.resolvedAt ? 'stopped' : 'alert'}`} aria-hidden="true" />
                  {ALERT_LABEL[alert.type]}
                  <span className="alert-state">{alert.resolvedAt ? 'Resolved' : 'Open'}</span>
                </span>
                <span className="muted">{alert.vehicleId} · {describeAlert(alert)}</span>
                <span className="muted">
                  {formatTime(alert.openedAt)}{alert.resolvedAt && ` to ${formatTime(alert.resolvedAt)}`}
                </span>
              </button>
            </li>
          ))}
        </ul>
        {alerts.length === 0 && <p className="empty">No alerts yet.</p>}
      </div>
    </section>
  );
}
