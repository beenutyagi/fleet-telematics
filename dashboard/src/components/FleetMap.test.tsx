import { cleanup, fireEvent, render } from '@testing-library/react';
import { afterEach, expect, test, vi } from 'vitest';
import type { Vehicle } from '../api';
import { FleetMap } from './FleetMap';

afterEach(cleanup);

const vehicle = (vehicleId: string): Vehicle => ({
  vehicleId, eventTime: '2026-01-01T00:00:00Z', speedKmh: 40, latitude: 12.97, longitude: 77.59,
  fuelLevelPct: 50, engineTempC: 90, odometerKm: 1,
});

test('draws the geofence and one marker per vehicle, and reports clicks', () => {
  const onSelect = vi.fn();
  const props = { openAlerts: new Map(), selectedId: null, onSelect };
  const { container, rerender } = render(<FleetMap {...props} vehicles={[vehicle('V-1')]} />);
  rerender(<FleetMap {...props} vehicles={[vehicle('V-1'), vehicle('V-2')]} />);

  expect(container.querySelectorAll('.leaflet-overlay-pane path')).toHaveLength(3);
  const markers = container.querySelectorAll('path.leaflet-interactive');
  expect(markers).toHaveLength(2);
  fireEvent.click(markers[0]);
  expect(onSelect).toHaveBeenCalledWith('V-1');
});

test('shows the attribution that OpenStreetMap requires', () => {
  const { container } = render(<FleetMap vehicles={[]} openAlerts={new Map()} selectedId={null} onSelect={() => {}} />);
  expect(container.querySelector('.leaflet-control-attribution')?.textContent).toContain('OpenStreetMap');
});
