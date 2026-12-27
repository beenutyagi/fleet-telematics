import L from 'leaflet';
import 'leaflet/dist/leaflet.css';
import { useEffect, useRef } from 'react';
import type { Alert, Vehicle } from '../api';
import { GEOFENCE } from '../config';
import { STATUS_LABEL, statusOf } from '../fleet';

interface Props {
  vehicles: Vehicle[];
  openAlerts: Map<string, Alert[]>;
  selectedId: string | null;
  onSelect: (id: string) => void;
}

// The map tiles are always light, so these colours do not change in dark mode.
const COLOURS = { moving: '#257de0', stopped: '#666666', offline: '#ffffff', alert: '#dc3c3d' };

/** Uses Leaflet directly, because the react-leaflet wrapper has a restrictive licence. */
export function FleetMap({ vehicles, openAlerts, selectedId, onSelect }: Props) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<L.Map | null>(null);
  const markers = useRef(new Map<string, L.CircleMarker>());
  const select = useRef(onSelect);
  select.current = onSelect;

  useEffect(() => {
    const created = L.map(container.current!);
    const centre: L.LatLngTuple = [GEOFENCE.latitude, GEOFENCE.longitude];
    // Set the view first, because Leaflet cannot place circles on a map without a position.
    created.fitBounds(L.latLng(centre).toBounds(GEOFENCE.radiusKm * 2000));
    // OpenStreetMap's tile policy: this exact URL, visible attribution, no bulk or offline downloads.
    L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
      maxZoom: 19,
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
    }).addTo(created);
    L.circle(centre, {
      radius: GEOFENCE.radiusKm * 1000, color: '#191919', weight: 1.5, dashArray: '6 4', fill: false, interactive: false,
    }).addTo(created);
    map.current = created;
    const known = markers.current;
    return () => {
      known.clear();
      created.remove();
    };
  }, []);

  useEffect(() => {
    for (const vehicle of vehicles) {
      const { vehicleId } = vehicle;
      let marker = markers.current.get(vehicleId);
      if (!marker) {
        marker = L.circleMarker([vehicle.latitude, vehicle.longitude])
          .on('click', () => select.current(vehicleId))
          .bindTooltip('')
          .addTo(map.current!);
        markers.current.set(vehicleId, marker);
      }
      const alerts = openAlerts.get(vehicleId) ?? [];
      const status = statusOf(vehicle, alerts);
      const hasAlert = alerts.some((a) => a.type !== 'OFFLINE');
      const selected = vehicleId === selectedId;
      marker.setLatLng([vehicle.latitude, vehicle.longitude]);
      marker.setRadius(selected ? 10 : hasAlert ? 8 : 6);
      marker.setStyle({
        fillColor: hasAlert ? COLOURS.alert : COLOURS[status],
        fillOpacity: 1,
        color: selected ? '#191919' : status === 'offline' ? '#666666' : '#ffffff',
        weight: selected ? 3 : 2,
      });
      if (selected || hasAlert) marker.bringToFront();
      // An element, not a string, because Leaflet treats strings as HTML.
      const label = document.createElement('span');
      label.textContent = `${vehicleId} · ${STATUS_LABEL[status]}${hasAlert ? ' · Alert' : ''}`;
      marker.setTooltipContent(label);
    }
  }, [vehicles, openAlerts, selectedId]);

  useEffect(() => {
    const marker = selectedId && markers.current.get(selectedId);
    if (marker && !map.current!.getBounds().contains(marker.getLatLng())) map.current!.panTo(marker.getLatLng());
  }, [selectedId]);

  return (
    <section className="panel map" aria-label="Map of the fleet">
      <div ref={container} className="map-canvas" />
      <ul className="legend">
        <li><span className="dot moving" />Moving</li>
        <li><span className="dot stopped" />Stopped</li>
        <li><span className="dot offline" />Offline</li>
        <li><span className="dot alert" />Alert</li>
        <li><span className="fence-key" />Geofence</li>
      </ul>
    </section>
  );
}
