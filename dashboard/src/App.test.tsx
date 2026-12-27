import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { Alert, Vehicle } from './api';
import { App } from './App';

// FleetMap.test.tsx covers the map.
vi.mock('./components/FleetMap', () => ({ FleetMap: () => null }));

class FakeEventSource {
  static readonly CLOSED = 2;
  static all: FakeEventSource[] = [];
  readyState = 1;
  private listeners = new Map<string, (event: { data: string }) => void>();
  constructor() { FakeEventSource.all.push(this); }
  addEventListener(name: string, listener: (event: { data: string }) => void) { this.listeners.set(name, listener); }
  close() {}
  async emit(name: string, data: unknown = {}) {
    await act(async () => { this.listeners.get(name)?.({ data: JSON.stringify(data) }); });
  }
}

const now = () => new Date().toISOString();
const vehicle = (vehicleId: string, speedKmh: number, eventTime = now()): Vehicle => ({
  vehicleId, eventTime, speedKmh, latitude: 1, longitude: 1, fuelLevelPct: 55, engineTempC: 90, odometerKm: 1000,
});
const overspeed: Alert = {
  alertId: 'a1', vehicleId: 'VEH-002', type: 'OVERSPEED', openedAt: now(), resolvedAt: null,
  value: 95, threshold: 80, latitude: 1, longitude: 1,
};

let openAlerts: Alert[];

beforeEach(() => {
  openAlerts = [];
  FakeEventSource.all = [];
  vi.stubGlobal('EventSource', FakeEventSource);
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} });
  vi.stubGlobal('fetch', vi.fn(async (url: string) => {
    const items = url.startsWith('/api/v1/vehicles?') ? [vehicle('VEH-001', 0), vehicle('VEH-002', 42)]
      : url.startsWith('/api/v1/alerts') ? openAlerts : [];
    return new Response(JSON.stringify({ items, nextCursor: null }));
  }));
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

async function start() {
  render(<App />);
  await FakeEventSource.all[0].emit('ready');
  await screen.findByRole('button', { name: 'VEH-002' });
  return FakeEventSource.all[0];
}

const row = (id: string) => screen.getByRole('button', { name: id }).closest('tr')!;

test('loads the fleet and applies live readings', async () => {
  const stream = await start();
  expect(screen.getByRole('status').textContent).toBe('Live');
  expect(within(row('VEH-001')).getByText('Stopped')).toBeDefined();

  await stream.emit('vehicles', [vehicle('VEH-001', 33, new Date(Date.now() + 1000).toISOString())]);
  expect(within(row('VEH-001')).getByText('Moving')).toBeDefined();
  expect(within(row('VEH-001')).getByText('33')).toBeDefined();
});

test('shows a live alert and marks it resolved', async () => {
  const stream = await start();
  await stream.emit('alert', overspeed);
  expect(screen.getByText('1 open')).toBeDefined();
  expect(within(row('VEH-002')).getByText('1 alert')).toBeDefined();

  await stream.emit('alert', { ...overspeed, resolvedAt: now() });
  expect(screen.getByText('0 open')).toBeDefined();
  expect(screen.getByText('Resolved')).toBeDefined();
});

test('after a reconnect, forgets alerts that ended in the meantime', async () => {
  openAlerts = [overspeed];
  const stream = await start();
  expect(await screen.findByText('1 open')).toBeDefined();
  openAlerts = [{ ...overspeed, resolvedAt: now() }];
  await stream.emit('error');
  expect(screen.getByRole('status').textContent).toBe('Connection lost, retrying');
  await stream.emit('ready');
  expect(await screen.findByText('0 open')).toBeDefined();
});

test('opens a new stream when the browser has given up', async () => {
  const stream = await start();
  vi.useFakeTimers();
  stream.readyState = FakeEventSource.CLOSED;
  await stream.emit('error');
  act(() => { vi.advanceTimersByTime(3000); });
  expect(FakeEventSource.all).toHaveLength(2);
});

test('filters the list and opens a vehicle', async () => {
  await start();
  fireEvent.change(screen.getByLabelText('Show'), { target: { value: 'moving' } });
  expect(screen.queryByRole('button', { name: 'VEH-001' })).toBeNull();

  fireEvent.click(screen.getByRole('button', { name: 'VEH-002' }));
  expect(await screen.findByRole('heading', { name: 'VEH-002' }, { timeout: 5000 })).toBeDefined();
  expect(await screen.findByText('No readings in this period.')).toBeDefined();
  fireEvent.click(screen.getByRole('button', { name: '1 hour' }));
  expect(screen.getByRole('button', { name: '1 hour' }).getAttribute('aria-pressed')).toBe('true');
});
