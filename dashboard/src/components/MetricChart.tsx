import { CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { formatMinute, formatTime, type ChartPoint } from '../fleet';

interface Props {
  title: string;
  unit: string;
  metric: 'speed' | 'temperature' | 'fuel';
  points: ChartPoint[];
  range: [number, number];
  domain: [number, number];
  ticks: number[];
  limit?: number;
}

const tick = { fill: 'var(--text-secondary)', fontSize: 12 };

export function MetricChart({ title, unit, metric, points, range, domain, ticks, limit }: Props) {
  const latest = points.at(-1)?.[metric];
  return (
    <figure className="chart">
      <figcaption>
        {title}
        <strong>{latest == null ? '–' : `${latest.toFixed(0)} ${unit}`}</strong>
      </figcaption>
      <ResponsiveContainer width="100%" height={180}>
        <LineChart data={points} margin={{ top: 16, right: 12, bottom: 0, left: 0 }} accessibilityLayer>
          <CartesianGrid vertical={false} stroke="var(--grid)" />
          <XAxis dataKey="time" type="number" domain={range} allowDataOverflow tickFormatter={formatMinute}
            tick={tick} stroke="var(--axis)" tickLine={false} minTickGap={40} />
          <YAxis domain={domain} ticks={ticks} width={36} tick={tick} axisLine={false} tickLine={false} />
          {limit !== undefined && (
            <ReferenceLine y={limit} stroke="var(--text-secondary)" strokeWidth={1.5} strokeDasharray="6 4"
              label={{ value: `Limit ${limit} ${unit}`, position: 'insideTopLeft', dy: -16, fill: 'var(--text-secondary)', fontSize: 12 }} />
          )}
          <Tooltip isAnimationActive={false} cursor={{ stroke: 'var(--axis)' }}
            content={({ active, payload }) => {
              const point = payload?.[0]?.payload as ChartPoint | undefined;
              const value = point?.[metric];
              return active && point && value != null ? (
                <div className="tooltip">
                  <strong>{value.toFixed(1)} {unit}</strong>
                  <span className="muted">{formatTime(point.time)}</span>
                </div>
              ) : null;
            }} />
          <Line dataKey={metric} stroke="var(--series-1)" strokeWidth={2} strokeLinecap="round" strokeLinejoin="round"
            dot={false} activeDot={{ r: 4, stroke: 'var(--surface)', strokeWidth: 2 }} isAnimationActive={false} />
        </LineChart>
      </ResponsiveContainer>
    </figure>
  );
}
