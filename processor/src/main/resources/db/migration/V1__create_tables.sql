-- Every accepted event. One partition per UTC day, so old days can be dropped at once.
-- The key also serves history queries for one vehicle, so no second index is needed.
create table telemetry (
    vehicle_id     text             not null,
    event_time     timestamptz      not null,
    event_id       uuid             not null,
    speed_kmh      double precision not null,
    latitude       double precision not null,
    longitude      double precision not null,
    fuel_level_pct double precision not null,
    engine_temp_c  double precision not null,
    odometer_km    double precision not null,
    stored_at      timestamptz      not null default clock_timestamp(),
    primary key (vehicle_id, event_time, event_id)
) partition by range (event_time);

-- The newest reading of each vehicle.
create table vehicle_state (
    vehicle_id     text             primary key,
    event_time     timestamptz      not null,
    speed_kmh      double precision not null,
    latitude       double precision not null,
    longitude      double precision not null,
    fuel_level_pct double precision not null,
    engine_temp_c  double precision not null,
    odometer_km    double precision not null
);

create table vehicle_stats (
    vehicle_id         text             not null,
    window_start       timestamptz      not null,
    window_end         timestamptz      not null,
    events             bigint           not null,
    avg_speed_kmh      double precision not null,
    max_speed_kmh      double precision not null,
    max_engine_temp_c  double precision not null,
    min_fuel_level_pct double precision not null,
    distance_km        double precision not null,
    provisional        boolean          not null,
    primary key (vehicle_id, window_start)
);
create index on vehicle_stats (window_start);

create table trips (
    trip_id         uuid             primary key,
    vehicle_id      text             not null,
    start_time      timestamptz      not null,
    end_time        timestamptz      not null,
    start_latitude  double precision not null,
    start_longitude double precision not null,
    end_latitude    double precision not null,
    end_longitude   double precision not null,
    distance_km     double precision not null,
    max_speed_kmh   double precision not null,
    provisional     boolean          not null
);
create index on trips (vehicle_id, start_time desc, trip_id);
create index on trips (end_time);

create table alerts (
    alert_id    uuid             primary key,
    vehicle_id  text             not null,
    type        text             not null,
    opened_at   timestamptz      not null,
    resolved_at timestamptz,
    value       double precision not null,
    threshold   double precision not null,
    latitude    double precision not null,
    longitude   double precision not null
);
create index on alerts (opened_at desc, alert_id);
create index on alerts (vehicle_id, opened_at desc, alert_id);
-- The database itself refuses a second open alert for one ongoing problem.
create unique index alerts_one_open on alerts (vehicle_id, type) where resolved_at is null;
