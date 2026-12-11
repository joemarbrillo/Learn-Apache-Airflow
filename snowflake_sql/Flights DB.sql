create database flights;

create schema KPI;

create table if not exists flights_kpis (
    window_start timestamp, 
    origin_country text,
    total_flights int,
    avg_velocity float,
    on_ground int,
    load_time timestamp default current_timestamp,
    primary key (window_start, origin_country)
);