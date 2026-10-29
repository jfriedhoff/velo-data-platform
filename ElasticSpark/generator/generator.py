"""
MovingSense data generator. Simulates Velo bikes with sensors that each send
one measurement per minute to Kafka.

Bikes ride around Antwerp (trips, short stops, never on water). Each measurement's
value = spatial (OSM features per cell) x time (rush hours, day/night, season,
weather drift) + temporary events (concerts, construction, traffic jams).

Message (value, JSON), stored as-is in Elasticsearch:
  {"tijdstip": "2026-10-23T12:02:03+00:00",
   "locatie": {"lat": 51.219756, "lon": 4.384212},   -> geo_point
   "grootheid": "GELUID" | "FIJNSTOF" | "TEMPERATUUR",
   "meetwaarde": 63.2}
Key: the zone, lat and lon rounded to ZONE_DECIMALS decimals, e.g. "51.2198_4.3842"
(4 decimals: ~11 x 7 m, ~78 m²). This is the same zone Spark groups on, so all
measurements of one zone end up in the same Kafka partition.

LoRa behaviour is simulated: a small share of messages arrives late, some are lost.

You may need to pip install tzdata
Run precompute.py first if antwerp_cells.npz doesn't exist

Usage:
  python generator.py                      live only, no history (BACKFILL_DAYS = 0)
  python generator.py --backfill-days 1    backfill 1 day in this process, then live
  python generator.py --fast-backfill      backfill FAST_BACKFILL_DAYS (7) days in parallel
                                           with backfill.py, then live
  python generator.py --fast-backfill --backfill-days 20   same, but 20 days
"""
import argparse
import heapq
import itertools
import json
import math
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
from kafka import KafkaProducer

# =============================================================================
# CONFIG: everything you may want to change is here
# =============================================================================

# --- Kafka ---------------------------------------------------------------------
KAFKA_SERVERS = "127.0.0.1:9092"
TOPIC = "movingsense"

# --- Fleet ---------------------------------------------------------------------
N_VEHICLES = 500  # number of bikes with a sensor module (coach: 500, see questions.md Ronde 6)
MEASUREMENTS_PER_MINUTE = 1  # per bike in use, as in the assignment
# (2 = two per minute, 0.5 = one every two minutes)

# Chance that a bike carries a sensor (independent per sensor). A bike that ends
# up with none gets one random sensor, so every bike measures something.
SENSOR_CHANCE = {
    "GELUID": 0.60,
    "FIJNSTOF": 0.50,
    "TEMPERATUUR": 0.70,
}

# --- Riding --------------------------------------------------------------------
# Bikes ride around instead of jumping: a bike keeps its position between minutes.
SPEED_KMH = 15  # average cycling speed (varies per bike, 7-25 km/h)
TRIP_MINUTES = (5, 25)  # length of a trip, uniform between these
STOP_CHANCE = 0.04  # chance per minute that a riding bike stops briefly
STOP_MINUTES = (1, 3)  # how long such a stop lasts (traffic light, shop)
TURN_DEGREES = 35  # typical change of direction per minute
BUSY_PREFERENCE = 3  # how strongly bikes steer to busy places (centre, main
# roads); 3 keeps them as concentrated as the sampling
# weights, lower = they spread out to the outskirts

# --- Crossing the Schelde -----------------------------------------------------
# Bikes never ride over water, so they cross the Schelde through tunnels.
# Entrances as (lat, lon), approximate; each is snapped to the nearest land cell.
# While a bike is in a tunnel it sends nothing (LoRa does not reach underground).
TUNNELS = [
    {"name": "Sint-Annatunnel",  # pedestrian/bike tunnel, 572 m, walking speed
     "entrances": [(51.2188, 4.3966),   # Sint-Jansvliet (right bank)
                   (51.2208, 4.3824)],  # Frederik van Eedenplein (left bank)
     "minutes": 3},
    {"name": "Kennedytunnel",
     "entrances": [(51.2039, 4.3750),   # D'Herbouvillekaai (right bank)
                   (51.2082, 4.3687)],  # Beatrijslaan (left bank)
     "minutes": 5}
]
TUNNEL_RADIUS_M = 300  # a riding bike this close to an entrance may take the tunnel
TUNNEL_CHANCE = 0.15  # chance per minute that such a bike goes through

# --- Distribution over the day (local time) ------------------------------------
# One value per hour, index 0 = 00:00 ... 23 = 23:00. Values between two hours
# are interpolated per minute.
#
# Share of bikes in use (0 = none, 1 = all). Peaks at the rush hours on weekdays.
#                    0     1     2     3     4     5     6     7     8     9    10    11
ACTIVITY_WEEKDAY = [0.05, 0.05, 0.05, 0.05, 0.05, 0.05, 0.10, 0.38, 0.63, 0.60, 0.52, 0.55,
                    0.60, 0.64, 0.65, 0.68, 0.76, 0.87, 0.80, 0.54, 0.32, 0.17, 0.05, 0.05]
ACTIVITY_WEEKEND = [0.05, 0.05, 0.05, 0.05, 0.05, 0.05, 0.05, 0.17, 0.28, 0.38, 0.47, 0.55,
                    0.60, 0.64, 0.65, 0.64, 0.60, 0.55, 0.47, 0.38, 0.28, 0.17, 0.05, 0.05]
#                   12    13    14    15    16    17    18    19    20    21    22    23
#
# Traffic intensity (about 0.15 at night, 1 at the evening rush): scales how much
# extra noise and fine dust a road causes.
TRAFFIC_WEEKDAY = [0.15, 0.15, 0.15, 0.15, 0.15, 0.16, 0.23, 0.60, 0.92, 0.76, 0.55, 0.53,
                   0.57, 0.59, 0.61, 0.66, 0.84, 1.07, 1.02, 0.67, 0.39, 0.25, 0.15, 0.15]
TRAFFIC_WEEKEND = [0.15, 0.15, 0.15, 0.15, 0.15, 0.15, 0.15, 0.27, 0.38, 0.48, 0.57, 0.65,
                   0.70, 0.74, 0.75, 0.74, 0.70, 0.65, 0.57, 0.48, 0.38, 0.27, 0.15, 0.15]

# --- Weather (shared by the whole city, drifts slowly) -------------------------
WEATHER_TEMP_STD = 3.0  # °C: typical deviation from the normal temperature
WEATHER_TEMP_DAYS = 3  # how long a warm or cold spell typically lasts
WEATHER_PM_STD = 6.0  # µg/m³: typical deviation in fine dust
WEATHER_PM_DAYS = 1  # how long a smoggy or clean period typically lasts

# --- Events (temporary hotspots) -----------------------------------------------
# per_day:       expected number of events per day (only on days the event can occur)
# hours:         local time windows in which an event can START
# weekdays_only: True = never on Saturday or Sunday
# duration:      how long it lasts, in hours (random between the two values)
# radius_m:      how far the effect reaches, in metres (random between the two values)
# extra:         extra value at the centre, per quantity; fades out with distance
# where:         "venue" = one of the venues from precompute, "road" = next to a major
#                road, "random" = anywhere bikes come (busier places more likely)
# roadworks_share (construction only): share of construction sites placed right next
#                to a major road (roadworks); the rest goes where "where" says
# per_day_per_roadworks (traffic_jam only): extra jams per day caused by EACH active
#                construction site within ROADWORKS_DISTANCE_M of a major road; these
#                jams start on the road within JAM_NEAR_ROADWORKS_M of the site
EVENT_TYPES = {
    "concert": dict(
        per_day=1.8, hours=[(18, 21)], weekdays_only=False,
        duration=(3, 5), radius_m=(200, 350),
        extra={"GELUID": 25, "FIJNSTOF": 4, "TEMPERATUUR": 0.8},
        where="venue"),
    "construction": dict(
        per_day=2.4, hours=[(7, 9)], weekdays_only=True,
        duration=(6, 9), radius_m=(80, 150),
        extra={"GELUID": 18, "FIJNSTOF": 25, "TEMPERATUUR": 0.0},
        where="random", roadworks_share=0.5),
    "traffic_jam": dict(
        per_day=2.5, hours=[(7, 9.5), (16, 18.5)], weekdays_only=True,
        duration=(1, 3), radius_m=(300, 500),
        extra={"GELUID": 8, "FIJNSTOF": 15, "TEMPERATUUR": 0.3},
        where="road", per_day_per_roadworks=2.0),
}
ROADWORKS_DISTANCE_M = 50  # a construction site this close to a major road = roadworks
JAM_NEAR_ROADWORKS_M = 300  # jams caused by roadworks start within this distance

# --- Message delivery (LoRa) ---------------------------------------------------
LATE_FRACTION = 0.03  # share of messages that arrive late
LATE_DELAY_MIN = (1, 6)  # delay in minutes (watermark is 3 min, so some are too late)
DROP_FRACTION = 0.01  # share of messages that never arrive

# --- Run -----------------------------------------------------------------------
BACKFILL_DAYS = 0  # history generated at startup, then live (default of --backfill-days)
FAST_BACKFILL_DAYS = 7  # default of --backfill-days with --fast-backfill, and of backfill.py
SEED = None  # set a number for reproducible runs

# --- Zones (must match the Spark job) ------------------------------------------
ZONE_DECIMALS = 4  # lat/lon rounded to 4 decimals: ~11.1 m north-south x ~7.0 m
# east-west at 51.2 degrees -> zones of ~78 m² (within 10-100 m²)
# =============================================================================

TZ = ZoneInfo("Europe/Brussels")
QUANTITIES = ["GELUID", "FIJNSTOF", "TEMPERATUUR"]
SENSOR_PROB = np.array([SENSOR_CHANCE[name] for name in QUANTITIES])
GELUID, FIJNSTOF, TEMPERATUUR = 0, 1, 2

rng = np.random.default_rng(SEED)

# --- Precomputed grid ------------------------------------------------------------
c = np.load(Path(__file__).parent / "antwerp_cells.npz")  # next to this script, whatever the working directory
X, Y = c["x"], c["y"]
CELL = float(c["cell"])
on_water = c["d_water"] < 1.0  # cell centre lies inside a river, dock or pond
cdf = np.cumsum(np.where(on_water, 0.0, c["weight"]))  # bikes never measure on water
cdf /= cdf[-1]

in_park = (c["d_park"] < 1.0).astype(float)
road_noise = np.exp(-c["d_road"] / 80)
road_pm = np.exp(-c["d_road"] / 150)
port_f = np.exp(-c["d_port"] / 1500)
water_f = np.exp(-c["d_water"] / 200)
urban_f = np.exp(-c["d_centre"] / 2500)

VENUES_XY = c["venues_xy"]
VENUE_NAMES = c["venue_names"]
ROAD_CELLS = np.flatnonzero((c["d_road"] < 40) & ~on_water)

LAT, LON = c["lat"], c["lon"]
M_PER_DEG_LAT = 111_200.0
M_PER_DEG_LON = 111_320.0 * np.cos(np.radians(LAT.mean()))  # ~69,800 m in Antwerp

# Raster to find the cell under any (x, y) quickly; -1 = outside Antwerp or on water.
WEIGHT = np.where(on_water, 0.0, c["weight"])
STEER = WEIGHT ** BUSY_PREFERENCE  # attractiveness of a cell for a riding bike
GX0, GY0 = X.min(), Y.min()
_cols = np.rint((X - GX0) / CELL).astype(np.int64)
_rows = np.rint((Y - GY0) / CELL).astype(np.int64)
GRID = np.full((_rows.max() + 1, _cols.max() + 1), -1, dtype=np.int32)
GRID[_rows, _cols] = np.where(on_water, -1, np.arange(len(X)))


def cell_at(x, y):
    """Index of the cell under each point (x, y in Lambert metres), -1 if none."""
    col = np.rint((x - GX0) / CELL).astype(np.int64)
    row = np.rint((y - GY0) / CELL).astype(np.int64)
    ok = (col >= 0) & (col < GRID.shape[1]) & (row >= 0) & (row < GRID.shape[0])
    out = np.full(np.shape(x), -1, dtype=np.int32)
    out[ok] = GRID[row[ok], col[ok]]
    return out


def nearest_land(lat, lon):
    """Lambert (x, y) of the land cell closest to a (lat, lon)."""
    d = ((LAT - lat) * M_PER_DEG_LAT) ** 2 + ((LON - lon) * M_PER_DEG_LON) ** 2
    j = int(np.argmin(np.where(on_water, np.inf, d)))
    return np.array([X[j], Y[j]])


# Each tunnel as two entrance points in metres + crossing time
TUNNEL_ENDS = [(nearest_land(*t["entrances"][0]), nearest_land(*t["entrances"][1]), t["minutes"])
               for t in TUNNELS]


# --- Time patterns -----------------------------------------------------------
def hourly(table, h):
    """Value of a 24-hour table at hour h (float), interpolated between hours."""
    lo = int(h) % 24
    frac = h - int(h)
    return table[lo] * (1 - frac) + table[(lo + 1) % 24] * frac


def time_factors(t_local):
    h = t_local.hour + t_local.minute / 60
    weekend = t_local.weekday() >= 5
    activity = hourly(ACTIVITY_WEEKEND if weekend else ACTIVITY_WEEKDAY, h)
    traffic = hourly(TRAFFIC_WEEKEND if weekend else TRAFFIC_WEEKDAY, h)
    day = max(0.0, math.sin(math.pi * (h - 6) / 16))  # daylight: >0 between 06h and 22h
    night = 1.0 - day
    doy = t_local.timetuple().tm_yday
    seasonal = 11 - 7 * math.cos(2 * math.pi * (doy - 15) / 365)
    diurnal = 4 * math.cos(2 * math.pi * (h - 15) / 24)  # warmest around 15h
    return traffic, activity, night, seasonal + diurnal


class Weather:
    """Ornstein-Uhlenbeck process: slow random drift that returns to 0."""

    def __init__(self, std, tau_minutes):
        self.theta = 1 / tau_minutes
        self.sigma = std * math.sqrt(2 * self.theta)
        self.v = rng.normal(0, std)

    def step(self):
        self.v += -self.theta * self.v + self.sigma * rng.normal()
        return self.v


weather_T = Weather(std=WEATHER_TEMP_STD, tau_minutes=WEATHER_TEMP_DAYS * 1440)
weather_pm = Weather(std=WEATHER_PM_STD, tau_minutes=WEATHER_PM_DAYS * 1440)


# --- Fleet: bikes that ride around ---------------------------------------------
class Fleet:
    """Positions and trips of all bikes. Each bike keeps its sensors and position;
    when it is not in use it is parked where its last trip ended."""

    def __init__(self):
        n = N_VEHICLES
        self.sensors = rng.random((n, 3)) < SENSOR_PROB
        no_sensor = ~self.sensors.any(axis=1)
        self.sensors[no_sensor, rng.integers(0, 3, no_sensor.sum())] = True

        start = np.searchsorted(cdf, rng.random(n))  # park bikes where people are
        self.x = X[start] + rng.uniform(-CELL / 2, CELL / 2, n)
        self.y = Y[start] + rng.uniform(-CELL / 2, CELL / 2, n)
        self.heading = rng.uniform(0, 2 * np.pi, n)
        self.speed = np.clip(rng.normal(SPEED_KMH, 3, n), 7, 25) * 1000 / 60  # m/min
        self.trip_left = np.zeros(n, dtype=np.int64)  # minutes left; 0 = parked
        self.stop_left = np.zeros(n, dtype=np.int64)  # minutes left of a stop
        self.tunnel_left = np.zeros(n, dtype=np.int64)  # minutes left in a tunnel
        self.tunnel_cool = np.zeros(n, dtype=np.int64)  # no new tunnel before this hits 0

    def step(self, activity):
        """Advance one minute. Returns the bikes in use that can send (not in a
        tunnel) and the positions of all bikes at the start and end of the minute."""
        # start trips until the share of bikes in use matches the activity table
        riding = self.trip_left > 0
        n_new = int(round(activity * N_VEHICLES)) - int(riding.sum())
        if n_new > 0:
            parked = np.flatnonzero(~riding)
            start = rng.choice(parked, size=min(n_new, parked.size), replace=False)
            self.trip_left[start] = rng.integers(TRIP_MINUTES[0], TRIP_MINUTES[1] + 1, start.size)
            self.heading[start] = rng.uniform(0, 2 * np.pi, start.size)

        active = np.flatnonzero(self.trip_left > 0)
        x0, y0 = self.x.copy(), self.y.copy()

        # bikes in a tunnel: no measurements; they come out at the far entrance
        silent = np.zeros(N_VEHICLES, dtype=bool)
        in_tunnel = active[self.tunnel_left[active] > 0]
        silent[in_tunnel] = True
        self.tunnel_left[in_tunnel] -= 1
        active_free = active[self.tunnel_left[active] == 0]
        active_free = active_free[~silent[active_free]]

        # bikes near a tunnel entrance may go through (position jumps to the far end);
        # after a crossing a bike first rides on for 15 minutes before taking a tunnel again
        self.tunnel_cool[self.tunnel_cool > 0] -= 1
        for a, b, minutes in TUNNEL_ENDS:
            for here, there in ((a, b), (b, a)):
                can_go = active_free[self.tunnel_cool[active_free] == 0]
                near = can_go[np.hypot(self.x[can_go] - here[0],
                                       self.y[can_go] - here[1]) < TUNNEL_RADIUS_M]
                go = near[rng.random(near.size) < TUNNEL_CHANCE]
                self.x[go], self.y[go] = there[0], there[1]
                self.heading[go] = np.arctan2(there[1] - here[1], there[0] - here[0])
                self.tunnel_left[go] = minutes - 1
                self.tunnel_cool[go] = minutes + 15
                self.trip_left[go] = np.maximum(self.trip_left[go], minutes + 1)
                silent[go] = True
                active_free = active_free[~np.isin(active_free, go)]

        # short stops: the bike stays where it is but keeps measuring
        free = active_free[self.stop_left[active_free] == 0]
        new_stop = free[rng.random(free.size) < STOP_CHANCE]
        self.stop_left[new_stop] = rng.integers(STOP_MINUTES[0], STOP_MINUTES[1] + 1, new_stop.size)
        stopped = active_free[self.stop_left[active_free] > 0]
        moving = active_free[self.stop_left[active_free] == 0]
        self.stop_left[stopped] -= 1

        # moving bikes: try 5 directions around the current heading, pick one with a
        # chance proportional to how attractive the place is; never water or outside Antwerp
        m = moving
        ang = self.heading[m][:, None] + np.radians(rng.normal(0, TURN_DEGREES, (m.size, 5)))
        nx = self.x[m][:, None] + self.speed[m][:, None] * np.cos(ang)
        ny = self.y[m][:, None] + self.speed[m][:, None] * np.sin(ang)
        ci = cell_at(nx, ny)
        score = np.where(ci >= 0, STEER[np.maximum(ci, 0)], 0.0)
        total = score.sum(axis=1)
        pick = (np.cumsum(score, axis=1) > (rng.random(m.size) * total)[:, None]).argmax(axis=1)
        can = total > 0
        rows = np.arange(m.size)[can]
        self.x[m[can]] = nx[rows, pick[can]]
        self.y[m[can]] = ny[rows, pick[can]]
        self.heading[m[can]] = ang[rows, pick[can]]
        self.heading[m[~can]] += np.pi  # dead end: turn around

        self.trip_left[active] -= 1
        return active[~silent[active]], x0, y0, self.x.copy(), self.y.copy()


# --- Temporary events ------------------------------------------------------------
@dataclass
class Event:
    kind: str
    name: str
    x: float
    y: float
    sigma: float  # spatial spread in metres
    start: datetime
    end: datetime
    amp: np.ndarray  # extra value per quantity at the event centre
    roadworks: bool = False  # construction site next to a major road

    def contribution(self, t, x, y, q):
        frac = (t - self.start) / (self.end - self.start)
        if not 0.0 <= frac <= 1.0:
            return 0.0
        envelope = min(1.0, frac / 0.15, (1 - frac) / 0.15)  # ramp up/down
        d2 = (x - self.x) ** 2 + (y - self.y) ** 2
        return envelope * np.exp(-d2 / (2 * self.sigma ** 2)) * self.amp[q]


def random_cell():
    return int(np.searchsorted(cdf, rng.random()))


def make_event(kind, cfg, t, events, near=None):
    on_road = False
    if near is not None:  # a jam caused by roadworks
        d = np.hypot(X[ROAD_CELLS] - near.x, Y[ROAD_CELLS] - near.y)
        close = ROAD_CELLS[d < JAM_NEAR_ROADWORKS_M]
        if close.size == 0:
            return None
        i = rng.choice(close)
        x, y, name = X[i], Y[i], f"{kind} (roadworks)"
    elif cfg["where"] == "venue" and len(VENUES_XY):
        busy = {e.name for e in events}  # one concert per venue at a time
        free = [k for k in range(len(VENUES_XY)) if f"{kind} @ {VENUE_NAMES[k]}" not in busy]
        if not free:
            return None
        k = free[rng.integers(len(free))]
        (x, y), name = VENUES_XY[k], f"{kind} @ {VENUE_NAMES[k]}"
    else:
        on_road = cfg["where"] == "road" or rng.random() < cfg.get("roadworks_share", 0)
        i = rng.choice(ROAD_CELLS) if on_road else random_cell()
        x, y, name = X[i], Y[i], kind
    duration = timedelta(hours=rng.uniform(*cfg["duration"]))
    ev = Event(kind, name, x + rng.normal(0, 30), y + rng.normal(0, 30),
               rng.uniform(*cfg["radius_m"]), t, t + duration,
               np.array([cfg["extra"][qn] for qn in QUANTITIES]))
    if kind == "construction":  # next to a major road?
        j0 = cell_at(np.array([ev.x]), np.array([ev.y]))[0]
        ev.roadworks = bool(on_road or (j0 >= 0 and c["d_road"][j0] < ROADWORKS_DISTANCE_M))
        if ev.roadworks:
            ev.name = f"{kind} (roadworks)"
    j = int(np.argmin((X - ev.x) ** 2 + (Y - ev.y) ** 2))  # nearest cell
    ev_lat = LAT[j] + (ev.y - Y[j]) / M_PER_DEG_LAT
    ev_lon = LON[j] + (ev.x - X[j]) / M_PER_DEG_LON
    print(f"[event] {ev.name} at lat {ev_lat:.5f}, lon {ev_lon:.5f}, "
          f"{ev.start.astimezone(TZ):%a %d/%m %H:%M} - {ev.end.astimezone(TZ):%H:%M}")
    return ev


def maybe_spawn(t, events):
    local = t.astimezone(TZ)
    h = local.hour + local.minute / 60
    for kind, cfg in EVENT_TYPES.items():
        if cfg["weekdays_only"] and local.weekday() >= 5:
            continue
        if not any(a <= h < b for a, b in cfg["hours"]):
            continue
        window_minutes = sum(b - a for a, b in cfg["hours"]) * 60
        if rng.random() < cfg["per_day"] / window_minutes:  # chance per minute
            ev = make_event(kind, cfg, t, events)
            if ev is not None:
                events.append(ev)
        # roadworks next to a major road cause extra jams close to the site
        extra_per_day = cfg.get("per_day_per_roadworks", 0)
        if extra_per_day:
            for rw in [e for e in events if e.kind == "construction" and e.roadworks]:
                if rng.random() < extra_per_day / window_minutes:
                    ev = make_event(kind, cfg, t, events, near=rw)
                    if ev is not None:
                        events.append(ev)


# --- One simulated minute -------------------------------------------------------
def tick(t, events, fleet):
    traffic, activity, night, temp_base = time_factors(t.astimezone(TZ))
    wT, wPM = weather_T.step(), weather_pm.step()

    active, x0, y0, x1, y1 = fleet.step(activity)
    # measurements per active bike this minute: the whole part of
    # MEASUREMENTS_PER_MINUTE, plus one more with the fractional part as chance
    whole = int(MEASUREMENTS_PER_MINUTE)
    extra = rng.random(active.size) < (MEASUREMENTS_PER_MINUTE - whole)
    bike = np.repeat(active, whole + extra)
    n = bike.size
    if n == 0:
        return []

    # each measurement is for one of the quantities that bike has a sensor for
    q = np.argmax(rng.random((n, 3)) * fleet.sensors[bike], axis=1)

    # where the bike was at the moment of measuring: on its path during this minute
    offsets = rng.uniform(0, 60, n)  # measured somewhere during minute [t, t+1min)
    f = offsets / 60
    x = x0[bike] + (x1[bike] - x0[bike]) * f
    y = y0[bike] + (y1[bike] - y0[bike]) * f
    i = cell_at(x, y)
    off = i < 0  # path crossed water: use the start position
    x[off], y[off] = x0[bike][off], y0[bike][off]
    i[off] = cell_at(x[off], y[off])
    # offset within a cell is at most a few metres: metres to degrees locally is exact enough
    lat = LAT[i] + (y - Y[i]) / M_PER_DEG_LAT
    lon = LON[i] + (x - X[i]) / M_PER_DEG_LON

    v = np.empty(n)
    m = q == GELUID
    v[m] = (42 + 28 * road_noise[i[m]] * traffic + 5 * traffic
            - 6 * in_park[i[m]] + rng.normal(0, 3, m.sum()))
    m = q == FIJNSTOF
    v[m] = (6 + 14 * road_pm[i[m]] * traffic + 12 * port_f[i[m]]
            + max(wPM, -5) + rng.normal(0, 2, m.sum()))
    m = q == TEMPERATUUR
    v[m] = (temp_base + wT + urban_f[i[m]] * (1 + 2 * night)  # heat island, strongest at night
            - 1.5 * in_park[i[m]] - 1.0 * water_f[i[m]] + rng.normal(0, 0.4, m.sum()))

    for ev in events:
        v += ev.contribution(t, x, y, q)

    m = q == GELUID
    v[m] = np.clip(v[m], 30, 115)
    m = q == FIJNSTOF
    v[m] = np.clip(v[m], 1, None)

    # round first: the key must be computed from exactly the values Spark will see
    lat, lon = np.round(lat, 6), np.round(lon, 6)
    # zone = round(lat/lon, ZONE_DECIMALS) with half-up rounding, like Spark's round().
    # Done on whole micro-degrees, so a value like 51.21975 always rounds up
    # (np.round would round floats half-to-even and could disagree with Spark).
    step = 10 ** (6 - ZONE_DECIMALS)
    zone_lat = (np.rint(lat * 1e6).astype(np.int64) + step // 2) // step
    zone_lon = (np.rint(lon * 1e6).astype(np.int64) + step // 2) // step

    return [
        (
            f"{zi / 10 ** ZONE_DECIMALS:.{ZONE_DECIMALS}f}_{zj / 10 ** ZONE_DECIMALS:.{ZONE_DECIMALS}f}",  # key: zone
            {
                "tijdstip": (t + timedelta(seconds=s)).isoformat(timespec="seconds"),
                "locatie": {"lat": la, "lon": lo},
                "grootheid": QUANTITIES[qq],
                "meetwaarde": vv,
            },
        )
        for s, la, lo, zi, zj, qq, vv in zip(
            offsets.tolist(), lat.tolist(), lon.tolist(),
            zone_lat.tolist(), zone_lon.tolist(),
            q.tolist(), np.round(v, 2).tolist())
    ]


# --- Main loop -----------------------------------------------------------------
errors = []


def main():
    parser = argparse.ArgumentParser(description="MovingSense data generator")
    parser.add_argument("--backfill-days", type=float, default=BACKFILL_DAYS,
                        help=f"days of history to send at startup before going live "
                             f"(default {BACKFILL_DAYS}, 0 = live only)")
    parser.add_argument("--fast-backfill", action="store_true",
                        help=f"do the backfill with backfill.py (parallel, needs confluent-kafka); "
                             f"without --backfill-days it backfills {FAST_BACKFILL_DAYS} days")
    parser.add_argument("--workers", type=int, default=None,
                        help="processes for --fast-backfill (default: number of cores - 1)")
    args = parser.parse_args()
    backfill_days = args.backfill_days
    # --fast-backfill has its own default, unless --backfill-days was given explicitly
    days_given = any(a.startswith("--backfill-days") for a in sys.argv[1:])
    if args.fast_backfill and not days_given:
        backfill_days = FAST_BACKFILL_DAYS
    if backfill_days < 0:
        parser.error("--backfill-days cannot be negative")

    print(f"Connecting to Kafka at {KAFKA_SERVERS}...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_SERVERS,
            linger_ms=50, batch_size=256 * 1024, acks=1,
            request_timeout_ms=10000,
        )
    except Exception as exc:
        print(f"Could not connect to Kafka at {KAFKA_SERVERS}: {exc}")
        sys.exit(1)

    def send(key, msg):
        producer.send(TOPIC, key=key.encode("utf-8"),
                      value=json.dumps(msg).encode("utf-8")).add_errback(errors.append)

    fleet = Fleet()

    # simulation clock in UTC (avoids DST problems); local time only for patterns
    t = datetime.now(timezone.utc).replace(second=0, microsecond=0) \
        - timedelta(days=backfill_days)
    events = []
    pending = []  # heap of late messages: (arrival, seq, key, msg)
    seq = itertools.count()
    sent = late = dropped = ticks = 0
    print(f"Starting at {t.astimezone(TZ)}, backfilling {backfill_days:g} days...")

    if args.fast_backfill and backfill_days > 0:
        import backfill  # only needed (with confluent-kafka) for this option
        state = None
        while True:  # the backfill itself takes time: repeat until (almost) caught up
            now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            if now - t < timedelta(minutes=2):
                break
            try:
                state = backfill.run(t, now, N_VEHICLES,
                                     args.workers or backfill.DEFAULT_WORKERS, state)
            except ConnectionError as exc:
                print(exc)
                sys.exit(1)
            t = now
            sent, late, dropped = (a + b for a, b in zip((sent, late, dropped), state["counts"]))
        if state:  # go live with the bikes, weather and events where the backfill left them
            for f in backfill.FLEET_FIELDS:
                setattr(fleet, f, state["fleet"][f])
            weather_T.v, weather_pm.v = state["weather"]
            events = state["events"]

    while True:
        t_end = t + timedelta(minutes=1)
        now = datetime.now(timezone.utc)
        live = t_end > now
        if live:  # send a minute only once it has passed
            producer.flush()
            time.sleep((t_end - now).total_seconds())

        events = [e for e in events if e.end > t]
        maybe_spawn(t, events)

        msgs = tick(t, events, fleet)
        fate = rng.random(len(msgs))
        for (key, msg), f in zip(msgs, fate):
            if f < DROP_FRACTION:
                dropped += 1
            elif f < DROP_FRACTION + LATE_FRACTION:
                arrival = t_end + timedelta(minutes=rng.uniform(*LATE_DELAY_MIN))
                heapq.heappush(pending, (arrival, next(seq), key, msg))
                late += 1
            else:
                send(key, msg)
                sent += 1

        while pending and pending[0][0] <= t_end:  # late messages that "arrive" now
            _, _, key, msg = heapq.heappop(pending)
            send(key, msg)
            sent += 1

        if errors:
            print(f"Kafka error: {errors[0]!r}")
            sys.exit(1)

        t = t_end
        ticks += 1
        if live or ticks % 1440 == 0:
            print(f"[{'live' if live else 'backfill'}] {t.astimezone(TZ):%d/%m %H:%M}  "
                  f"sent {sent:,}  late {late:,}  dropped {dropped:,}  events {len(events)}")


if __name__ == "__main__":
    main()
