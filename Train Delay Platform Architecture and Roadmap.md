# Train Delay Platform: Architecture and Roadmap

Nov 26, 2026 · @Saumya Ranjan Sahoo

## Overview

A simulated Secunderabad to Visakhapatnam rail corridor streams events through Kafka on Oracle Cloud into a Databricks medallion pipeline, a delay-prediction model and passenger notices. Bronze, silver, gold and the model are built and running in your workspace. The next phase adds signal, platform and advisory data so the system can recommend actions to loco pilots and station masters, and measures whether delay falls.

- **Goal:** predict whether a train will be 15 or more minutes late at its next station, then act on the prediction.
- **Corridor:** 9 stations over 700 km, 8 train numbers in 4 types (Vande Bharat, Superfast, Express, Passenger).
- **Data so far:** a 90-day simulated backfill, 261,180 events, and 10,754 training rows in `gold_delay_features`.

## Architecture today

&#91;embedded content: architecture today, 9 boxes\]

Solid boxes run today. The notices notebook and the Genie space are not confirmed in your workspace, and everything downstream of silver reads the gold tables.

## What is built

Eight components exist. Four have run in your Databricks workspace; the notices notebook and the Genie setup are tested offline only.

| Component | File | What it does | Status |
| --- | --- | --- | --- |
| Kafka broker | Oracle Cloud instance | Kafka 4.0.2 in KRaft mode, one node, SASL login, topic `train_events` | Running |
| Simulator and producer | `train_delay_producer.py` | Event-driven rail simulation with weather, signal failures, maintenance, obstructions, overtaking at passing loops; `--backfill-days` loads history | Running |
| Bronze | `01_bronze_train_events.py` | Pipeline streaming table that stores every Kafka message unparsed | Run in your workspace |
| Silver | `02_silver_train_events.py` | Parses JSON once, validates with expectations, splits by event type, quarantines bad rows | Run in your workspace |
| Gold | `03_gold_train_events.py` | Nine materialized views: live state, KPIs, alert impact, training features, scoring input | Run in your workspace |
| Model | `04_train_and_score_delay_model.py` | Time-split training, MLflow tracking, Unity Catalog registry, scoring into `gold_delay_predictions` | Run in your workspace (10,754 rows, 13 predictions) |
| Notices | `05_delay_notices.py` | LLM-written passenger notices with a number check and a template fallback | Tested offline, not confirmed in your workspace |
| Genie setup | `06_genie_space_setup.py` | Space instructions and 11 example queries | Tested offline; Genie not visible in your workspace menu |

## Data model

One Kafka topic carries five event types; every train event holds `event_id`, `event_time` and a unique `trip_id`. The message key is the train number.

| Event type | Sent when | Key fields |
| --- | --- | --- |
| `position_ping` | every 2 minutes per running train live, every 5 minutes in a backfill | position, speed, delay, next station, speed limit, gap to the train ahead, weather, active alert, occupancy |
| `station_arrival` | a train reaches a station | station, platform, scheduled and actual time, delay |
| `station_departure` | a train leaves a station | same fields plus dwell minutes |
| `journey_complete` | a train reaches its destination | final delay, `delayed_15_min` flag, origin delay, travel times |
| `network_alert` | an alert starts or clears | alert id and type (signal failure, track maintenance, obstruction), segment, speed cap |

The tables, by layer, all in `workspace.train_delay`:

| Layer | Tables |
| --- | --- |
| Bronze | `bronze_train_events` |
| Silver | `silver_parsed_events`, `silver_positions`, `silver_station_events`, `silver_journeys`, `silver_alerts`, `silver_quarantine` |
| Gold | `gold_train_live_state`, `gold_active_alerts`, `gold_daily_otp`, `gold_train_punctuality`, `gold_station_performance`, `gold_section_metrics`, `gold_alert_impact`, `gold_delay_features`, `gold_delay_scoring_input` |
| Written by notebooks | `gold_delay_predictions`, `gold_delay_notices` |

## Results and lessons so far

On a 60-day simulated test outside Databricks, the model beat both simple baselines. These figures are from my offline run, not from your workspace; check the MLflow run for yours.

| Test measure | Model | Baseline |
| --- | --- | --- |
| ROC AUC (late at next station) | 0.94 | not applicable |
| F1 score | 0.83 | 0.74 (late if already 15+ min late at departure) |
| Delay error, mean absolute | 6.8 min | 9.5 min (same delay as at departure) |

Delay at departure is by far the strongest feature, and the data is synthetic, so treat the numbers as proof the pipeline works, not as real-world accuracy.

Three problems cost time and are now fixed:

1. **Trips were not uniquely identified.** A train number runs several overlapping departures a day, so grouping by train number and date paired departures with the wrong trip's arrivals in 693 of 2,114 training rows (33%) in a 20-day test. Every event now carries a `trip_id`.
2. **Kafka dropped most of the backfill.** The producer reported 261,075 events sent, but the topic held 34,456. The broker has about 500 MB of RAM and was swapping, and the producer had no retries. The producer now retries, waits for the broker after every 200 events, and prints a failure count.
3. **Every training run created a new model version.** Notebook 04 now only scores by default, and registers a new version only when the retrained model beats the champion.

Free Edition limits seen so far: one active pipeline at a time, one 2X-Small SQL warehouse, limited model serving, at most 5 concurrent job tasks, and no Genie item in the left menu.

## Upcoming scope

&#91;embedded content: target architecture, 9 boxes\]

The simulator adds signal and platform events, Databricks turns them into advice, consoles acknowledge it, and when the policy is on the simulator acts on that advice. That last step is what lets you measure whether delay falls.

## Roadmap

The project is judged on one result: how much on-time performance improves when advisories are on, compared with a run of the same seed with advisories off. Phases 1 to 3 build what that comparison needs.

1. **Simulator emits infrastructure events.** Signal aspect changes, block occupancy, platform status and a station snapshot go to a new `infra_events` topic. Add a `--policy none|advisory` flag and make the simulator obey advisories under `advisory`. Done when two runs of the same seed differ only by policy.
2. **Pipelines and model learn the new data.** Bronze, silver and gold gain tables for `infra_events`. New features: signal aspect ahead, free platforms at arrival, trains waiting at the outer signal. Done when the delay model's test PR-AUC beats today's champion.
3. **Rule-based advisory engine.** Rules detect platform conflicts, trains about to be held at a signal, and precedence choices at passing loops, then write `loco_pilot_advisory` and `station_master_recommendation` events to an `advisories` topic, with `advisory_ack` events on an `acks` topic. Done when every advisory has an id, a reason and an acknowledgement.
4. **Measure the effect.** Run policy `none` and policy `advisory` on the same seed for 30 or more simulated days. Report on-time performance, average delay and delay minutes per train. This is the headline result.
5. **Add ML and language.** Feed the delay prediction into the engine. Extend the notices notebook to write messages for station masters and loco pilots, not only passengers.
6. **Close the data gaps.** Add the items in the next section, starting with the timetable master and rake linking.

## Additional data to gather

In priority order. The first four change what the system can recommend.

| # | Data | Why it matters |
| --- | --- | --- |
| 1 | Timetable master: planned arrival, departure and platform at every stop | Needed to detect platform conflicts and measure slack |
| 2 | Rake and crew linking: which rake or crew works the next service | A late arrival delays the same rake's next trip |
| 3 | Freight and other non-passenger trains | They take paths and cause conflicts; the corridor is too empty without them |
| 4 | Station capacity: platform count and length, loop lengths, signal spacing | Sets how many trains a station can hold |
| 5 | Temporary speed restrictions and planned maintenance blocks, with start and end times | Known causes of delay that can be planned around |
| 6 | Weather forecast, not only the current observation; fog season | Allows early advisories |
| 7 | Delay cause codes on delayed events (signal, crew, rolling stock, weather, crowding) | Gives cause labels for the model |
| 8 | Loco and rake health: fault codes, brake test status | A few failures create long delays |
| 9 | Passengers boarding and alighting, and platform crowding | Drives dwell time |
| 10 | Calendar: holidays, festivals, special trains | Explains demand peaks |

## Risks and open questions

- **Kafka broker size.** The instance has about 500 MB of RAM. Signal and block events send far more messages than position pings, so estimate the message rate before adding them and keep the 5-minute ping interval.
- **Databricks to Kafka connectivity.** Whether the Free Edition workspace can write advisories back to the Oracle broker is not confirmed. Fallback: produce advisories from the simulator or a small consumer process on your side.
- **Unconfirmed features.** Notebook 05 depends on an LLM endpoint that may not exist on Free Edition (it falls back to templates). Genie is not in the left menu.
- **Synthetic data.** Delay at departure dominates the model today. The `advisory` versus `none` result only shows the simulator's rules working, not real railway performance.
- **Safety.** Real train control is safety critical. Present advisories as decision support; interlocking and the control room remain the authority.
- **Open question:** should advisories be produced inside the simulator or in Databricks? This decides how the feedback loop closes in phase 1.
