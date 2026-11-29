# bsafe-sim (Condense Input Connector)

Plays the simulated depot and publishes its events to Kafka. Python 3.12,
one dependency (confluent-kafka). Entry point: `python main.py`.

## Settings (ENVs)

Set these in the Condense IDE's ENVs panel and again when deploying.
Mark SASL_PASSWORD as a secret (masked).

| ENV | Required | Example | Meaning |
|---|---|---|---|
| BOOTSTRAP_SERVERS | yes | broker-host:9092 | Where the Kafka broker is |
| PUBLISH_TOPIC | yes | chameleon_bsafe_in | Topic the events are written to (must already exist) |
| SECURITY_PROTOCOL | no | SASL_SSL | PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL (default PLAINTEXT) |
| SASL_MECHANISM | with SASL | SCRAM-SHA-512 | PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512 |
| SASL_USERNAME | with SASL | | Kafka user name |
| SASL_PASSWORD | with SASL | | Kafka password (secret) |
| COMMAND_TOPIC | no | chameleon_bsafe_control | If set, listens here for commands. Leave empty at first |
| GROUP_ID | no | chameleon_bsafe_sim_commands | Consumer group for the command listener |
| SIM_AUTOPLAY | no | true | true = plays the built-in storm night by itself |
| SIM_TICK_REAL_S | no | 1 | Real seconds between steps (1 step = 60 simulated seconds) |
| SIM_DT_S | no | 60 | Simulated seconds per step |
| SIM_SEED | no | 7 | Same seed = same fleet every time |
| SIM_N_VEHICLES / SIM_N_CHARGERS | no | 40 / 8 | Depot size |
| SIM_CAP_KW | no | 380 | Starting grid power cap in kW |
| SIM_CHAOS | no | 0.0 | 0 to 1: share of duplicate / late / garbled messages |
| SIM_MAX_STEPS | no | 0 | 0 = run forever |
| SIM_LOOP | no | false | true = replay the night again and again, one simulated day later each time |
| SIM_LOOP_LINGER_MIN | no | 60 | Simulated minutes to keep running after the last bus leaves, before the next night starts |
| SIM_START_DAY | no | (auto) | Simulated day to start on. Left empty, it is taken from the wall clock so a restarted simulator always starts later than any earlier run |
| DEPOT_ID | no | D1 | Depot name inside events |

If a setting is wrong the app logs every problem at once and exits with code 2.

## Commands (on COMMAND_TOPIC, plain text or a JSON control envelope)

    charger_fault:CH-01   charger_derate:CH-01:0.5   charger_restore:CH-01
    cap:300               early_departure:BUS-12:3   cell_drift:BUS-07
    overheat:BUS-18       dropout:BUS-09:900         clear:BUS-07

Bad commands are logged and ignored; they never stop the app.

## What to expect in the logs

    starting: topic=chameleon_bsafe_in commands=off autoplay=True ...
    step 60, 3100 messages, sim time 18.0 h
