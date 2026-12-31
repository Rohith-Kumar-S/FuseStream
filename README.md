# FuseStream

FuseStream joins live data from different sources into one table. You set up the pipeline in a web page, and Spark does the processing.

The demo uses three live feeds from Boston to explore one question.

> Do bike stations run low when train waits are long or the weather is bad?

![Dashboard](docs/dashboard.png)

## How it works

```mermaid
flowchart LR
    A[Bluebikes] --> K[Kafka]
    B[MBTA trains] --> K
    C[Weather] --> K
    K --> S[Spark<br/>clean and join]
    S --> P[(Postgres)]
    P --> D[Dashboard]
```

1. Small Python scripts fetch each feed and send it to Kafka.
2. Spark cleans the data using rules you create in the web page.
3. Each bike station is matched with its nearest train stop, the next trains and the latest weather.
4. The dashboard shows the result on a map and in a table.

The feeds arrive at different times, so the join also handles late, repeated and missing records.

## Live and replay

**Live** shows what is happening now. **Replay** plays back recorded data at a faster speed, which is useful for testing and demos.

## Results

| What was measured | Result |
|---|---|
| Bike stations covered | About 580 every minute |
| Same 10 minutes run at 10x, at full speed and in small batches | 5,760 rows, 0 differences |
| Time per batch at 10x replay | 5.4 seconds (median) |

## Run it

You need Docker.

1. Copy `.env.example` to `.env` and set your own passwords.
2. Start everything.

   ```
   docker compose up -d
   ```

3. Match bike stations to train stops. You only need to do this once.

   ```
   docker exec datafusion-app python3 jobs/station_lookup.py
   ```

4. Open `http://localhost:8501`, build a pipeline, and run it from the Execute page.

To replay recorded data, choose Replay on the Execute page and then run this with your own date and times.

```
docker compose run --rm replay --date 2026-12-31 --start 08:00 --end 08:20 --speed 10
```

## Limits

- It runs on one machine.
- The dashboard shows bikes, trains and weather side by side. It does not prove that one causes another.
- Distance to a train stop is a straight line, so the real walk is longer.
- At stops shared by several lines, the wait is for the next train on any of them.

## Built with

Apache Spark, Apache Kafka, PostgreSQL, MongoDB, Streamlit and Docker

## Notes

This project grew out of my DS 5110 course project at Northeastern University. It is not related to Apache DataFusion.

It uses public data from Bluebikes, the MBTA and the National Weather Service, and is not affiliated with any of them. Recorded data is not included in this repo.