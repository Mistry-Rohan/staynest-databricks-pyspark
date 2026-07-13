# StayNest Session 6 Assignment - PySpark Deep Dive

This repository contains the completed StayNest Session 6 PySpark assignment notebook and supporting assignment notes.

The notebook is intended to be run in a Databricks environment, such as Databricks Free Edition, because it uses Spark session APIs, Databricks Volumes, Parquet output, and Delta table writes.

Main notebook:

- `StayNest_S06_assignment_notebook.ipynb`

Required input data files:

- `bookings.csv`
- `hotels.csv`
- `customers.csv`

The assignment is based on StayNest, a hotel booking platform that has moved its analytics workload from single-machine scripts to Spark on Databricks. The notebook answers common business analytics questions such as revenue by city, top hotels, hotel category performance, and enriched booking datasets using PySpark DataFrames and Spark SQL.

## Data Used

The notebook requires three CSV datasets:

- `bookings.csv`: booking-level records with booking ID, customer ID, hotel ID, booking date, city, number of nights, amount, and booking status.
- `hotels.csv`: hotel lookup data with hotel ID, hotel name, city, category, and star rating.
- `customers.csv`: customer lookup data with customer ID, customer name, city, signup date, and membership tier.

Section 0 of the notebook loads these files from a Databricks Volume into:

- `bookings_df`
- `hotels_df`
- `customers_df`

The expected row counts are 12,000 bookings, 200 hotels, and 2,000 customers.

## Notebook Task Summary

### Task 1 - Read and Inspect

This task validates the loaded `bookings_df` DataFrame. The notebook prints the schema, counts the number of booking rows, shows the first few records, and displays summary statistics with `describe()`.

The purpose is to confirm that the CSV was loaded correctly, Spark inferred the expected columns and data types, and the booking data is ready for analysis.

### Task 2 - Select and Filter

This task filters bookings to a smaller business-relevant result set. It keeps only completed bookings where:

- `amount` is greater than 10,000
- `city` is either Goa or Mumbai

The notebook uses `F.col()`, combines filter conditions with `&`, and uses `.isin("Goa", "Mumbai")`. It then selects useful columns such as booking ID, booking date, city, nights, and amount.

The purpose is to practice conditional filtering and column selection with the PySpark DataFrame API.

### Task 3 - Derived Columns

This task adds new analytical columns to `bookings_df`:

- `amount_with_gst`: booking amount increased by 12 percent GST.
- `value_tier`: classifies bookings as `premium`, `standard`, or `budget`.
- `booking_month`: extracts the month from `booking_date`.

In the completed notebook, `premium` bookings are those with `amount > 15000`, `standard` bookings have `amount > 5000`, and all remaining bookings are marked as `budget`.

The purpose is to practice `withColumn`, arithmetic expressions, `when`/`otherwise`, and date functions.

### Task 4 - Aggregations

This task calculates completed-booking performance by city. The notebook filters to `status = "completed"`, groups by `city`, and calculates:

- Number of bookings
- Total revenue
- Average booking amount
- Biggest booking amount
- Count of unique customers

The result is sorted by total revenue in descending order.

The purpose is to practice grouped aggregations, aliases, distinct counts, rounding, casting, and result ordering.

### Task 5 - Joins

This task enriches booking records with hotel and customer information. The notebook performs:

- An inner join between bookings and hotels to add hotel details.
- A left join between bookings and hotels to retain all bookings.
- A `left_anti` join to check for bookings whose `hotel_id` does not exist in the hotels dataset.
- A three-way join across bookings, customers, and hotels.

The orphaned booking check is expected to return 0 records.

The purpose is to practice common Spark join types and build enriched datasets that are useful for downstream analytics.

### Task 6 - Spark SQL and Window Function

This task uses both Spark SQL and a PySpark window function.

First, the notebook registers the DataFrames as temporary views:

- `bookings`
- `hotels`
- `customers`

It then runs a SQL query to calculate completed-booking revenue by hotel category.

Second, it uses a window specification partitioned by city and ordered by revenue to rank hotels within each city. The notebook returns the top 3 hotels by completed-booking revenue for every city.

The purpose is to practice switching between DataFrame operations and SQL, and to use window functions for ranked business results.

### Task 7 - Write the Result

This task persists the city-level revenue result from Task 4.

The notebook writes `final_df` in two formats:

- Parquet output using the configured Databricks `BASE` location
- Delta table named `workspace.default.city_revenue`

It then reads the Delta table back with `spark.table("workspace.default.city_revenue").show()` to confirm that the write succeeded.

The purpose is to practice saving Spark results as files and managed Delta tables in Databricks.

### Task 8 - One Chained Pipeline

This task combines multiple DataFrame transformations into one readable chain. The pipeline:

1. Starts from completed bookings.
2. Joins bookings with hotels.
3. Keeps only hotels with `star_rating >= 4.0`.
4. Groups results by hotel category.
5. Sums booking revenue.
6. Orders categories by revenue descending.
7. Limits the result to the top 5 categories.
8. Ends with a single `.show()` action.

The purpose is to practice writing compact, production-style PySpark pipelines where each transformation flows into the next.

## How to Run

Run the notebook in Databricks Free Edition:

1. Upload `bookings.csv`, `hotels.csv`, and `customers.csv` to a Databricks Volume.
2. Set `BASE` in Section 0 to the Volume path.
3. Run each notebook section in order.
4. Keep the output visible for submission.

The notebook uses PySpark DataFrame APIs, Spark SQL, Parquet output, and Delta table writes.
