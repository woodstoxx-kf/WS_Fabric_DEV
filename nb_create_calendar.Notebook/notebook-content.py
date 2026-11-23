# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "73e84d5b-0d7b-4309-87ce-6c79002fb45f",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "6b03991e-820c-4f8b-a8b3-2a5254e310a4",
# META       "known_lakehouses": [
# META         {
# META           "id": "73e84d5b-0d7b-4309-87ce-6c79002fb45f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Fabric notebook (PySpark): bouwt dim_calendar als Delta-tabel in het default Lakehouse.
# Reproduceert de DAX-tabel 'Kalender' (CALENDAR + ADDCOLUMNS) volledig met Spark-functies.
# Niet meegenomen (Direct Lake ondersteunt geen berekende kolommen): kolom [projectie] en
# measure [Aantal projecten in uitvoering] -> die verhuizen naar het semantisch model.

from pyspark.sql import functions as F

TABLE_NAME = "dim_calendar"
START_DATE = "2015-01-01"
END_YEAR_OFFSET = 3  # DAX: DATE(YEAR(TODAY()) + 3, 12, 31)

MONTHS_LONG = ["januari", "februari", "maart", "april", "mei", "juni", "juli",
               "augustus", "september", "oktober", "november", "december"]
MONTHS_SHORT = ["jan", "feb", "mrt", "apr", "mei", "jun", "jul", "aug", "sep", "okt", "nov", "dec"]
# Zondag eerst: Spark dayofweek() geeft zondag = 1 ... zaterdag = 7 (= DAX WEEKDAY type 1)
DAYS_LONG = ["zondag", "maandag", "dinsdag", "woensdag", "donderdag", "vrijdag", "zaterdag"]
DAYS_SHORT = ["zo", "ma", "di", "wo", "do", "vr", "za"]


def lookup(values, index_col):
    return F.element_at(F.array(*[F.lit(v) for v in values]), index_col)


date_range = F.sequence(
    F.to_date(F.lit(START_DATE)),
    F.make_date(F.year(F.current_date()) + F.lit(END_YEAR_OFFSET), F.lit(12), F.lit(31)),
    F.expr("INTERVAL 1 DAY"),
)

base = spark.range(1).select(F.explode(date_range).alias("Date"))

year, month, dow = F.year("Date"), F.month("Date"), F.dayofweek("Date")
quarter = F.quarter("Date")
# DAX FORMAT(date, "WW"): zondag = eerste dag van de week, week 1 bevat 1 januari
jan1_dow = F.dayofweek(F.make_date(year, F.lit(1), F.lit(1)))
week_no = F.floor((F.dayofyear("Date") - 1 + jan1_dow - 1) / 7) + 1

dim = base.select(
    "Date",
    F.date_format("Date", "yyyyMMdd").cast("int").alias("DateAsInteger"),
    year.alias("Year"),
    month.alias("Monthnumber"),
    F.concat_ws("-", year, month).alias("YearMonthLink"),
    F.date_format("Date", "yyyy/MM").alias("YearMonthnumber"),
    F.concat_ws("/", year.cast("string"), lookup(MONTHS_SHORT, month)).alias("YearMonthShort"),
    lookup(MONTHS_SHORT, month).alias("MonthNameShort"),
    lookup(MONTHS_LONG, month).alias("MonthNameLong"),
    dow.alias("DayOfWeekNumber"),
    lookup(DAYS_LONG, dow).alias("DayOfWeek"),
    lookup(DAYS_SHORT, dow).alias("DayOfWeekShort"),
    F.concat(F.lit("Q"), quarter).alias("Quarter"),
    F.concat(year, F.lit("/Q"), quarter).alias("YearQuarter"),
    # Geen spaties in kolomnamen: vermijdt Delta column mapping in Direct Lake
    F.date_format("Date", "dd/MM/yyyy").alias("Datum_DDMMYYYY"),
    F.concat(year, F.lit("/"), F.lpad(week_no.cast("string"), 2, "0")).alias("YearWeek"),
    F.trunc("Date", "month").alias("FirstDayOfMonth"),
)

(dim.coalesce(1)  # ~5.500 rijen: één bestand volstaat
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"common.{TABLE_NAME}"))

display(spark.sql(f"SELECT MIN(Date) AS first_date, MAX(Date) AS last_date, COUNT(*) AS days FROM common.{TABLE_NAME}"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
