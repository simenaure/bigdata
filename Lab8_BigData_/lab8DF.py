import sys
from pyspark import *
from pyspark.sql import SparkSession
from datetime import datetime

# Set input and output folders
inputPath  = "/share/students/bigdata/Dati/Lab7/datiCompleti/register.csv" 
inputPath2 = "/share/students/bigdata/Dati/Lab7/datiCompleti/stations.csv" 
threshold  = 0.6 
outputPath = "out_Lab8DF"



spark = SparkSession.builder.appName("Spark Lab #7 - Template").getOrCreate()


# Read the content of the input file register.csv and store it into a DataFrame
# The input file has a header
# Schema of the input data:

inputDF = spark.read.format("csv").option("delimiter", "\\t").option("header", True).option("inferSchema", True).load(inputPath)


# Remove the lines with num free slots=0 && num used slots=0
filteredDF = inputDF.filter("free_slots<>0 OR used_slots<>0")


def fullFunction(free_slots):
    if free_slots==0:
        return 1
    else:
        return 0


# Define the UDF
# name: full
# output: integer value
spark.udf.register("full", fullFunction)


# Define a DataFrame 
stationWeekdayHourDF = filteredDF.selectExpr("station", "date_format(timestamp,'EE') as dayofweek", "hour(timestamp) as hour", "full(free_slots) as fullstatus")


# Define one group for each combination "station, dayofweek, hour"
rgdStationWeekdayHourDF = stationWeekdayHourDF.groupBy("station", "dayofweek", "hour")


# Compute the criticality for each group (station, dayofweek, hour),

stationWeekdayHourCriticalityDF = rgdStationWeekdayHourDF.agg({"fullStatus": "avg"}).withColumnRenamed("avg(fullStatus)", "criticality")

# Select only the lines with criticality > threshold
selectedPairsDF = stationWeekdayHourCriticalityDF.filter("criticality>"+str(threshold))

# Read the content of the input file stations.csv and store it into a DataFrame
stationsDF = spark.read.format("csv").option("delimiter", "\\t").option("header", True).option("inferSchema", True).load(inputPath2)

# Join the selected critical "situations" with the stations table to get the coordinates
selectedPairsCoordinatesDF = selectedPairsDF.join(stationsDF, selectedPairsDF.station == stationsDF.id)

# Sort the content of the DataFrame
selectedPairsIdCoordinatesCriticalityDF = selectedPairsCoordinatesDF.selectExpr("station", "dayofweek", "hour", "longitude", "latitude", "criticality").sort(selectedPairsCoordinatesDF.criticality.desc(),      selectedPairsCoordinatesDF.station,      selectedPairsCoordinatesDF.dayofweek,      selectedPairsCoordinatesDF.hour)

selectedPairsIdCoordinatesCriticalityDF.write.format("csv").option("header", True).save(outputPath)

# Close the Spark session
spark.stop()

