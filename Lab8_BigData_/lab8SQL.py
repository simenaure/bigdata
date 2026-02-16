import sys
from pyspark import *
from pyspark.sql import SparkSession
from datetime import datetime

# Task 1


# Set input and output folders
inputPath  = "/share/students/bigdata/Dati/Lab7/datiCompleti/register.csv" 
inputPath2 = "/share/students/bigdata/Dati/Lab7/datiCompleti/stations.csv" 
threshold  = 0.6 
outputPath = "out_Lab8SQL" 


spark = SparkSession.builder.appName("Spark Lab #7 - Template").getOrCreate()


# Read the content of the input file register.csv and store it into a DataFrame
# The input file has a header
# Schema of the input data:

inputDF = spark.read.format("csv").option("delimiter", "\\t").option("header", True).option("inferSchema", True).load(inputPath)


inputDF.createOrReplaceTempView("readings")


def full(input):
    if input==0:
        return 1
    else:
        return 0

spark.udf.register("full", full())

# Select only the lines with free_slots != 0 or used_slots != 0 and then 
# compute the criticality for each group (station, dayofweek, hour)
# and select only the groups with criticality > threshold.

selectedPairsDF = spark.sql("""SELECT station, date_format(timestamp,'EE') as dayofweek, 
hour(timestamp) as hour, avg(full(free_slots)) as criticality 
FROM readings 
WHERE free_slots<>0 OR used_slots<>0
GROUP BY station, date_format(timestamp,'EE'), hour(timestamp)
HAVING avg(full(free_slots))>"""+str(threshold))


selectedPairsDF.createOrReplaceTempView("criticals")

#Task 2

# Read the content of the input file stations.csv and store it into a DataFrame

stationsDF = spark.read.format("csv").option("delimiter", "\\t").option("header", True).option("inferSchema", True).load(inputPath2)


stationsDF.createOrReplaceTempView("stations")


# Join the selected critical "situations" with the stations table to get the coordinates 
# Select only the column station, longitude, latitude and criticality and sort records by criticality, station
selectedPairsIdCoordinatesCriticalityDF = spark.sql("""SELECT station, dayofweek, hour, 
longitude, latitude, criticality
FROM criticals, stations
WHERE criticals.station = stations.id
ORDER BY criticality DESC, station, dayofweek, hour""")

selectedPairsIdCoordinatesCriticalityDF.write.format("csv").option("header", True).save(outputPath)

# Close the Spark session
spark.stop()



