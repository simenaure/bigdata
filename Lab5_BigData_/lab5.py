
import sys
from pyspark import SparkConf, SparkContext

conf = SparkConf().setAppName("Name of my application")
sc = SparkContext(conf = conf)

# Set input and output folders

inputPath  = "/share/students/bigdata/Dati/Lab2/OutputFolderLab1"
outputPath = "res_out_Lab5/" 
prefix = "ho"

# Read input data
wordsFrequenciesRDD = sc.textFile(inputPath)

# Task 1
# Keep only the lines containing words that start with the prefix “ho”
selectedLinesRDD = wordsFrequenciesRDD.filter(lambda line: line.startswith(prefix))

# Print on the standard output the following statistics
# - The number of selected lines
numLines = selectedLinesRDD.count()
print("Num. selected lines: "+ str(numLines) ) 

#
# Print on the standard output the following statistics

# Select the values of frequency
maxfreqRDD = selectedLinesRDD.map(lambda line: float(line.split("\t")[1]))

# Compute the maximu value
maxfreq = maxfreqRDD.reduce(lambda freq1, freq2: max(freq1, freq2) )

# Print maxfreq on the standard output
print("Maximum frequency: "+ str(maxfreq) ) 

# Task 2
# Your application must select those lines that contain words with a frequency (freq) 
# greater than 80% of the maximum frequency (maxfreq) computed before.

# Keep only the lines with a frequency freq greater than 0.8*maxfreq.
selectedLinesMaxFreqRDD = selectedLinesRDD.filter(lambda line: float(line.split("\t")[1])>0.8*maxfreq)

# Count the number of selected lines and print this number on the standard output
numLinesMaxfreq = selectedLinesMaxFreqRDD.count()
print("Num. selected lines with freq > 0.8*maxfreq: "+ str(numLinesMaxfreq) ) 


# Select only the words (first field)
selectedWordsRDD = selectedLinesMaxFreqRDD.map(lambda line: line.split("\t")[0])


# Save the selected words (without frequency) in an output folder (one word per line)
selectedWordsRDD.saveAsTextFile(outputPath)





