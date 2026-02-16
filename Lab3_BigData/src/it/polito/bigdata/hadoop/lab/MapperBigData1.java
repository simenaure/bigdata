package it.polito.bigdata.hadoop.lab;

import java.io.IOException;

import javax.naming.Context;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Lab  - Mapper
 */

/* Set the proper data types for the (key,value) pairs */
class MapperBigData1 extends Mapper<
                    LongWritable, // Input key type
                    Text,         // Input value type
                    Text,         // Output key type
                    IntWritable> {// Output value type
    
    protected void map(
            LongWritable key,   // Input key type
            Text value,         // Input value type
            Context context) throws IOException, InterruptedException {

    		String[] input = value.toString().split(",");

        //input[0] = customer id
		//input[i] = product id

        // Emit pairs product1,product2
		for (int p1 = 1; p1 < input.length; p1++) {
			for (int p2 = 1; p2 < input.length; p2++) {
				if (input[p1].compareTo(input[p2])<0) {
					context.write(new Text(input[p1] + "," + input[p2]), new IntWritable(1));
				}
			}
		}
    }
}
