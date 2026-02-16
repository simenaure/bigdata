package it.polito.bigdata.hadoop;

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
class MapperBigData extends Mapper<
                    Text, // Input key type
                    Text,         // Input value type
                    IntWritable,         // Output key type
                    IntWritable> {// Output value type
    
    protected void map(
            Text key,   // Input key type
            Text value,         // Input value type
            Context context) throws IOException, InterruptedException {

    	Integer count = Integer.parseInt(value.toString());
		int groupID = 0;
		if(count >= 500) {
			groupID = 5;
		}
		else {
			groupID = (int) Math.floor(count / 100);
		}
		context.write(new IntWritable(groupID), new IntWritable(1));
	}
    }

