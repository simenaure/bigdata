package it.polito.bigdata.hadoop;

import java.io.IOException;

import javax.naming.Context;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Lab - Reducer
 */


class ReducerBigData extends Reducer<
                IntWritable,           // Input key type
                IntWritable,    // Input value type
                Text,           // Output key type
                IntWritable> {  // Output value type
    
    @Override
    protected void reduce(
        IntWritable key, // Input key type
        Iterable<IntWritable> values, // Input value type
        Context context) throws IOException, InterruptedException {

		int count = 0;


    	for (IntWritable value : values)
    		count += value.get();
    	
    	context.write(new Text("Group = " + key.toString()), new IntWritable(count));
    	
    }
}
