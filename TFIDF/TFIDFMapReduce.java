package TFIDF;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.StringTokenizer;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.naming.Context;
import java.util.UUID;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.MapWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import org.apache.hadoop.util.Tool;


import org.apache.hadoop.util.ToolRunner;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.Writable;
import org.apache.log4j.Logger;
import java.util.List;

import TFIDF.WikiArticle;
import TFIDF.WholeFileInputFormat;

public class TFIDFMapReduce extends Configured implements Tool {

	public static enum DocCount{
		NUMDOCS
	};
	

	public static class RawFrequencyMapper extends Mapper<NullWritable, BytesWritable, Text, NullWritable> {
		
		private Text outKey = new Text();

		public void map(NullWritable key, BytesWritable value, Context context)
				throws IOException, InterruptedException {
			
			String rawText = new String(value.getBytes());

			String[] articles = rawText.split("\n");

			for(String article : articles){
				article = article.trim();
				if(article.isEmpty()){
					continue;
				}
			
			WikiArticle wiki = new WikiArticle(article, 1);

			String docID = wiki.getDocID();
			String bodyText = wiki.getWikiBody();
			
			if(!bodyText.isEmpty()){
			
			context.getCounter(DocCount.NUMDOCS).increment(1);

			StringTokenizer itr = new StringTokenizer(wiki.getWikiBody());
			
			while(itr.hasMoreTokens()){
				String word = itr.nextToken();
				
				outKey.set(word + "\t" + docID);
				context.write(outKey, NullWritable.get());
			}
		}
			}
			
		}

	}

	public static class RawFrequencyReducer extends Reducer<Text, NullWritable, Text, Text> {
		
		private Text outKey = new Text();
		private Text outVal = new Text();
		public void reduce(Text key, Iterable<NullWritable> values, Context context)
				throws IOException, InterruptedException {
			
			String[] parts = key.toString().split("\t");
			String word = parts[0];
			String docID = parts[1];
			int count = 0;

			for(NullWritable val : values){
				count++;
			}
			
			outKey.set(docID);
			outVal.set(word + "\t" + count);
			context.write(outKey, outVal);
			
		}
	}

	

	public static class TermFrequencyMapper extends Mapper<Object, Text, Text, Text> {
			private Text outKey = new Text();
			private Text outVal = new Text();
			
		public void map(Object key, Text value, Context context)
						throws IOException, InterruptedException {
				String[] parts = value.toString().split("\t");
				if(parts.length == 3){
					String docID = parts[0];
					String unigram = parts[1];
					String unigramFreq = parts[2];

					outKey.set(docID);
					outVal.set(unigram + "\t" + unigramFreq);
					context.write(outKey, outVal);
				}
			    
				}
	}
	public static class TFReducer extends Reducer<Text, Text, Text, Text> {
		private Text result = new Text();
		public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException{
			int maxFreq = 0;
			
			List<String> words = new ArrayList<>();
			List<Integer> frequencies = new ArrayList<>();

			for(Text value : values) {
				String[] parts = value.toString().split("\t");
				if(parts.length == 2){
					String unigram = parts[0];
					int freq = Integer.parseInt(parts[1]);
					words.add(unigram);
					frequencies.add(freq);
					if(freq > maxFreq){
						maxFreq = freq;
					}
				}
			}
			for(int i = 0; i < words.size(); i++){
				double tf = 0.5 + 0.5 * ((double) frequencies.get(i) / maxFreq);
				result.set(words.get(i) + "\t" + tf);
				context.write(key, result);
			}
		}
	}

	public static class TFIDFMapper extends Mapper<Object, Text, Text, Text> {
		private Text outKey = new Text();
		private Text outVal = new Text();

		public void map(Object key, Text value, Context context) throws IOException, InterruptedException{
			String[] parts = value.toString().split("\t");
			if(parts.length == 3){
				String docID = parts[0];
				String unigram = parts[1];
				String tf = parts[2];

				outKey.set(unigram);
				outVal.set(docID + "\t" + tf);
				context.write(outKey, outVal);
			}
		}
	}

	public static class TFIDFReducer extends Reducer<Text, Text, Text, Text> {
		private long N;
		private Text result = new Text();

		protected void setup(Context context) throws IOException, InterruptedException{
			N = context.getConfiguration().getLong(DocCount.NUMDOCS.name(), 0);
		}
		public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException{
			
			List<String> documents = new ArrayList<>();
			List<Double> tfValues = new ArrayList<>();


			for(Text val: values){
				String[] parts = val.toString().split("\t");
				if(parts.length==2){
					String docID = parts[0];
					double tf = Double.parseDouble(parts[1]);
					documents.add(docID);
					tfValues.add(tf);
				}
			}
			int ni = documents.size();
			if(ni == 0){
				return;
			}
			double idf = Math.log10((double) N / ni);
			for(int i =0; i < documents.size(); i++){
				String docID = documents.get(i);
				double tf = tfValues.get(i);
				double tfidf = tf * idf;
				result.set(key.toString() + "\t" + tfidf);
				context.write(new Text(docID), result);
			}

		}
	}


	public static int runJob(Configuration conf, String inputDir, String job1Out, String job2Out, String job3Out) throws Exception {
		// function to run job

		Job job1 = Job.getInstance(conf, "Raw Frequency Job");
		job1.setInputFormatClass(WholeFileInputFormat.class);
		job1.setJarByClass(TFIDFMapReduce.class);
		job1.setMapperClass(RawFrequencyMapper.class);
		job1.setReducerClass(RawFrequencyReducer.class);

		job1.setMapOutputKeyClass(Text.class);
		job1.setMapOutputValueClass(NullWritable.class);
		job1.setOutputKeyClass(Text.class);
		job1.setOutputValueClass(Text.class);

		FileInputFormat.addInputPath(job1, new Path(inputDir));
		FileOutputFormat.setOutputPath(job1, new Path(job1Out));

		if (!job1.waitForCompletion(true)) return 1;

		long totalDocs = job1.getCounters().findCounter(DocCount.NUMDOCS).getValue();

		Configuration tfConf = new Configuration();
		Job job2 = Job.getInstance(conf, "Term Freqnecy Job");
		job2.setJarByClass(TFIDFMapReduce.class);
		job2.setMapperClass(TermFrequencyMapper.class);
		job2.setReducerClass(TFReducer.class);

		job2.setMapOutputKeyClass(Text.class);
		job2.setMapOutputValueClass(Text.class);
		job2.setOutputKeyClass(Text.class);
		job2.setOutputValueClass(Text.class);

		FileInputFormat.addInputPath(job2, new Path(job1Out));
		FileOutputFormat.setOutputPath(job2, new Path(job2Out));
		if (!job2.waitForCompletion(true)) return 1;
		
		Configuration tfidfConf = new Configuration();
		Job job3 = Job.getInstance(conf, "TFIDF Job");
		job3.setJarByClass(TFIDFMapReduce.class);
		job3.setMapperClass(TFIDFMapper.class);
		job3.setReducerClass(TFIDFReducer.class);

		job3.setMapOutputKeyClass(Text.class);
		job3.setMapOutputValueClass(Text.class);
		job3.setOutputKeyClass(Text.class);
		job3.setOutputValueClass(Text.class);

		job3.getConfiguration().setLong(DocCount.NUMDOCS.name(), totalDocs);

		FileInputFormat.addInputPath(job3, new Path(job2Out));
		FileOutputFormat.setOutputPath(job3, new Path(job3Out));

		return job3.waitForCompletion(true) ? 0 : 1;
	}

	public static void main(String[] args) throws Exception {
		// ToolRunner allows for command line configuration parameters - suitable for
		// shifting between local job and yarn
		// example command: hadoop jar <path_to_jar.jar> <main_class> -D param=value
		// <input_path> <output_path>
		// We use -D mapreduce.framework.name=<value> where <value>=local means the job
		// is run locally and <value>=yarn means using YARN
		int res = ToolRunner.run(new Configuration(), new TFIDFMapReduce(), args);
		System.exit(res); // res will be 0 if all tasks are executed succesfully and 1 otherwise
	}

	@Override
	public int run(String[] args) throws Exception {
		// #TODO#: Update the following section
		Configuration conf = this.getConf();
		if(args.length < 4){
			return 1;
		}

		return runJob(conf, args[0], args[1], args[2], args[3]); // success
	}
}