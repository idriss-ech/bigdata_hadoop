
/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

public class WordCount {

    // Enum pour définir le compteur personnalisé
    public enum CustomCounters {
        EMPTY_LINES
    }

    public static class TokenizerMapper
            extends Mapper<Object, Text, Text, IntWritable> {

        private final static IntWritable one = new IntWritable(1);
        private Text word = new Text();

        public void map(Object key, Text value, Context context) throws IOException, InterruptedException {

            // Vérifier si la ligne est vide et incré menter le compteur
            String line = value.toString();
            if (line.trim().isEmpty()) {
                context.getCounter(CustomCounters.EMPTY_LINES).increment(1);
                return; // Ne pas traiter les lignes vides
            }

            StringTokenizer itr = new StringTokenizer(line);
            while (itr.hasMoreTokens()) {
                word.set(itr.nextToken());
                context.write(word, one);
            }
        }
    }

    public static class InMapperCombinerMapper
            extends Mapper<Object, Text, Text, IntWritable> {

        private HashMap<String, Integer> buffer;
        private Text word = new Text();
        private IntWritable countWritable = new IntWritable();

        @Override
        protected void setup(Context context) {
            buffer = new HashMap<>();
        }

        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            // Vérifier si la ligne est vide et incrémenter le compteur
            String line = value.toString();
            if (line.trim().isEmpty()) {
                context.getCounter(CustomCounters.EMPTY_LINES).increment(1);
                return; // Ne pas traiter les lignes vides
            }

            StringTokenizer itr = new StringTokenizer(line);
            while (itr.hasMoreTokens()) {
                String token = itr.nextToken();
                buffer.put(token, buffer.getOrDefault(token, 0) + 1);

                // Sécurité mémoire
                if (buffer.size() > 50000) {
                    flush(context);
                }
            }
        }

        @Override
        protected void cleanup(Context context)
                throws IOException, InterruptedException {
            flush(context);
        }

        private void flush(Context context)
                throws IOException, InterruptedException {
            for (Map.Entry<String, Integer> entry : buffer.entrySet()) {
                word.set(entry.getKey());
                countWritable.set(entry.getValue());
                context.write(word, countWritable);
            }
            buffer.clear();
        }
    }

    public static class IntSumReducer
            extends Reducer<Text, IntWritable, Text, IntWritable> {

        private IntWritable result = new IntWritable();

        public void reduce(Text key, Iterable<IntWritable> values,
                Context context) throws IOException, InterruptedException {

            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }

    public static void main(String[] args) throws Exception {

        Configuration conf = new Configuration();
        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();

        if (otherArgs.length < 2) {
            System.err.println("Usage: wordcount <in> [<in>...] <out>");
            System.exit(2);
        }

        Job job = Job.getInstance(conf, "word count");
        job.setJarByClass(WordCount.class);

        // Choix du Mapper
        // job.setMapperClass(InMapperCombinerMapper.class);
        job.setMapperClass(TokenizerMapper.class);

        job.setReducerClass(IntSumReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        for (int i = 0; i < otherArgs.length - 1; ++i) {
            FileInputFormat.addInputPath(job, new Path(otherArgs[i]));
        }

        FileOutputFormat.setOutputPath(
                job,
                new Path(otherArgs[otherArgs.length - 1]));

        job.setNumReduceTasks(3);

        // ---- MESURE DU TEMPS D'EXECUTION ----
        long startTime = System.currentTimeMillis();

        boolean success = job.waitForCompletion(true);

        long endTime = System.currentTimeMillis();
        long executionTime = endTime - startTime;

        System.out.println("========================================");
        System.out.println("TEMPS D'EXÉCUTION TOTAL: " + executionTime + " ms");
        System.out.println("Nombre de reducers: " + job.getNumReduceTasks());
        System.out.println("========================================");

        System.exit(success ? 0 : 1);
    }
}
