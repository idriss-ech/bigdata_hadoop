import java.io.IOException;
import java.net.URLDecoder;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Job 1 : Comptage des tags par pays
 * Sortie : pays:tag \t count
 */
public class FlickrTagCountJob {

    /**
     * Mapper qui extrait pays et tags, émet (pays:tag, 1)
     */
    public static class TagCountMapper
            extends Mapper<Object, Text, Text, IntWritable> {

        private Text countryTag = new Text();
        private final static IntWritable one = new IntWritable(1);

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            try {
                String line = value.toString();
                String[] fields = line.split("\t");

                if (fields.length < 12) {
                    return;
                }

                String userTags = fields[8];
                String longitudeStr = fields[10];
                String latitudeStr = fields[11];

                if (longitudeStr.isEmpty() || latitudeStr.isEmpty()) {
                    return;
                }

                double longitude = Double.parseDouble(longitudeStr);
                double latitude = Double.parseDouble(latitudeStr);

                if (longitude == -1.0 || latitude == -1.0) {
                    return;
                }

                Country country = Country.getCountryAt(latitude, longitude);
                if (country == null) {
                    return;
                }

                String countryCode = country.toString();

                if (userTags.isEmpty()) {
                    return;
                }

                String decodedTags = URLDecoder.decode(userTags, "UTF-8");
                String[] tags = decodedTags.split(",");

                for (String tag : tags) {
                    tag = tag.trim();
                    if (!tag.isEmpty()) {
                        // Clé composite : pays:tag
                        countryTag.set(countryCode + ":" + tag);
                        context.write(countryTag, one);
                    }
                }

            } catch (Exception e) {
                // Ignorer les lignes mal formatées
            }
        }
    }

    /**
     * Reducer qui compte les occurrences de chaque pays:tag
     */
    public static class TagCountReducer
            extends Reducer<Text, IntWritable, Text, IntWritable> {

        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {

            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }

            context.write(key, new IntWritable(sum));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();

        if (args.length < 2) {
            System.err.println("Usage: FlickrTagCountJob <input> <output>");
            System.exit(2);
        }

        Job job = Job.getInstance(conf, "Flickr Tag Count - Job 1");
        job.setJarByClass(FlickrTagCountJob.class);

        job.setMapperClass(TagCountMapper.class);
        job.setReducerClass(TagCountReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        long startTime = System.currentTimeMillis();

        boolean success = job.waitForCompletion(true);

        long endTime = System.currentTimeMillis();
        long executionTime = endTime - startTime;

        System.out.println("========================================");
        System.out.println("JOB 1 - TEMPS D'EXÉCUTION: " + executionTime + " ms");
        System.out.println("========================================");

        System.exit(success ? 0 : 1);
    }
}
