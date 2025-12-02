import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Job 2 : Extraction des top K tags par pays avec tri Hadoop
 * Utilise des comparateurs personnalisés pour limiter l'utilisation mémoire
 */
public class FlickrTopKJob {

    /**
     * Mapper qui parse la sortie du Job 1 et émet CountryTagCount
     */
    public static class TopKMapper
            extends Mapper<LongWritable, Text, CountryTagCount, NullWritable> {

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            try {
                String line = value.toString();
                String[] parts = line.split("\t");

                if (parts.length != 2) {
                    return;
                }

                // Parser "pays:tag"
                String[] countryTag = parts[0].split(":", 2);
                if (countryTag.length != 2) {
                    return;
                }

                String country = countryTag[0];
                String tag = countryTag[1];
                int count = Integer.parseInt(parts[1].trim());

                context.write(new CountryTagCount(country, tag, count),
                        NullWritable.get());

            } catch (Exception e) {
                // Ignorer les lignes mal formatées
            }
        }
    }

    /**
     * GroupingComparator : groupe par pays uniquement
     */
    public static class CountryGroupingComparator extends WritableComparator {

        protected CountryGroupingComparator() {
            super(CountryTagCount.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            CountryTagCount c1 = (CountryTagCount) a;
            CountryTagCount c2 = (CountryTagCount) b;
            // Compare UNIQUEMENT par pays
            return c1.getCountry().compareTo(c2.getCountry());
        }
    }

    /**
     * SortComparator : tri par pays puis count décroissant
     */
    public static class CountrySortComparator extends WritableComparator {

        protected CountrySortComparator() {
            super(CountryTagCount.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            CountryTagCount c1 = (CountryTagCount) a;
            CountryTagCount c2 = (CountryTagCount) b;

            // Tri par pays
            int cmp = c1.getCountry().compareTo(c2.getCountry());
            if (cmp != 0) {
                return cmp;
            }

            // Puis count décroissant
            return Integer.compare(c2.getCount(), c1.getCount());
        }
    }

    /**
     * Reducer qui prend les top K tags (déjà triés par Hadoop)
     */
    public static class TopKReducer
            extends Reducer<CountryTagCount, NullWritable, Text, Text> {

        private int topK;
        private String lastCountry = null;
        private StringBuilder resultBuilder = null;
        private int tagCount = 0;

        @Override
        protected void setup(Context context) {
            Configuration conf = context.getConfiguration();
            topK = conf.getInt("topK", 10);
        }

        @Override
        public void reduce(CountryTagCount key, Iterable<NullWritable> values,
                Context context)
                throws IOException, InterruptedException {

            String currentCountry = key.getCountry();

            // Si nouveau pays, émettre le résultat du pays précédent
            if (lastCountry != null && !lastCountry.equals(currentCountry)) {
                context.write(new Text(lastCountry), new Text(resultBuilder.toString()));
                resultBuilder = new StringBuilder();
                tagCount = 0;
            }

            // Si on n'a pas encore K tags pour ce pays
            if (lastCountry == null || !lastCountry.equals(currentCountry) || tagCount < topK) {
                if (resultBuilder == null) {
                    resultBuilder = new StringBuilder();
                }
                if (tagCount > 0) {
                    resultBuilder.append(",");
                }
                resultBuilder.append(key.getTag()).append(":").append(key.getCount());
                tagCount++;
            }

            lastCountry = currentCountry;
        }

        @Override
        protected void cleanup(Context context)
                throws IOException, InterruptedException {
            // Émettre le dernier pays
            if (lastCountry != null && resultBuilder != null) {
                context.write(new Text(lastCountry), new Text(resultBuilder.toString()));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();

        if (args.length < 2) {
            System.err.println("Usage: FlickrTopKJob <input_job1_output> <output> [K]");
            System.err.println("  K: nombre de top tags (défaut: 10)");
            System.exit(2);
        }

        int topK = 10;
        if (args.length >= 3) {
            try {
                topK = Integer.parseInt(args[2]);
            } catch (NumberFormatException e) {
                System.err.println("K doit être un entier. Utilisation de la valeur par défaut: 10");
            }
        }

        conf.setInt("topK", topK);

        Job job = Job.getInstance(conf, "Flickr Top K Tags - Job 2");
        job.setJarByClass(FlickrTopKJob.class);

        job.setMapperClass(TopKMapper.class);
        job.setReducerClass(TopKReducer.class);

        // Types de sortie du Mapper
        job.setMapOutputKeyClass(CountryTagCount.class);
        job.setMapOutputValueClass(NullWritable.class);

        // Types de sortie du Reducer
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Comparateurs personnalisés
        job.setGroupingComparatorClass(CountryGroupingComparator.class);
        job.setSortComparatorClass(CountrySortComparator.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        long startTime = System.currentTimeMillis();

        boolean success = job.waitForCompletion(true);

        long endTime = System.currentTimeMillis();
        long executionTime = endTime - startTime;

        System.out.println("========================================");
        System.out.println("JOB 2 - TEMPS D'EXÉCUTION: " + executionTime + " ms");
        System.out.println("Top K: " + topK);
        System.out.println("========================================");

        System.exit(success ? 0 : 1);
    }
}
