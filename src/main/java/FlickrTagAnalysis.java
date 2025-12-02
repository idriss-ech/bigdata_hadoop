import java.io.IOException;
import java.net.URLDecoder;
import java.util.*;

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
 * Programme MapReduce pour trouver les K tags les plus populaires par pays
 * à partir des métadonnées Flickr.
 */
public class FlickrTagAnalysis {

    /**
     * Mapper qui extrait les tags et le pays de chaque photo.
     * Émet: (pays, StringAndInt(tag, 1))
     */
    public static class CountryTagMapper
            extends Mapper<Object, Text, Text, StringAndInt> {

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            try {
                String line = value.toString();
                String[] fields = line.split("\t");

                // Vérifier qu'on a assez de champs
                if (fields.length < 12) {
                    return;
                }

                // Champ 8: User tags (comma-separated, URL-encoded)
                // Champ 10: Longitude
                // Champ 11: Latitude
                String userTags = fields[8];
                String longitudeStr = fields[10];
                String latitudeStr = fields[11];

                // Vérifier que les coordonnées sont valides
                if (longitudeStr.isEmpty() || latitudeStr.isEmpty()) {
                    return;
                }

                double longitude = Double.parseDouble(longitudeStr);
                double latitude = Double.parseDouble(latitudeStr);

                // Ignorer les coordonnées invalides (-1.0 indique pas de géolocalisation)
                if (longitude == -1.0 || latitude == -1.0) {
                    return;
                }

                // Obtenir le pays à partir des coordonnées
                Country country = Country.getCountryAt(latitude, longitude);
                if (country == null) {
                    return;
                }

                String countryCode = country.toString();

                // Vérifier qu'il y a des tags
                if (userTags.isEmpty()) {
                    return;
                }

                // Décoder et séparer les tags
                String decodedTags = URLDecoder.decode(userTags, "UTF-8");
                String[] tags = decodedTags.split(",");

                // Émettre chaque tag avec le pays
                for (String tag : tags) {
                    tag = tag.trim();
                    if (!tag.isEmpty()) {
                        // Clé: pays, Valeur: StringAndInt(tag, 1)
                        context.write(new Text(countryCode), new StringAndInt(tag, 1));
                    }
                }

            } catch (Exception e) {
                // Ignorer les lignes mal formatées
                // (ne pas faire échouer le job pour une ligne corrompue)
            }
        }
    }

    /**
     * Combiner qui pré-agrège les tags localement et émet les top K locaux.
     */
    public static class TopKCombiner
            extends Reducer<Text, StringAndInt, Text, StringAndInt> {

        private int topK;

        @Override
        protected void setup(Context context) {
            Configuration conf = context.getConfiguration();
            topK = conf.getInt("topK", 10);
        }

        @Override
        public void reduce(Text key, Iterable<StringAndInt> values, Context context)
                throws IOException, InterruptedException {

            // Agréger les tags localement
            Map<String, Integer> tagCounts = new HashMap<>();
            for (StringAndInt val : values) {
                String tag = val.getTag();
                tagCounts.put(tag, tagCounts.getOrDefault(tag, 0) + val.getCount());
            }

            // Créer une PriorityQueue pour garder les top K locaux
            PriorityQueue<StringAndInt> topTags = new PriorityQueue<>(
                    (a, b) -> Integer.compare(b.getCount(), a.getCount()));

            // Ajouter tous les tags
            for (Map.Entry<String, Integer> entry : tagCounts.entrySet()) {
                topTags.add(new StringAndInt(entry.getKey(), entry.getValue()));
            }

            // Émettre les top K locaux
            int count = 0;
            while (!topTags.isEmpty() && count < topK) {
                context.write(key, topTags.poll());
                count++;
            }
        }
    }

    /**
     * Reducer qui calcule les top K tags globaux pour chaque pays.
     */
    public static class TopKTagReducer
            extends Reducer<Text, StringAndInt, Text, Text> {

        private int topK;

        @Override
        protected void setup(Context context) {
            Configuration conf = context.getConfiguration();
            topK = conf.getInt("topK", 10);
        }

        @Override
        public void reduce(Text key, Iterable<StringAndInt> values, Context context)
                throws IOException, InterruptedException {

            String country = key.toString();

            // Fusionner les StringAndInt reçus du combiner
            Map<String, Integer> tagCounts = new HashMap<>();
            for (StringAndInt val : values) {
                String tag = val.getTag();
                tagCounts.put(tag, tagCounts.getOrDefault(tag, 0) + val.getCount());
            }

            // Créer une PriorityQueue pour trier par count
            PriorityQueue<StringAndInt> topTags = new PriorityQueue<>(
                    (a, b) -> Integer.compare(b.getCount(), a.getCount()));

            // Ajouter tous les tags
            for (Map.Entry<String, Integer> entry : tagCounts.entrySet()) {
                topTags.add(new StringAndInt(entry.getKey(), entry.getValue()));
            }

            // Extraire les top K
            StringBuilder result = new StringBuilder();
            int count = 0;
            while (!topTags.isEmpty() && count < topK) {
                StringAndInt tagCount = topTags.poll();
                if (count > 0) {
                    result.append(",");
                }
                result.append(tagCount.toString());
                count++;
            }

            // Émettre le résultat
            context.write(new Text(country), new Text(result.toString()));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();

        if (args.length < 2) {
            System.err.println("Usage: FlickrTagAnalysis <input> <output> [K]");
            System.err.println("  K: nombre de top tags à afficher (défaut: 10)");
            System.exit(2);
        }

        // Lire le paramètre K (optionnel, défaut: 10)
        int topK = 10;
        if (args.length >= 3) {
            try {
                topK = Integer.parseInt(args[2]);
            } catch (NumberFormatException e) {
                System.err.println("K doit être un entier. Utilisation de la valeur par défaut: 10");
            }
        }

        // Stocker K dans la configuration
        conf.setInt("topK", topK);

        Job job = Job.getInstance(conf, "Flickr Top Tags Analysis");
        job.setJarByClass(FlickrTagAnalysis.class);

        // Mapper, Combiner et Reducer
        job.setMapperClass(CountryTagMapper.class);
        job.setCombinerClass(TopKCombiner.class);
        job.setReducerClass(TopKTagReducer.class);

        // Types de sortie du Mapper (et entrée du Combiner)
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(StringAndInt.class);

        // Types de sortie du Reducer
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Paths
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // Mesure du temps
        // long startTime = System.currentTimeMillis();

        boolean success = job.waitForCompletion(true);

        // long endTime = System.currentTimeMillis();
        // long executionTime = endTime - startTime;

        // System.out.println("========================================");
        // System.out.println("TEMPS D'EXÉCUTION TOTAL: " + executionTime + " ms");
        // System.out.println("Top K: " + topK);
        // System.out.println("========================================");

        System.exit(success ? 0 : 1);
    }
}
