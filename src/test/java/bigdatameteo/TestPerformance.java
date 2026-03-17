package bigdatameteo;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class TestPerformance {

    private static final long TIMEOUT_MINUTES = 1L;

    public static void main(String[] args) {

        String inputCsvPath = "tmp/data/*.csv.gz";
        String avroPath = "tmp/optimized/avro";
        String parquetPath = "tmp/optimized/parquet";

        SparkSession spark = SparkSession.builder()
                .appName("TestPerformance")
                .master("local[*]")
                .config("spark.sql.session.timeZone", "Europe/Paris")
                .config("spark.sql.shuffle.partitions", "8")
                .getOrCreate();

        try {
            OptimisationAvro.preparerAvro(spark, inputCsvPath, avroPath);
            OptimisationParquet.preparerParquet(spark, inputCsvPath, parquetPath);

            System.out.println("=== Benchmark des 3 optimisations ===");

            benchmark(spark, "Optimisation Spark", () -> {
                Dataset<Row> dfJour = OptimisationSpark.chargerCsvEtConstruireBaseJour(spark, inputCsvPath).cache();
                dfJour.count();
                executerQuestions(dfJour);
            });

            benchmark(spark, "Optimisation Avro", () -> {
                Dataset<Row> dfJour = OptimisationAvro.chargerBaseJourAvro(spark, avroPath).cache();
                dfJour.count();
                executerQuestions(dfJour);
            });

            benchmark(spark, "Optimisation Parquet", () -> {
                Dataset<Row> dfJour = OptimisationParquet.chargerBaseJourParquet(spark, parquetPath).cache();
                dfJour.count();
                executerQuestions(dfJour);
            });

        } finally {
            spark.stop();
        }
    }

    private static void executerQuestions(Dataset<Row> dfJour) {
        OptimisationSpark.question1_nombreJoursSup35(dfJour).count();
        OptimisationSpark.question2_joursLesPlusChaudsParDepartementEtParAnnee(dfJour).count();
        OptimisationSpark.question3_plusLongueCanicule(dfJour).count();
        OptimisationSpark.question4_top10JourneesPlusChaudes(dfJour).count();
    }

    private static void benchmark(SparkSession spark, String nom, Runnable traitement) {
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try {
            long debut = System.nanoTime();

            Future<?> future = executor.submit(traitement);
            future.get(TIMEOUT_MINUTES, TimeUnit.MINUTES);

            long fin = System.nanoTime();
            double secondes = (fin - debut) / 1_000_000_000.0;

            System.out.printf("%s : %.3f s%n", nom, secondes);

        } catch (Exception e) {
            spark.sparkContext().cancelAllJobs();
            System.out.println(nom + " : recherche trop longue");
        } finally {
            executor.shutdownNow();
        }
    }
}