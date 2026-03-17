package main.java.bigdatameteo;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class Main {

    public static void main(String[] args) {

        String inputCsvPath = "tmp/data/*.csv.gz";
        String parquetPath = "tmp/optimized/parquet";

        String outputQ1 = "tmp/results/q1_nombre_jours_sup_35";
        String outputQ2 = "tmp/results/q2_jours_plus_chauds_par_departement_et_annee";
        String outputQ3 = "tmp/results/q3_plus_longue_canicule";
        String outputQ4 = "tmp/results/q4_top10_journees_plus_chaudes";

        SparkSession spark = SparkSession.builder()
                .appName("MainParquet")
                .master("local[*]")
                .config("spark.sql.session.timeZone", "Europe/Paris")
                .config("spark.sql.shuffle.partitions", "8")
                .getOrCreate();

        try {
            OptimisationParquet.preparerParquet(spark, inputCsvPath, parquetPath);

            Dataset<Row> dfJour = OptimisationParquet.chargerBaseJourParquet(spark, parquetPath).cache();
            dfJour.count();

            Dataset<Row> q1 = OptimisationParquet.question1_nombreJoursSup35(dfJour);
            Dataset<Row> q2 = OptimisationParquet.question2_joursLesPlusChaudsParDepartementEtParAnnee(dfJour);
            Dataset<Row> q3 = OptimisationParquet.question3_plusLongueCanicule(dfJour);
            Dataset<Row> q4 = OptimisationParquet.question4_top10JourneesPlusChaudes(dfJour);

            OptimisationSpark.ecrireResultatCsv(q1, outputQ1);
            OptimisationSpark.ecrireResultatCsv(q2, outputQ2);
            OptimisationSpark.ecrireResultatCsv(q3, outputQ3);
            OptimisationSpark.ecrireResultatCsv(q4, outputQ4);

            System.out.println("Fichiers générés :");
            System.out.println(outputQ1);
            System.out.println(outputQ2);
            System.out.println(outputQ3);
            System.out.println(outputQ4);

        } finally {
            spark.stop();
        }
    }
}