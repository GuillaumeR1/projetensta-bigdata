package main.java.bigdatameteo;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

public class OptimisationAvro {

    public static void preparerAvro(SparkSession spark, String inputCsvPath, String outputAvroPath) {
        Dataset<Row> dfJour = OptimisationSpark.chargerCsvEtConstruireBaseJour(spark, inputCsvPath);

        dfJour.write()
                .mode(SaveMode.Overwrite)
                .format("avro")
                .save(outputAvroPath);
    }

    public static Dataset<Row> chargerBaseJourAvro(SparkSession spark, String avroPath) {
        return spark.read()
                .format("avro")
                .load(avroPath);
    }

    public static Dataset<Row> question1_nombreJoursSup35(Dataset<Row> dfJour) {
        return OptimisationSpark.question1_nombreJoursSup35(dfJour);
    }

    public static Dataset<Row> question2_joursLesPlusChaudsParDepartementEtParAnnee(Dataset<Row> dfJour) {
        return OptimisationSpark.question2_joursLesPlusChaudsParDepartementEtParAnnee(dfJour);
    }

    public static Dataset<Row> question3_plusLongueCanicule(Dataset<Row> dfJour) {
        return OptimisationSpark.question3_plusLongueCanicule(dfJour);
    }

    public static Dataset<Row> question4_top10JourneesPlusChaudes(Dataset<Row> dfJour) {
        return OptimisationSpark.question4_top10JourneesPlusChaudes(dfJour);
    }
}