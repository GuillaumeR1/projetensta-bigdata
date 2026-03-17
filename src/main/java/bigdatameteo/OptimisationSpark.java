package main.java.bigdatameteo;

import java.util.Arrays;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;

import static org.apache.spark.sql.functions.*;

public class OptimisationSpark {

    private static final double SEUIL_JOUR_13 = 35.0;
    private static final double SEUIL_NUIT_13 = 24.0;

    private static final double SEUIL_JOUR_33 = 35.0;
    private static final double SEUIL_NUIT_33 = 21.0;

    private static final double SEUIL_JOUR_69 = 34.0;
    private static final double SEUIL_NUIT_69 = 20.0;

    public static Dataset<Row> chargerCsvEtConstruireBaseJour(SparkSession spark, String inputPath) {
        Dataset<Row> df = spark.read()
                .option("header", "true")
                .option("sep", ";")
                .option("inferSchema", "false")
                .csv(inputPath)
                .withColumn("source_file", input_file_name())
                .withColumn("departement", regexp_extract(col("source_file"), "H_(\\d{2})_", 1))
                .filter(col("departement").isin("13", "33", "69"));

        if (hasColumn(df, "QT")) {
            df = df.filter(
                    col("QT").isin("0", "1", "9")
                            .or(col("QT").equalTo(0))
                            .or(col("QT").equalTo(1))
                            .or(col("QT").equalTo(9))
                            .or(col("QT").isNull())
            );
        }

        if (hasColumn(df, "QTN")) {
            df = df.filter(
                    col("QTN").isin("0", "1", "9")
                            .or(col("QTN").equalTo(0))
                            .or(col("QTN").equalTo(1))
                            .or(col("QTN").equalTo(9))
                            .or(col("QTN").isNull())
            );
        }

        if (hasColumn(df, "QTX")) {
            df = df.filter(
                    col("QTX").isin("0", "1", "9")
                            .or(col("QTX").equalTo(0))
                            .or(col("QTX").equalTo(1))
                            .or(col("QTX").equalTo(9))
                            .or(col("QTX").isNull())
            );
        }

        Dataset<Row> dfFormate = df
                .withColumn("date_heure",
                        to_timestamp(
                                lpad(trim(col("AAAAMMJJHH").cast("string")), 10, "0"),
                                "yyyyMMddHH"
                        ))
                .withColumn("jour", to_date(col("date_heure")))
                .withColumn("annee", year(col("date_heure")))
                .withColumn("t", col("T").cast("double").divide(10.0))
                .withColumn("tn", col("TN").cast("double").divide(10.0))
                .withColumn("tx", col("TX").cast("double").divide(10.0))
                .filter(col("date_heure").isNotNull())
                .filter(col("jour").isNotNull())
                .select("departement", "date_heure", "jour", "annee", "t", "tn", "tx");

        Dataset<Row> dfJour = dfFormate
                .groupBy("departement", "jour", "annee")
                .agg(
                        max("tx").alias("tmax"),
                        min("tn").alias("tmin"),
                        avg("t").alias("tmoy")
                )
                .filter(col("tmax").isNotNull().and(col("tmin").isNotNull()));

        Dataset<Row> dfAvecSeuils = dfJour
                .withColumn("seuil_jour",
                        when(col("departement").equalTo("13"), lit(SEUIL_JOUR_13))
                                .when(col("departement").equalTo("33"), lit(SEUIL_JOUR_33))
                                .when(col("departement").equalTo("69"), lit(SEUIL_JOUR_69))
                )
                .withColumn("seuil_nuit",
                        when(col("departement").equalTo("13"), lit(SEUIL_NUIT_13))
                                .when(col("departement").equalTo("33"), lit(SEUIL_NUIT_33))
                                .when(col("departement").equalTo("69"), lit(SEUIL_NUIT_69))
                )
                .withColumn("jour_gt_35", col("tmax").gt(35.0))
                .withColumn("jour_canicule",
                        col("tmax").geq(col("seuil_jour"))
                                .and(col("tmin").geq(col("seuil_nuit")))
                );

        return dfAvecSeuils;
    }

    public static Dataset<Row> question1_nombreJoursSup35(Dataset<Row> dfJour) {
        return dfJour
                .filter(col("jour_gt_35"))
                .groupBy("departement")
                .agg(count("*").alias("nb_jours_gt_35"))
                .orderBy(col("departement").asc());
    }

    public static Dataset<Row> question2_joursLesPlusChaudsParDepartementEtParAnnee(Dataset<Row> dfJour) {
        WindowSpec w = Window.partitionBy("departement", "annee")
                .orderBy(col("tmax").desc(), col("jour").asc());

        return dfJour
                .withColumn("rang", dense_rank().over(w))
                .filter(col("rang").equalTo(1))
                .select(
                        col("departement"),
                        col("annee"),
                        col("jour"),
                        round(col("tmax"), 2).alias("tmax"),
                        round(col("tmin"), 2).alias("tmin"),
                        round(col("tmoy"), 2).alias("tmoy")
                )
                .orderBy(col("departement").asc(), col("annee").asc(), col("jour").asc());
    }

    public static Dataset<Row> question3_plusLongueCanicule(Dataset<Row> dfJour) {
        Dataset<Row> canicule = dfJour.filter(col("jour_canicule"));

        WindowSpec wOrdre = Window.partitionBy("departement").orderBy(col("jour"));
        WindowSpec wGroupe = Window.partitionBy("departement", "groupe");

        Dataset<Row> suite = canicule
                .withColumn("jour_precedent", lag(col("jour"), 1).over(wOrdre))
                .withColumn("nouveau_groupe",
                        when(col("jour_precedent").isNull(), lit(1))
                                .when(datediff(col("jour"), col("jour_precedent")).equalTo(1), lit(0))
                                .otherwise(lit(1))
                )
                .withColumn("groupe", sum("nouveau_groupe").over(wOrdre))
                .withColumn("debut_canicule", min("jour").over(wGroupe))
                .withColumn("fin_canicule", max("jour").over(wGroupe))
                .withColumn("nb_jours", count("*").over(wGroupe))
                .withColumn("annee", year(col("debut_canicule")))
                .select("departement", "groupe", "annee", "debut_canicule", "fin_canicule", "nb_jours")
                .distinct()
                .filter(col("nb_jours").geq(3));

        WindowSpec wBest = Window.partitionBy("departement")
                .orderBy(col("nb_jours").desc(), col("debut_canicule").asc());

        return suite
                .withColumn("rn", row_number().over(wBest))
                .filter(col("rn").equalTo(1))
                .select(
                        col("departement"),
                        col("annee"),
                        col("nb_jours"),
                        col("debut_canicule"),
                        col("fin_canicule")
                )
                .orderBy(col("departement").asc());
    }

    public static Dataset<Row> question4_top10JourneesPlusChaudes(Dataset<Row> dfJour) {
        return dfJour
                .select(
                        col("departement"),
                        col("jour"),
                        col("annee"),
                        round(col("tmax"), 2).alias("tmax"),
                        round(col("tmin"), 2).alias("tmin"),
                        round(col("tmoy"), 2).alias("tmoy")
                )
                .orderBy(col("tmax").desc(), col("tmoy").desc(), col("jour").asc())
                .limit(10);
    }

    public static void ecrireResultatCsv(Dataset<Row> df, String outputPath) {
        df.coalesce(1)
                .write()
                .mode(SaveMode.Overwrite)
                .option("header", "true")
                .option("sep", ";")
                .csv(outputPath);
    }

    private static boolean hasColumn(Dataset<Row> df, String columnName) {
        return Arrays.asList(df.columns()).contains(columnName);
    }
}