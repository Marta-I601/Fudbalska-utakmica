package rs.project.spark.analysis;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.functions;

public class CleanSheets {
    public static void run(SparkSession spark) {
        // ovde se ucitavaju rezultati utakmica, i koristi se try_cast da izbegnemo gresku na "NA"
        Dataset<Row> resultsDF = spark.read()
                .option("header", "true")
                .csv("src/main/resources/results.csv")
                .withColumn("home_score", functions.expr("try_cast(home_score as int)"))
                .withColumn("away_score", functions.expr("try_cast(away_score as int)"));

        Dataset<Row> homeCS = resultsDF.select(
                functions.col("date"),
                functions.col("home_team").alias("team"),
                functions.when(functions.col("away_score").equalTo(0), 1).otherwise(0).alias("clean_sheet")
        );

        Dataset<Row> awayCS = resultsDF.select(
                functions.col("date"),
                functions.col("away_team").alias("team"),
                functions.when(functions.col("home_score").equalTo(0), 1).otherwise(0).alias("clean_sheet")
        );

        Dataset<Row> allCS = homeCS.union(awayCS).orderBy("team", "date");

        WindowSpec w = Window.partitionBy("team").orderBy("date")
                .rowsBetween(Window.unboundedPreceding(), Window.currentRow());

        Dataset<Row> streaks = allCS.withColumn("streak",
                functions.sum("clean_sheet").over(w));

        // max niz po timu
        Dataset<Row> maxStreaks = streaks.groupBy("team")
                .agg(functions.max("streak").alias("max_clean_sheet_streak"))
                .orderBy(functions.desc("max_clean_sheet_streak"));

        // ispis rezultata
        maxStreaks.show(50, false);
    }
}
