package rs.project.spark.analysis;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

public class LateGoals {
    public static void run(SparkSession spark) {
        // ucitavamo rezultate utakmica
        Dataset<Row> resultsDF = spark.read()
                .option("header", "true")
                .csv("src/main/resources/results.csv")
                .withColumn("home_score", functions.col("home_score").cast("int"))
                .withColumn("away_score", functions.col("away_score").cast("int"));

        // ovde koristimo try_cast da izbegnemo gresku na "NA"
        Dataset<Row> goalsDF = spark.read()
                .option("header", "true")
                .csv("src/main/resources/goalscorers.csv")
                .withColumn("minute", functions.expr("try_cast(minute as int)"));

        // filtriramo golove posle 60 minuta i brojimo po utakmici
        Dataset<Row> lateGoals = goalsDF.filter("minute >= 60")
                .groupBy("date", "home_team", "away_team")
                .agg(functions.count("*").alias("LateGoals"));

        // ukupan broj golova po utakmici
        Dataset<Row> totalGoals = goalsDF.groupBy("date", "home_team", "away_team")
                .agg(functions.count("*").alias("TotalGoals"));

        // spajamo sa tabelom rezultata da dobijemo dodatne informacije
        Dataset<Row> joined = resultsDF.join(lateGoals,
                new String[]{"date", "home_team", "away_team"})
                .join(totalGoals,
                new String[]{"date", "home_team", "away_team"})
                .filter("LateGoals >= 4")
                .select("date", "home_team", "away_team", "tournament", "LateGoals", "TotalGoals");

        // ispisujemo rezultate
        joined.show(50, false);
    }
}
