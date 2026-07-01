package rs.project.spark.analysis;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

public class WorldCupGoals {
    public static void run(SparkSession spark) {
        // ovde se isto ucitavaju rezultati utakmica, i koristi se try_cast da izbegnemo gresku na "NA"
        Dataset<Row> resultsDF = spark.read()
                .option("header", "true")
                .csv("src/main/resources/results.csv")
                .withColumn("home_score", functions.expr("try_cast(home_score as int)"))
                .withColumn("away_score", functions.expr("try_cast(away_score as int)"));

        // filtrira samo FIFA World Cup
        Dataset<Row> wcMatches = resultsDF.filter("tournament = 'FIFA World Cup'");

        // golovi domacih timova
        Dataset<Row> homeGoals = wcMatches.groupBy("home_team")
                .agg(functions.sum("home_score").alias("goals"))
                .withColumnRenamed("home_team", "team");

        // golovi gostujucih timova
        Dataset<Row> awayGoals = wcMatches.groupBy("away_team")
                .agg(functions.sum("away_score").alias("goals"))
                .withColumnRenamed("away_team", "team");

        // ukupni golovi po timu
        Dataset<Row> allGoals = homeGoals.union(awayGoals)
                .groupBy("team")
                .agg(functions.sum("goals").alias("total_goals"))
                .orderBy(functions.desc("total_goals"));

                Dataset<Row> withContinent = allGoals
                .withColumn("continent",
                        functions.when(functions.col("team").isin("Brazil", "Argentina", "Uruguay", "Chile"), "South America")
                                .when(functions.col("team").isin("Germany", "Italy", "France", "Spain", "England"), "Europe")
                                .when(functions.col("team").isin("Nigeria", "Cameroon", "Ghana", "South Africa"), "Africa")
                                .when(functions.col("team").isin("Japan", "South Korea", "China", "Australia"), "Asia/Oceania")
                                .otherwise("Other")
                );

        // najbolji tim po kontinentu
        Dataset<Row> topByContinent = withContinent.groupBy("continent")
                .agg(functions.max("total_goals").alias("max_goals"))
                .orderBy("continent");

        System.out.println("Najefikasnije reprezentacije po kontinentima na FIFA World Cup:");
        withContinent.show(50, false);
        topByContinent.show(false);
    }
}
