package rs.project.spark.main;

import rs.project.spark.analysis.SerbiaMatches;
import rs.project.spark.analysis.LateGoals;
import rs.project.spark.analysis.WorldCupGoals;
import rs.project.spark.analysis.CleanSheets;

import org.apache.spark.sql.SparkSession;
import org.apache.log4j.Logger;
import org.apache.log4j.Level;

public class Main {
    public static void main(String[] args) {
        // utisavamo Spark logove
        Logger.getLogger("org").setLevel(Level.ERROR);
        Logger.getLogger("akka").setLevel(Level.ERROR);

        SparkSession spark = SparkSession.builder()
                .appName("Fudbalska utakmica")
                .master("local[*]")
                .getOrCreate();

       SerbiaMatches.run(spark);
       LateGoals.run(spark);
       WorldCupGoals.run(spark);
       CleanSheets.run(spark);

        spark.stop();
    }
}