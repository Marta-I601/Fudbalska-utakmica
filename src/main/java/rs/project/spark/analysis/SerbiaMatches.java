package rs.project.spark.analysis;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;

public class SerbiaMatches {
    public static void run(SparkSession spark) {
        JavaSparkContext sc = new JavaSparkContext(spark.sparkContext());

        JavaRDD<String> lines = sc.textFile("src/main/resources/results.csv");

        JavaRDD<String[]> data = lines.map(line -> line.split(","))
                                      .filter(arr -> !arr[0].equals("date"));

        JavaRDD<Tuple2<String, String>> matches = data
            .filter(arr -> arr[1].equals("Serbia") || arr[2].equals("Serbia"))
            .map(arr -> {
                String opponent = arr[1].equals("Serbia") ? arr[2] : arr[1];
                int serbiaGoals = arr[1].equals("Serbia") ? Integer.parseInt(arr[3]) : Integer.parseInt(arr[4]);
                int oppGoals = arr[1].equals("Serbia") ? Integer.parseInt(arr[4]) : Integer.parseInt(arr[3]);
                String result;
                if (serbiaGoals > oppGoals) result = "Win";
                else if (serbiaGoals < oppGoals) result = "Loss";
                else result = "Draw";
                return new Tuple2<>(opponent, result);
            });

        matches.groupBy(Tuple2::_1).foreach(opponent -> {
            int total = 0, wins = 0, draws = 0, losses = 0;
            for (Tuple2<String, String> m : opponent._2) {
                total++;
                if (m._2.equals("Win")) wins++;
                else if (m._2.equals("Draw")) draws++;
                else losses++;
            }
            double winPct = (wins * 100.0) / total;
            double drawPct = (draws * 100.0) / total;
            double lossPct = (losses * 100.0) / total;
            System.out.println(opponent._1 + " | " + total + " | " + winPct + " | " + drawPct + " | " + lossPct);
        });
    }
}
