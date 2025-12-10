package ma.enset.rdd;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.List;
import java.util.Arrays;
public class App2 {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf().setAppName("TotalVentesParVilleEtAnnee");
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<String> lignes = sc.textFile("vente2.txt");
        JavaPairRDD<String, Double> ventesVilleAnnee = lignes.mapToPair(ligne -> {
            String[] parts = ligne.split(",");
            String date = parts[0]; // format : yyyy-mm-dd
            String annee = date.split("-")[0];
            String ville = parts[1];
            double prix = Double.parseDouble(parts[3]);
            String cle = ville + "_" + annee;
            return new Tuple2<>(cle, prix);
        });

        JavaPairRDD<String, Double> totalVilleAnnee = ventesVilleAnnee.reduceByKey(Double::sum);

        totalVilleAnnee.foreach(tuple -> System.out.println(tuple._1() + " : " + tuple._2()));

        sc.close();
    }
}