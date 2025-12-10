package ma.enset.rdd;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.List;
import java.util.Arrays;

public class APP {
    public static void main(String[] args) {
        SparkConf conf=new SparkConf().setAppName("App1");
        JavaSparkContext sc=new JavaSparkContext(conf);

//        List<Double> num = Arrays.asList(12.0,23.5,14.0);
//        JavaRDD<Double> numRDD = sc.parallelize(num);
//        JavaRDD<Double> newnum = numRDD.map(note ->
//                {
//                    return note + 1;
//                }
//        );
//        JavaRDD<Double> newnum2 = newnum.filter(note -> note >13);
//        newnum2.collect().forEach(System.out::println);
        // Chargement du fichier ventes.txt
        JavaRDD<String> lignes = sc.textFile("vente.txt");

        // Supposons que chaque ligne est de la forme : date ville produit prix
        JavaPairRDD<String, Double> ventesParVille = lignes.mapToPair(ligne -> {
            String[] parts = ligne.split(",");
            String ville = parts[1];
            double prix = Double.parseDouble(parts[3]);
            return new Tuple2<>(ville, prix);
        });

        // Somme des ventes par ville
        JavaPairRDD<String, Double> totalParVille = ventesParVille.reduceByKey(Double::sum);

        totalParVille.foreach(tuple -> System.out.println(tuple._1() + " : " + tuple._2()));

        sc.close();
    }
}
