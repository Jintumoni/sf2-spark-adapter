package org.astar.sf2;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class Main {
  public static void main(String[] args) {
    SparkSession spark = SparkSession.builder()
      .master("local[2]")
      .appName("sf2-spark-adapter")
      .getOrCreate();

    Dataset<Row> data = spark
      .read()
      .format("org.astar.sf2.SF2DataSource")
      .load("./data/sample.csv");

    data.explain();

    System.out.println("total records count " + data.count());

    data
      .where(data.col("age").geq("50"))
      .show(false);

  }
}