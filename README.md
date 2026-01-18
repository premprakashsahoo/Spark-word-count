# Spark-word-count
# Compile
sbt compile

# Package
sbt package

# Submit to Spark
spark-submit \
  --class WordCount \
  --master local[*] \
  target/scala-2.12/spark-wordcount_2.12-1.0.jar \
  input.txt \
  output