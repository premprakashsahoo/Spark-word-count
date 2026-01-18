import org.apache.spark.sql.{SparkSession, Dataset}
import org.apache.spark.sql.functions._
import com.typesafe.scalalogging.LazyLogging
import scala.util.{Try, Success, Failure}

case class WordCountResult(word: String, count: Long)

object WordCountApp extends LazyLogging {
  
  /**
   * Configuration for word count job
   */
  case class Config(
    inputPath: String,
    outputPath: String,
    minWordLength: Int = 1,
    topN: Option[Int] = None
  )
  
  /**
   * Performs word count using Dataset API with functional error handling.
   */
  def wordCount(
    spark: SparkSession,
    config: Config
  ): Try[Unit] = {
    import spark.implicits._
    
    Try {
      logger.info(s"Starting word count for ${config.inputPath}")
      
      val wordCounts: Dataset[WordCountResult] = spark.read
        .textFile(config.inputPath)
        .flatMap(tokenize)
        .filter(_.length >= config.minWordLength)
        .groupByKey(identity)
        .count()
        .map { case (word, count) => WordCountResult(word, count) }
        .orderBy($"count".desc)
      
      // Apply limit if specified
      val finalResults = config.topN match {
        case Some(n) => wordCounts.limit(n)
        case None => wordCounts
      }
      
      // Save results
      finalResults
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .parquet(config.outputPath)  // Parquet for better compression
      
      logger.info(s"Results saved to ${config.outputPath}")
      
      // Log top 10
      logger.info("Top 10 words:")
      finalResults.show(10, truncate = false)
    }
  }
  
  /**
   * Tokenizes a line into words.
   */
  private def tokenize(line: String): Seq[String] = {
    line.toLowerCase
      .replaceAll("[^a-z\\s]", "")
      .split("\\s+")
      .filter(_.nonEmpty)
      .toSeq
  }
  
  /**
   * Parses command line arguments into Config.
   */
  private def parseArgs(args: Array[String]): Either[String, Config] = {
    args match {
      case Array(input, output) =>
        Right(Config(input, output))
      case Array(input, output, minLen) =>
        Try(minLen.toInt).toOption match {
          case Some(len) => Right(Config(input, output, len))
          case None => Left("Invalid minimum word length")
        }
      case _ =>
        Left("Usage: WordCountApp <input_path> <output_path> [min_word_length]")
    }
  }
  
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("WordCount-Production")
      .config("spark.sql.shuffle.partitions", "200")
      .getOrCreate()
    
    val result = for {
      config <- parseArgs(args)
      _      <- wordCount(spark, config).toEither.left.map(_.getMessage)
    } yield ()
    
    result match {
      case Right(_) =>
        logger.info("Word count completed successfully")
        System.exit(0)
      case Left(error) =>
        logger.error(s"Error: $error")
        System.exit(1)
    }
    
    spark.stop()
  }
}