import org.scalatest.funsuite.AnyFunSuite
import org.apache.spark.sql.SparkSession

class WordCountTest extends AnyFunSuite {
  
  test("word count should handle empty input") {
    val spark = SparkSession.builder()
      .master("local[1]")
      .appName("test")
      .getOrCreate()
    
    import spark.implicits._
    
    val input = Seq("").toDS()
    val result = input.flatMap(tokenize)
    
    assert(result.count() == 0)
    
    spark.stop()
  }
  
  test("word count should normalize case") {
    // Test implementation
  }
}