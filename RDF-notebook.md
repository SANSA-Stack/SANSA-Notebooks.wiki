SANSA uses the RDF data model for representing graphs consisting of triples with subject, predicate and object. RDF datasets may contain multiple RDF graphs and record information about each graph, allowing any of the upper layers of SANSA (Querying and ML) to make queries that involve information from more than one graph. Instead of directly dealing with RDF datasets, the target RDF datasets need to be converted into an RDD of triples. We name such an RDD the main dataset. The main dataset is based on an RDD data structure, which is a basic building block of the Spark framework. RDDs are in-memory collections of records that can be operated on in parallel on large clusters.
#### Triple reader example
```scala
import java.net.URI
import net.sansa_stack.rdf.spark.io.NTripleReader
import scala.collection.mutable

val input = "hdfs://namenode:8020/data/rdf.nt"
val triplesRDD = NTripleReader.load(spark, URI.create(input))

triplesRDD.take(5).foreach(println(_))
```
#### Triple Ops example
```scala
import java.net.{URI => JavaURI}
import scala.collection.mutable
import net.sansa_stack.rdf.spark.model.JenaSparkRDDOps
import org.apache.jena.graph.Node_URI
import net.sansa_stack.rdf.spark.model.TripleRDD
import org.apache.jena.graph.Node_Literal
import org.apache.jena.sparql.util.NodeFactoryExtra
import net.sansa_stack.rdf.spark.io.NTripleReader

val ops = JenaSparkRDDOps(sc)
import ops._

val input = "hdfs://namenode:8020/data/rdf.nt"
val triplesRDD = NTripleReader.load(spark, JavaURI.create(input))  
val graph: TripleRDD = triplesRDD

//Triples filtered by subject ( "http://dbpedia.org/resource/Charles_Dickens" )
println("All triples related to Dickens:\n" + graph.find(URI("http://dbpedia.org/resource/Charles_Dickens"), ANY, ANY).collect().mkString("\n"))

//Triples filtered by predicate ( "http://dbpedia.org/ontology/influenced" )
println("All triples for predicate influenced:\n" + graph.find(ANY, URI("http://dbpedia.org/ontology/influenced"), ANY).collect().mkString("\n"))

//Triples filtered by object ( <http://dbpedia.org/resource/Henry_James> )
println("All triples influenced by Henry_James:\n" + graph.find(ANY, ANY, URI("<http://dbpedia.org/resource/Henry_James>")).collect().mkString("\n"))

println("Number of triples: " + graph.find(ANY, ANY, ANY).distinct.count())
println("Number of subjects: " + graph.getSubjects.distinct.count())
println("Number of predicates: " + graph.getPredicates.distinct.count())
println("Number of objects: " + graph.getObjects.distinct.count())

val subjects = graph.filterSubjects(_.isURI()).collect.mkString("\n")
val predicates = graph.filterPredicates(_.isVariable()).collect.mkString("\n")
val objects = graph.filterObjects(_.isLiteral()).collect.mkString("\n")

graph.getTriples.take(5).foreach(println(_))
```
#### PageRank of resources example
```scala
import net.sansa_stack.rdf.spark.io.NTripleReader
import net.sansa_stack.rdf.spark.model.JenaSparkGraphXOps
import java.net.{URI => JavaURI}
import net.sansa_stack.rdf.spark.graph.LoadGraph
import org.apache.spark.graphx.Graph

val input = "hdfs://namenode:8020/data/rdf.nt"
val triplesRDD = NTripleReader.load(spark, JavaURI.create(input))

val graph = LoadGraph(triplesRDD)
val pagerank = graph.pageRank(0.00001).vertices
val report = pagerank.join(graph.vertices)
  .map({ case (k, (r, v)) => (r, v, k) })
  .sortBy(50 - _._1)

val rankedreport = report.map(f => f._2 + "\t" + f._1 )
println("%table resource\t rank\n " + rankedreport.take(50).mkString("\n"))
```
#### RDF Statistic example
```scala
import net.sansa_stack.rdf.spark.io.NTripleReader
import net.sansa_stack.rdf.spark.model.JenaSparkGraphXOps
import org.apache.spark.sql.SparkSession
import java.net.{URI => JavaURI}
import net.sansa_stack.rdf.spark.stats._

val input = "hdfs://namenode:8020/data/rdf.nt"
val triplesRDD = NTripleReader.load(spark, JavaURI.create(input))

val propertyDist = PropertyUsage(triplesRDD, spark).PostProc()
                                .map(f => f._1.getLocalName+ "\t" + f._2)

println("%table Property Distribution\tFrequency\n " + propertyDist.mkString("\n"))
```
