### Access database and table from Spark:
spark-shell

sqlContext.sql("use retail_db")

sqlContext.sql("show tables").collect().foreach(println)

sqlContext.sql("select * from orders")


### Write a file as Sequence file in SPARK:
### Sequence file always takes (Key,Value) pair

val products = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/products")

val productsMap = products.map(rec => (rec.split(",")(0),rec))

val productsMapSeq = productsMap.saveAsSequenceFile("file:///home/shubhaprasadsamal/data/sequencefile/")

Go to home/shubhaprasadsamal/data/sequencefile and try to CAT the files, will see the file contents with some special character.


### Read the sequence file in SPARK:

val productsMapSeqRead = sc.sequenceFile("file:///home/shubhaprasadsamal/data/sequencefile/", classOf[IntWritable], classOf[Text])

val productsMapSeqReadMap = productsMapSeqRead.map(rec => rec._2.toString())

productsMapSeqReadMap.take(10).foreach(println)


### Write into a sequence file without Key:

val products = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/products")

val productsMap = products.map(rec => (NullWritable.get(),rec))

val productsMapSeq = productsMap.saveAsSequenceFile("file:///home/shubhaprasadsamal/data/nullsequencefile/")

### Read the same sequence file without Key: Issue

import org.apache.hadoop.io._

val productsMapSeqRead = sc.sequenceFile("file:///home/shubhaprasadsamal/data/nullsequencefile/", classOf[NullWritable], classOf[Text])

val productsMapSeqReadMap = productsMapSeqRead.map(rec => rec._2.toString())

productsMapSeqReadMap.take(10).foreach(println)


### Write Sequence file using saveAsHadoopFile:

import org.apache.hadoop.io._

import org.apache.hadoop.mapreduce.lib.outPut._

val products = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/products")

val productsMap = products.map(rec =>(new IntWritable(rec.split(",")(0).toInt),new Text(rec)))

produsctsMap.saveAsNewAPIHadoopFile("file:///home/shubhaprasadsamal/data/sequencefile/", classOf[IntWritable], classOf[Text], classOf[sequenceFileOutputFormat[IntWritable,Text]])

val productsMapSeqHadoopFile = productsMap.saveAsNewAPIHadoopFile("file:///home/shubhaprasadsamal/data/SeqHadoopFile/", classOf[IntWritable], classOf[Text], classOf[SequenceFileOutputFormat[IntWritable,Text]])

### Read the file:

import org.apache.hadoop.mapreduce.lib.inPut._

sc.newAPIHadoopFile("file:///home/shubhaprasadsamal/data/sequencefile/", classOf[sequenceFilInputFormat[IntWritable,Text]], classOf[IntWritable], classOf[Text]).map(rec = > rec.toString()).collect.foreach(println)

