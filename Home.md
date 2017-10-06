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

import org.apache.hadoop.mapreduce.lib.output._

val products = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/products")

val productsMap = products.map(rec =>(new IntWritable(rec.split(",")(0).toInt),new Text(rec)))

productsMap.saveAsNewAPIHadoopFile("file:///home/shubhaprasadsamal/data/SeqHadoopFile/", classOf[IntWritable], classOf[Text], classOf[SequenceFileOutputFormat[IntWritable,Text]])

cd /home/shubhaprasadsamal/data/

cd SeqHadoopFile

cat part-r-00000

### Read the file:

import org.apache.hadoop.mapreduce.lib.input._

val productsMapreadSeqHadoopFile = sc.newAPIHadoopFile("file:///home/shubhaprasadsamal/data/SeqHadoopFile", classOf[SequenceFileInputFormat[IntWritable,Text]], classOf[IntWritable], classOf[Text])

val readFile = productsMapreadSeqHadoopFile.map(rec => rec._1.toString())

readFile.take(5).foreach(println)


### Accumulator:

Use accumulator in order to get global variable executed under spark context as when the task gets executed.

Without using Accumulator:

scala> var acc = 0
scala> val productsMap = products.map(rec => {
     | acc += 1
     | (rec.split(",")(0).toInt,rec)
     | })

scala> acc
res0: Int = 0


### With using Accumulator but not executing the Task:


val Acc = sc.accumulator(0,"Products Map Count")

val productsMap = products.map(rec =>{

     | Acc+=1

     | (rec.split(",")(0).toInt,rec)

     | })


Acc
res3: org.apache.spark.Accumulator[Int] = 0

### With using Accumulator and executing the Task:


val Acc = sc.accumulator(0,"Products Map Count")

val productsMap = products.map(rec =>{

     | Acc+=1

     | (rec.split(",")(0).toInt,rec)

     | }).take(10).foreach(println)             ---- take()/collect() will execute the task


Acc
res3: org.apache.spark.Accumulator[Int] = 10