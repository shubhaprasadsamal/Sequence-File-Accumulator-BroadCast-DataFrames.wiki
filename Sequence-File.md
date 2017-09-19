### How to connect database from Spark shell to view the table structure

sqlContext.sql("use retail_db")
sqlContext.sql("show tables")
sqlContext.sql("select * from categories")


### Write to a Sequence file:

val baseDir = ("file:///home/shubhaprasadsamal/data")

val products = sc.textFile(baseDir+"/retail_db/products")

val productsMap = products.map(rec => (rec.split(",")(0),rec)).saveAsSequenceFile("/user/shubhaprasadsamal/SequenceFile/")


*** Go to hadoop file system to view the file and can see the meta data:

hadoop fs -cat /user/shubhaprasadsamal/SequenceFile/part-00000

hadoop fs -tail /user/shubhaprasadsamal/SequenceFile/part-00000


### Read the Sequence File:

val sequenceRead = sc.sequenceFile("/user/shubhaprasadsamal/SequenceFile/",Classof[IntWritable],Classof[Text])
