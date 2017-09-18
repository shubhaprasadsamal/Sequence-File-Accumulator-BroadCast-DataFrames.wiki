### How to connect database from Spark shell to view the table structure

sqlContext.sql("use retail_db")
sqlContext.sql("show tables")
sqlContext.sql("select * from categories")


### Write to a Sequence file:

val baseDir = ("/home/shubhaprasadsamal/data")

val products = sc.textFile(baseDir+"/retail_db/products")

val productsMap = products.map(rec => rec.split(",")