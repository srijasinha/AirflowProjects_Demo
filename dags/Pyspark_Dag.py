from pyspark.sql import SparkSession
from pyspark.sql.functions import lit,col
from pyspark.sql.functions import sum, avg, max, min, count
from airflow.sdk import dag,task
from airflow.sdk import dag

@dag(
    dag_id = "PysparkETL"
)
def PysparkBasic():
    @task
    def PysparkExample():
        spark = SparkSession.builder.getOrCreate() #entry point od spark
        data = [
            (1,"Puja","F","Pass",250),
            (2,"Anu","M","Pass",230),
            (3,"Ajay","F","Fail",350),
            (4,"Somya","M","Fail",550),
            (5,"Ram","F","Pass",290)
            ]
        columns = ["id","name","Gender","Grade","Marks"]
        df = spark.createDataFrame(data, columns)
        df.printSchema()

        df.show()
        #2 records only
        df.show(2)

        #select
        df.select("name").show() 

        #Filter 
        df.filter(df.id > 1).show() #where contition
        df.filter(df.name =="Ram").show()
        #And contition
        df.filter((df.Marks >250 )& (df.id >=2)).show()
        #Or condition
        df.filter((df["Marks"] > 80) | (df["Grade"] == "B")).show()

        #Rename a column
        df.withColumnRenamed("Name","FirstName")

        #Rename multiple columns
        df.toDF("emp_id", "emp_name", "emp_gender", "Emp_grade","emp_marks")

        #change datatype of column
        df.withColumn("Marks", col("Marks").cast("double"))

        #Drop a column
        #df = df.drop("Gender")

        #Sort data
        df.orderBy(df["Marks"].desc()).show()

        #Count rows
        df.count()

        #Remove duplictes
        df.dropDuplicates(["id"]).show()

        #sum values
        df.select(sum("Marks").alias("Sum_Marks")).show()
                
        ##Adding column with Null values
        null_column = df.withColumn("Marks_Percentage", lit(None))

    #Add a new column and set default value for each row by Lit
        Grade = df.withColumn("Grade",lit("B"))

        #Add new column and perform calculation
        new_percent_column = df.withColumn("Marks_Percentage",
                            df["Marks"] * 100)

        #Group and aggregate data
        df.groupBy("Gender").agg(
            sum("Marks").alias("total_marks"),
            avg("Marks").alias("average_marks"),
            max("Marks").alias("maximum_marks"),
            min("Marks").alias("minimum_marks"),
            count("*").alias("employee_count")
        ).show()

        
        #Read data from csv
        df = spark.read.csv(
        "/opt/airflow/data/PysparkData.csv",
        header=True,
        inferSchema=True)

        #Write data in csv
        df = df.write \
        .mode("overwrite") \
        .option("header", True) \
        .csv("/opt/airflow/Data")
        
    PysparkExample()


PysparkBasic()