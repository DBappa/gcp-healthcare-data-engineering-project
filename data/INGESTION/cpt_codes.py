from pyspark.sql import SparkSession
from pyspark.sql.functions import input_file_name,when

## Create Spark session
spark = SparkSession.builder.appName("Healthcare Claims Ingestion").getOrCreate()
    
# Configuration Variables    
BUCKET_NAME = "healthcare-bucket-07112025"
CLAIMS_BUCKET_PATH=f"gs://{BUCKET_NAME}/landing/claims/*.csv"
BQ_TABLE="emerald-diagram-470705-d7.bronze_dataset.claims"
TEMP_GCS_BUCKET=f"{BUCKET_NAME}/temp/"


#read from claims source
claims_df=spark.read.csv(CLAIMS_BUCKET_PATH,header=True)

#adding hospital reference 
claims_df= claims_df.withColumn("datasource", 
                                when(input_file_name().contains("hospital2"),"hosb")
                                .when(input_file_name().contains("hospital1"),"hosa").otherwise("None"))
claims_df=claims_df.dropDuplicates()

# Write to Bigquery

(claims_df.write.format("bigquery")
         .option("table",BQ_TABLE)
         .option("temporaryGcsBucket",TEMP_GCS_BUCKET)
         .mode("overwrite")
         .save())

print("Done")