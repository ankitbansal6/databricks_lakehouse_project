# databricks_lakehouse_project
databricks_lakehouse_project


# steps for project execution

1 - create Azure sql server and database to store offline data
2 - upload offline csv files to blob storage
3 - use data factory copy task to create 3 tables from the csv file  : salesdb.offline_products, salesdb.offline_customers, salesdb.offline_orders
