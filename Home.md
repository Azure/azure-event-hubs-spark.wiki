# Azure EventHubs + Apache Spark Roadmap
Here are the planned changes for 2017Q4 and 2018Q1. 

### Planned changes
- Support Spark 2.2
- Support Databricks
- Support Spark Core (in addition to Spark Streaming and Structured Streaming)
- Re-write documentation (and have 100% documentation coverage). We'll have _at least_ the following pages:
    - Configuring the library
    - Using the library with Spark Streaming
    - Using the library with Structured Streaming
    - Using the library with Spark Core
    - Setting up a local environment to run Spark applications
    - Options available to run your Spark job at scale 
- Re-write examples
- Remove the need for EventHubs-specific progress tracking directory 
- Allow users to disable progress tracking and manage offsets themselves. 
- Per partition configuration for starting offsets, starting enqueue times, and max rates.
- Allow users to start stream from START_OF_STREAM and END_OF_STREAM.
- Per stream configuration of receiver timeout, operation timeout
- Repo/Artifiact naming changes:
    - The repo name will change to azure-eventhubs-spark
    - Artifact IDs will change to azure-eventhubs-spark_2.11 and azure-eventhubs-databricks_2.11
- Support URIs in addition to namespace names in order to support non-public clouds running EventHubs. 
- Add support for writing RDDs back to any other EventHubs instance. 
- Look into back pressure support 
- Pool EventHubs Receivers to avoid excessive receiver opens/closes

In addition to these changes, it seems a lot of the traffic comes from Azure Docs (https://docs.microsoft.com/en-us/azure/), however much of that documentation links to out of date repos and has old information. This needs attention after the above changes are handled. 

If there is anything you'd like to see added to this list, please open an issue. 👍 