# Athena scanner via JDBC

### Why the need to create an Athena Scanner

the generic JDBC scanner uses standard JDBC calls to get lists of:-
  * Catalogs (database)
  * Schemas (in athena terms database & schema is the same thing)
  * Tables
  * Columns
  
the problem with the athena jdbc implementation is that the GetDatabaseMetadata.getTables() call returns nothing. so the generic JDBC scanner will not import anything.

in Athena - the way to get a list of tables is to use the following:-

`show tables in <database>;`

this scanner will use standard JDBC calls for db/schema/columns - but also use the show tables in <database> and show views in <database>
to extract the metadata  for an Each athena database.


## Disclaimer

* because this is a 'custom' scanner - no profiling will be possible
* exhaustive tests against all types of athena structures have not been completed - errors may be raised during the scan (once found, these can be fixed)
* the sql of views is parsed to create lineage from the tables / views and columns they select from (see "Lineage for views"); statements the parser cannot handle are reported in the console and the view is imported without lineage
* complex types (arrays/structs) are un-tested - they should be imported but not flattened
* lineage to the S3 files the tables are based on is created (`lineage.csv`, resolved by connection assignment - see "External lineage to the S3 files"); tables based on XML / JSON files are linked at the table level only (no column lineage for their nested fields), and the lineage is only as good as the table definition (e.g. a table that mixes regular and partitioned files in one folder may link at the folder level)


# EDC configuration

Note:  no new model needs to be created - the standard relational model will be used

Create a custom resource type
-----------------------------

* In the Catalog Admin UI, go to Manage > Custom Resource Types
* On the left panel, click on the + sign
* Enter "Athena" as Name, select `com.infa.ldm.relational` as the model 
* select `com.infa.ldm.relational.Database` and `com.infa.ldm.relational.Schema` as Connection Types
* in the Connection properties section, set the setting named **ETL Resource** to **Yes** - needed for the lineage created by the scanner: the external lineage to the S3 files (`lineage.csv`, tables / columns linked to the files they are based on) is resolved through the ETL resource connection assignment.


Install and Run the Athena Scanner
----------------------------------

* download `edcAthena_Scanner_v<n_n>.zip` from the TSFTP folder `/updates/Catalog_Solutions/Custom_Scanner` (the zip is not stored on GitHub) and unzip contents
* download the Amazon Athena JDBC driver and copy it to the `lib` folder - the driver is not part of the scanner zip, so you can update it at any time
  * use the single jar that includes its dependencies: `athena-jdbc-<version>-with-dependencies.jar` (tested with 4.0.0), from the Athena JDBC driver download in the AWS documentation (the `-with-dependencies` jar is not on Maven Central)
  * keep only one Athena driver jar in `lib` - when updating, remove the old one first
  * the "lean jar and separate dependencies" download works too, but means copying about 110 jars to `lib` (and their file names do not show the versions) - the single jar is easier to update
  * older drivers bundle outdated libraries (e.g. AthenaJDBC42_2.0.6.jar contains log4j 1.2.17 and jackson 2.9.5) - not recommended
* edit athena.properties - configuring 
    * jdbc.driver.class
    * jdbc.url
    * the AWS credentials - by default the standard AWS environment variables or credentials file are used, see "AWS credentials" below
    * (optional) user (aws access key) and pwd (aws secret key) instead - leave pwd empty to be prompted

### AWS credentials

the sample `athena.properties` uses `CredentialsProvider=DefaultChain` in `jdbc.url`: the scanner (via the driver) then looks for the credentials in the standard AWS places, the same as the AWS CLI and SDKs - nothing is typed or stored in the properties file:

* environment variables: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for temporary credentials, `AWS_SESSION_TOKEN`
* or the shared credentials file `%USERPROFILE%\.aws\credentials` (windows) / `~/.aws/credentials` - the `[default]` profile, or the profile named in `AWS_PROFILE` (`AWS_SHARED_CREDENTIALS_FILE` points to a file in another location)
* or an IAM role, when the scanner runs in AWS

to use one named profile of the credentials file instead: `CredentialsProvider=ProfileCredentials;ProfileName=<profile>`

to use an access key directly: remove `CredentialsProvider` from `jdbc.url` and set `user` (access key id) and `pwd` (secret access key, empty = prompt). for temporary credentials add `;SessionToken=<token>` to the url (masked in the output)

example (windows):

```
set AWS_ACCESS_KEY_ID=AKIA...
set AWS_SECRET_ACCESS_KEY=...
set AWS_SESSION_TOKEN=...
athena.cmd
```

example (linux):

```
export AWS_ACCESS_KEY_ID=AKIA...
export AWS_SECRET_ACCESS_KEY=...
export AWS_SESSION_TOKEN=...
./athena.sh
```

To run the scanner

on linux
* `./athena.sh`  optionally pass the name of the .properties file to control the scanner default athena.properties
  - the scanner creates `athena_edc_custom.zip` (the 7 csv files below)

on windows
* `athena.cmd`  optionally pass the name of the .properties file (default athena.properties)
  - the scanner creates `athena_edc_custom.zip` (the 7 csv files below)
* or directly: `java -cp "athenaScan.jar;lib/*" com.informatica.edc.custom.AthenaScanner <athena.properties>`

CSV output files, for import into EDC:
(same file names as the denodo and jdbc scanners)
* objects-catalogAndSchemas.csv - 1 row per database/schema
* objects-tables.csv            - table metadata - for tables the s3 "location" and the DDL (or the DESCRIBE FORMATTED details if SHOW CREATE TABLE is not available)
* objects-views.csv             - view metadata, including the view sql
* objects-columns.csv           - 1 row per table column, with datatype/length/position
* objects-viewColumns.csv       - 1 row per view column
* links.csv                     - parent-child relationships between objects
* lineage.csv                   - external lineage from the s3 files / folders to the athena tables and columns (see below)

#### External lineage to the S3 files

each table with an S3 location (`s3://<bucket>/<path>`) is linked to the file / folder it is based on, using the same lineage.csv layout as the denodo scanner:
* the connection is `s3.<bucket>` (`s3://` is replaced by `s3.`) - create a connection with that name and assign it to the S3 resource that scanned the bucket
* the object is the path after the bucket, e.g. `files/structured/data.csv`; the table is linked at table level and each column at `<path>/<column>`
* partition columns are not linked (they are folder names, not columns in the files)
* xml and json tables (a `.xml` / `.json` location, or tables where SHOW CREATE TABLE fails) are linked at table level only for now - in EDC the files have nested field objects
* `s3.folder.separator` in the properties file changes the character between the folders (default `/`)


Create a resource to load the metadata
--------------------------------------

* In the Catalog Admin UI, go to New > Resource
* Enter name and select resource Type as "Athena"
* Upload the zip file where prompted
* Click on next, then Save and Run.

### Catalogs

only the default catalog (`AwsDataCatalog`, the Glue data catalog) is scanned. If the account has other catalogs (for example federated data sources), the console shows `WARNING: catalog <name> skipped` - Athena runs the commands used by this scanner (`show databases`, `show tables`, `show create table` ..) for the default catalog only.

### Throttling and expired credentials

a scan of an account with thousands of tables makes many calls and can take longer than the lifetime of temporary (SSO) credentials:

* when Athena throttles a call (`Rate exceeded`) the scanner waits - 1, 2, 4 .. up to 30 seconds - and tries again, up to 8 times; the console shows `throttled by athena`
* when the credentials have expired the scanner reconnects once (the credentials are read again, so credentials refreshed in the meantime are used) and carries on
* if they are still expired the scan **stops with exit code 1** - the output files are incomplete and no zip is created - instead of writing tables without columns
* `credentials.expired.wait.minutes=<n>` (properties file, default 0): wait up to n minutes for refreshed credentials, trying again every 30 seconds - refresh the profile in the credentials file while the scanner waits and the scan continues
* the end of the console output shows the number of throttling retries and reconnects

### Speed

* the tables, views and all of their columns of a schema are read with one jdbc call each (`getTables`, `getColumns`) instead of one `getColumns` call (about 2 seconds) per table
* the `SHOW CREATE TABLE` / `SHOW CREATE VIEW` commands (and the `DESCRIBE FORMATTED` fallback) run in parallel: `parallel.queries=<n>` (properties file, 1 - 16, default 4); the output is still written in order

### Lineage for views

the sql of each view (`SHOW CREATE VIEW`) is parsed with [sql-select-parsing](https://github.com/darren-wrigley/sql-select-parsing) (JSqlParser 5.4) once all the schemas of the catalog are scanned.
the lineage is written to `links.csv`: `core.DataSetDataFlow` from each table / view the view selects from to the view, and `core.DirectionalDataFlow` from the source columns to the view columns
(expressions: all the columns used by the expression are linked; `select *` and unqualified columns in joins are resolved with the columns of the scanned tables).

* names without a schema belong to the schema of the view; names with a schema but no catalog use the catalog being scanned
* links are only written between objects that were scanned - sources in schemas excluded by the filters (or in other catalogs) are listed in the console, with no link
* views that cannot be parsed (the console shows the parser message) are imported without lineage; the scan does not fail
* set `parse.view.sql=false` in the properties file to turn it off
* the console shows a summary: `view lineage: n views parsed, n without lineage, n table links, n column links, n column sources not linked`

### Sample output
-----------------

note: the sample below is from an earlier version (with the v2 driver and log4j) - the driver and url lines differ with driver 4.x.
the 4.x driver prints a few `SLF4J(W): No SLF4J providers were found` lines when it starts - they can be ignored

```
AthenaScanner: athena.properties currentTimeMillis=1544461478757
AthenaScanner 0.1 initializing properties from: athena.properties
password set to <prompt> for user *************** - waiting for user input...
User password:
   jdbc driver=com.simba.athena.jdbc.Driver
      jdbc url=jdbc:awsathena://AwsRegion=us-west-2;S3OutputLocation=s3://aws-athena-query-results-<account-id>-us-west-2
          user=####################
           pwd=****************************************
Include/Exclude settings
        schemas include filters=none - all (not excluded) will be extracted
        schemas exclude filters=none - all will be excluded
        tables include  filters=none - all tables be extracted (in not excluded)
        tables exclude  filters=none - no tables will be excluded (except for table.include.filter settings)
Initializing output files
Initializing jdbc driver class: com.simba.athena.jdbc.Driver
establishing connection to: jdbc:awsathena://AwsRegion=us-west-2;S3OutputLocation=s3://aws-athena-query-results-<account-id>-us-west-2
log4j:WARN No appenders could be found for logger (com.simba.athena.amazonaws.AmazonWebServiceClient).
log4j:WARN Please initialize the log4j system properly.
log4j:WARN See http://logging.apache.org/log4j/1.2/faq.html#noconfig for more info.
Connected!
getting database metadata object (con.getMetaData())
getting catalogs:  DatabaseMetaData.getCatalogs()
catalog: AwsDataCatalog
        creating database: AwsDataCatalog
        getting schemas - using 'show databases' command
        schema=athena_db
                object: athena_db included:true
                getting view list using: 'show views in athena_db' command
                views found: [order_view]
                getting table list using: 'show tables in athena_db' command
                customer_export
                object: customer_export included:true
                        columns extracted: 10
                order_view
                object: order_view included:true
                        order_view is a view
                        columns extracted: 2
                pos_orders
                object: pos_orders included:true
                        columns extracted: 25
finished tables
        schema=default
                object: default included:true
                getting view list using: 'show views in default' command
                views found: []
                getting table list using: 'show tables in default' command
finished tables
        schema=sampledb
                object: sampledb included:true
                getting view list using: 'show views in sampledb' command
                views found: []
                getting table list using: 'show tables in sampledb' command
                elb_logs
                object: elb_logs included:true
                        columns extracted: 19
finished tables
finished schemas
closing...
closing output files
Finished

```


## Version history

- v0_6 (2026-12)
  - the csv files no longer contain the uuid column (`core.dataSetUuid`) - EDC creates it
  - faster scans: tables, views and columns are read per schema (not per table) and the create statements run in parallel (`parallel.queries`, default 4)
  - names with special characters (e.g. a database named `#$pecialdb`) work: database and table names are quoted in the athena commands; a schema that cannot be read is skipped with a warning instead of stopping the scan
  - throttled calls (`Rate exceeded`) are retried with a growing wait; expired credentials: reconnect once, then stop the scan with exit code 1 (no more silently writing tables without columns); optional `credentials.expired.wait.minutes`
  - lineage for views: the view sql is parsed (sql-select-parsing, JSqlParser 5.4) and the tables and columns it selects from are linked to the view and its columns (`links.csv`), `parse.view.sql=false` turns it off
  - the view parser reads the Trino types `CAST(x AS ROW(..) / array(..) / map(..))`; names with dots (a schema `opensource.adobe`, a column `abc.`) are linked correctly
  - needs java 11 or newer (JSqlParser 5.4); the zip contains `sqlparsing-0.1.1-SNAPSHOT.jar` and `jsqlparser-5.4.jar` in `lib`
- v0_5 (2026-12)
  - external lineage to the S3 files / folders the tables are based on: `lineage.csv`, connection `s3.<bucket>`
  - the output files use the same names as the denodo and jdbc scanners (`objects-*.csv`); views and view columns are in their own files
  - the scanner creates `athena_edc_custom.zip` itself (like the denodo scanner) - `athena.sh` / `athena.cmd` no longer need `zip` / PowerShell
- v0_4 (2026-12)
  - supports the Amazon Athena JDBC driver 4.0.0 (`com.amazon.athena.jdbc.AthenaDriver`, tested with `athena-jdbc-4.0.0-with-dependencies.jar`). It accepts the new `jdbc:athena://Region=..;OutputLocation=..` url and the v2 `jdbc:awsathena://AwsRegion=..;S3OutputLocation=..` url
  - the zip no longer contains a jdbc driver or `log4j.jar` 1.2.17 (the old AthenaJDBC42 2.0.6 driver and log4j contained outdated libraries with known vulnerabilities; the scanner itself does not use log4j) - copy a current Athena JDBC driver to the `lib` folder, so it can be updated at any time without a new scanner zip
  - opencsv 3.10 to 5.12.0
  - the standard AWS credentials can be used: `CredentialsProvider=DefaultChain` in `jdbc.url` (environment variables `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`, or the credentials file) - no prompt, user / pwd not used
  - `athena.cmd` to start the scanner on windows
  - tables where `SHOW CREATE TABLE` fails (for example tables created by a Glue crawler for XML files: they have no serde / input format, `SerDe Library: null`, and Athena fails with a NullPointerException): one `WARNING` line instead of a stack trace, and the S3 location and the table details (table type, table parameters such as `classification` and `recordCount`, storage info) are taken from `DESCRIBE FORMATTED`. the columns are extracted as before. the end of the scan reports how many tables this applied to
  - a fatal error (for example the connection fails) ends the scanner with exit code 1, so `athena.sh` / `athena.cmd` (and schedulers) see the failure and do not create the zip
  - the results of the `show databases / tables / views / create table / create view` commands are read by column position - with driver 4.x their one column is labelled `_col0` (the old driver used `database_name`, `tab_name` ..), so the scan found no databases
  - secret values in the jdbc url (e.g. `SessionToken=..`, `SecretAccessKey=..`, `Password=..`) are masked in the console output
  - if the jdbc driver is missing, a message explains where to copy it and the scanner stops with exit code 1
  - the zip is published in the TSFTP folder, not stored on GitHub

## Build the zip from source

```
javac --release 11 -cp "lib/*" -d bin src/com/informatica/edc/custom/*.java
jar cf athenaScan.jar -C bin .
zip -r edcAthena_Scanner_v0_6.zip athenaScan.jar athena.sh athena.cmd athena.properties Readme.md lib
```

the `lib` folder in the zip contains sqlparsing 0.1.1 and jsqlparser 5.4 (from the sql-select-parsing project: `mvn package`, jar in `target`), opencsv 5.12.0 with its dependencies (commons-lang3, commons-text, commons-beanutils, commons-collections, commons-collections4, commons-logging) and no jdbc driver - the scanner loads the driver by its class name, so it is not needed to compile. users add the driver (see above)
