/**
 * 
 */
package com.informatica.edc.custom;

import java.io.Console;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.List;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import java.util.Properties;

import javax.swing.JOptionPane;
import javax.swing.JPasswordField;

import com.opencsv.CSVWriter;


/**
 * @author dwrigley
 *
 */
public class AthenaScanner {

    public static final String version="0.6";
    
    private String jdbcDriver="";
    private String jdbcUrl="";
    // true when the jdbc url names an AWS CredentialsProvider (e.g. CredentialsProvider=DefaultChain): the keys then come from
    // the standard aws places (environment variables / credentials file) - user / pwd are not used and there is no prompt
    private boolean useCredentialsProvider = false;
    // tables where SHOW CREATE TABLE failed, and how many of those could use DESCRIBE FORMATTED instead
    private int createTableFailed = 0;
    private int createTableFromDescribe = 0;
    private String userId="";
    private String passwd="";
    private ArrayList<String> schemaIncludeFilters = new ArrayList<String>();
    private ArrayList<String> schemaExcludeFilters = new ArrayList<String>();
    private ArrayList<String> tableIncludeFilters = new ArrayList<String>();
    private ArrayList<String> tableExcludeFilters = new ArrayList<String>();
    
    // same file names as the denodo / jdbc scanners
    private String otherObjectCsvName="objects-catalogAndSchemas.csv";
    private String tabCsvName="objects-tables.csv";
    private String viewCsvName="objects-views.csv";
    private String columnCsvName="objects-columns.csv";
    private String viewColumnCsvName="objects-viewColumns.csv";
    private String linksCsvName="links.csv";
	private CSVWriter otherObjWriter = null; 
	private CSVWriter tableWriter = null; 
	private CSVWriter viewWriter = null; 
	private CSVWriter viewColumnWriter = null; 
	private CSVWriter columnWriter = null; 
	private CSVWriter linksWriter = null; 
	// external lineage (s3 file/folder -> athena table), same layout as the denodo scanner
	private String lineageCsvName="lineage.csv";
	private String zipName="athena_edc_custom.zip";
	private CSVWriter lineageWriter = null;
	private int lineageTables = 0;
	private int lineageColumns = 0;
	// the s3 source of the table being processed (null = no lineage): [connection, object key]
	private String[] currentS3 = null;
	private Set<String> currentPartitionCols = new HashSet<String>();
	// true for xml / json tables (nested elements): only the table is linked, not the columns (not supported yet)
	private boolean currentTableLevelOnly = false;
	// the object id in the s3 scan is <resource>://<bucket>/<folders>/<file>: the connection is the bucket and the key is the path after it, folders joined with "/".
	// configurable (s3.folder.separator) in case the connection assignment needs another character between the folders
	private String s3FolderSeparator = "/";
	// lineage for views: the view sql is parsed (sql-select-parsing) - property parse.view.sql=false turns it off
	private boolean parseViewSql = true;
	// objects / columns / view sql of the catalog being scanned, resolved to lineage links after all its schemas were scanned
	private AthenaViewLineage viewLineage = null;


	private String dbType="com.infa.ldm.relational.Database";
	private String schType="com.infa.ldm.relational.Schema";
	private String tabType="com.infa.ldm.relational.Table";
	private String colType="com.infa.ldm.relational.Column";
	private String vewType="com.infa.ldm.relational.View";
	private String vewColType="com.infa.ldm.relational.ViewColumn";

    
    /**
     * constructor for scanner initializaiton
     * @param propertyFile - controls how to connect and what to extract
     */
    AthenaScanner(String propertyFile) {
        System.out.println(this.getClass().getSimpleName() + " " + version +  " initializing properties from: " + propertyFile);
		try {			
			File file = new File(propertyFile);
			FileInputStream fileInput = new FileInputStream(file);
			Properties prop;
			prop = new Properties();
			prop.load(fileInput);
			fileInput.close();
			
			jdbcDriver = prop.getProperty("jdbc.driver.class");
			String sepProp = prop.getProperty("s3.folder.separator");
			if (sepProp != null && sepProp.length() > 0) {
				s3FolderSeparator = sepProp;
			}
			String waitProp = prop.getProperty("credentials.expired.wait.minutes");
			if (waitProp != null && waitProp.trim().length() > 0) {
				try {
					credentialsWaitMinutes = Math.max(0, Integer.parseInt(waitProp.trim()));
				} catch (NumberFormatException nfe) {
					System.out.println("WARNING: credentials.expired.wait.minutes is not a number - ignored");
				}
			}
			String parallelProp = prop.getProperty("parallel.queries");
			if (parallelProp != null && parallelProp.trim().length() > 0) {
				try {
					parallelQueries = Math.min(16, Math.max(1, Integer.parseInt(parallelProp.trim())));
				} catch (NumberFormatException nfe) {
					System.out.println("WARNING: parallel.queries is not a number - ignored");
				}
			}
			String parseProp = prop.getProperty("parse.view.sql");
			if (parseProp != null && parseProp.trim().equalsIgnoreCase("false")) {
				parseViewSql = false;
			}
			jdbcUrl =  prop.getProperty("jdbc.url");
			userId =  prop.getProperty("user");
			passwd = prop.getProperty("pwd");			
			useCredentialsProvider = usesCredentialsProvider(jdbcUrl);
			if (useCredentialsProvider) {
				if ((userId != null && userId.length() > 0) || (passwd != null && passwd.length() > 0)) {
					System.out.println("note: jdbc.url has a CredentialsProvider - user and pwd in the properties file are not used");
				}
				userId = "";
				passwd = "";
			} else if (passwd==null || passwd.equals("<prompt>") || passwd.equals("")) {
				System.out.println("password set to <prompt> for user " + userId  + " - waiting for user input...");
				passwd = getPassword();
//				System.out.println("pwd chars entered (debug):  " + passwd.length());
			}
			
			System.out.println("   jdbc driver=" + jdbcDriver);
			System.out.println("      jdbc url=" + maskUrl(jdbcUrl));
			if (useCredentialsProvider) {
				System.out.println("   credentials=from the CredentialsProvider in jdbc.url (standard aws environment variables / credentials file)");
			} else {
				System.out.println("          user=" + userId);
				System.out.println("           pwd=" + (passwd.isEmpty() ? "(empty)" : "********"));
			}
			
			
			System.out.println("Include/Exclude settings");
			
			String filterText = prop.getProperty("schema.include.filter");
			if (filterText != null && filterText.length()>0) {
				schemaIncludeFilters = new ArrayList<String>(Arrays.asList(filterText.split(";"))); 
			}
		
			if (schemaIncludeFilters.size()==0) {
				System.out.println("\tschemas include filters=none - all (not excluded) will be extracted");			
			} else {
				System.out.println("\tschemas to include=" + schemaIncludeFilters.toString());
			}

			filterText = prop.getProperty("schema.exclude.filter");
			if (filterText != null && filterText.length()>0) {
				schemaExcludeFilters = new ArrayList<String>(Arrays.asList(filterText.split(";"))); 
			}
			if (schemaExcludeFilters.size()==0) {
				System.out.println("\tschemas exclude filters=none - all will be excluded");			
			} else {
				System.out.println("\tschemas to exclude=" + schemaExcludeFilters.toString());
			}

			filterText = prop.getProperty("table.include.filter");
			if (filterText != null && filterText.length()>0) {
				tableIncludeFilters = new ArrayList<String>(Arrays.asList(filterText.split(";"))); 
			}
			if (tableIncludeFilters.size()==0) {
				System.out.println("\ttables include  filters=none - all tables be extracted (in not excluded)");			
			} else {
				System.out.println("\ttables to include=" + tableIncludeFilters.toString());
			}

			
			filterText = prop.getProperty("table.exclude.filter");
			if (filterText != null && filterText.length()>0) {
				tableExcludeFilters = new ArrayList<String>(Arrays.asList(filterText.split(";"))); 
			}
			if (tableExcludeFilters.size()==0) {
				System.out.println("\ttables exclude  filters=none - no tables will be excluded (except for table.include.filter settings)");			
			} else {
				System.out.println("\ttables to exclude=" + tableExcludeFilters.toString());
			}

			
	     } catch(Exception e) {
	     	System.out.println("error reading properties file: " + propertyFile);
	     	e.printStackTrace();
	     }

    }  // end constructor
    
    /**
     * run the scanner
     */
    protected void run() {
    	
		try {  
			
			System.out.println("Initializing output files");
			this.initFiles();
			
			System.out.println("Initializing jdbc driver class: " + jdbcDriver);
			Class.forName(jdbcDriver);  
			
			System.out.println("establishing connection to: " + maskUrl(jdbcUrl));
			connect();
			System.out.println("Connected!");

			System.out.println("getting database metadata object (con.getMetaData())");
			
			String catalog="";
			// get the catalogs - if any...


		    String schemaName="";
		    String tableName="";
		    
			System.out.println("getting catalogs:  DatabaseMetaData.getCatalogs()");
			List<String> catalogList = new ArrayList<String>();
			try (ResultSet catalogs = dbMetaData.getCatalogs()) {
				while (catalogs.next()) {
					catalogList.add(catalogs.getString(1));  //"TABLE_CATALOG"
				}
			}
		    for (String catalogFromList : catalogList) {
		        catalog = catalogFromList;
		        System.out.println("catalog: "+catalog);
		        if (!DEFAULT_CATALOG.equalsIgnoreCase(catalog)) {
		        	// the commands used here (show databases / tables, show create table ..) only work for the default catalog: with 2 or more
		        	// catalogs athena reports "Unsupported ddl with 2 catalogs". without this check the schemas of the default catalog were
		        	// created again under the other catalog
		        	System.out.println("\tWARNING: catalog " + catalog + " skipped - only the default catalog " + DEFAULT_CATALOG + " is scanned (other catalogs, e.g. federated, are not supported yet)");
		        	continue;
		        }
		        createDatabase(catalog);
		        viewLineage = new AthenaViewLineage(catalog);

		        ResultSet schemas=null;
		        boolean option1=true;
		        try {
			        System.out.println("\tgetting schemas - using 'show databases' command");
				    schemas = query("show databases");
		        } catch (Exception ex) {
				    option1=false;
		        	System.out.println("Error getting list of databases using: show databases; " + ex.getMessage());
		        }
		        
		        if (schemas==null) {
			        try {
				        System.out.println("\tgetting schemas - jdbc DatabaseMetaData.getSchemas()");
					    schemas = dbMetaData.getSchemas();
			        } catch (Exception ex) {
			        	System.out.println("Error getting list of databases using: getSchemas. " + ex.getMessage());
			        }
		        	
		        }
		    
		        // if there are still no schemas - exit... there are some serious problems
		        if (schemas==null) {
		        	return;
		        }
		        
		        // schemas will have 0 or more records - but not be null
			    			    // read all the schema names now - a result set from before a reconnect (expired credentials) cannot be read any more
			    List<String> schemaList = new ArrayList<String>();
			    while (schemas.next()) {
			    	schemaList.add(option1 ? schemas.getString(1) : schemas.getString("TABLE_SCHEM")); // show databases: 1 column (label depends on the driver)
			    }
			    schemas.close();
			    for (String schemaFromList : schemaList) {
			    	schemaName = schemaFromList;
			    	System.out.println("\tschema=" + schemaName);
			    	
			    	if (isObjectIncluded(schemaName, schemaIncludeFilters, schemaExcludeFilters)) {
//			    		System.out.println("\tschema: " + schemaName + " skipped - does not match any filter expressions");
//			    	} else { 
			    		// good to go for this schema
				    	createSchema(catalog, schemaName);
				    	
					// the tables and views of the schema, and all their columns, come from one jdbc call each (getTables / getColumns for
					// the whole schema): getColumns for each table took about 1.7 seconds per table
					System.out.println("\t\tgetting the tables and views using jdbc DatabaseMetaData.getTables()");
					Map<String, String> objectTypes = new LinkedHashMap<String, String>();   // name -> TABLE / VIEW
					try {
						objectTypes = schemaObjects(catalog, schemaName);
					} catch (Exception ex) {
						System.out.println("\t\tWARNING: getTables for " + schemaName + " failed: " + shortMessage(ex));
					}
					Set<String> views = new HashSet<String>();
					List<String> tableList = new ArrayList<String>();
					Map<String, List<String[]>> bulkColumns = null;   // table -> columns {name, type, size, position}; null = read them table by table
					if (!objectTypes.isEmpty()) {
						for (Map.Entry<String, String> entry : objectTypes.entrySet()) {
							tableList.add(entry.getKey());
							if ("VIEW".equalsIgnoreCase(entry.getValue())) {
								views.add(entry.getKey());
							}
						}
						try {
							bulkColumns = schemaColumns(catalog, schemaName);
							if (bulkColumns.isEmpty()) {
								bulkColumns = null;   // nothing for the whole schema - do not trust it, ask table by table
							}
						} catch (Exception ex) {
							System.out.println("\t\tWARNING: getColumns for " + schemaName + " failed - the columns are read table by table: " + shortMessage(ex));
						}
					} else {
						// drivers where getTables returns nothing (the old v2 driver): show views / show tables
						legacyObjects(schemaName, views, tableList);
					}
					System.out.println("\t\tviews found: " + views.toString());
					System.out.println("\t\ttables and views: " + tableList.size() + (bulkColumns == null ? "" : ", with columns: " + bulkColumns.size()));

					// 1. the tables / views to process (filters)
					List<String> toProcess = new ArrayList<String>();
					for (String tableFromList : tableList) {
						tableName = tableFromList;
						System.out.println("\t\t" + tableName);
						if (! isObjectIncluded(tableName, tableIncludeFilters, tableExcludeFilters)) {
							System.out.println("table not processed:  " + tableName);
						} else {
							toProcess.add(tableName);
						}
					}

					// 2. SHOW CREATE TABLE / VIEW (and DESCRIBE FORMATTED when that fails) - several at the same time (parallel.queries)
					Map<String, Future<TableDetails>> pending = prefetchDetails(schemaName, toProcess, views);

					// 3. write the objects - in the order of the table list, one at a time
					for (String tableFromList : toProcess) {
						tableName = tableFromList;
						boolean isTable = !views.contains(tableName);
						TableDetails tableDetails = awaitDetails(pending.get(tableName));
						for (String line : tableDetails.log) {
							System.out.println(line);
						}
						if (tableDetails.ddlFailed) {
							createTableFailed++;
						}
						if (tableDetails.fromDescribe) {
							createTableFromDescribe++;
						}
						StringBuffer viewBuf = new StringBuffer(tableDetails.ddl);
						String s3Location = tableDetails.location;

						if (isTable) {
							currentS3 = s3Source(s3Location, s3FolderSeparator);
							currentPartitionCols = partitionColumns(viewBuf.toString());
							currentTableLevelOnly = tableLevelOnly(currentS3, viewBuf.toString());
							createTable(catalog, schemaName, tableName, "TABLE", viewBuf.toString(), s3Location);
						} else {
							currentS3 = null;
							createTable(catalog, schemaName, tableName, "VIEW", viewBuf.toString(), "");
						}

						int colCount = 0;
						try {
							List<String[]> columnRows = bulkColumns != null ? bulkColumns.get(tableName) : tableColumns(catalog, schemaName, tableName);
							if (columnRows != null) {
								for (String[] column : columnRows) {   // {name, type, size, position}
									colCount++;
									createColumn(catalog, schemaName, tableName, isTable ? "TABLE" : "VIEW", column[0], column[1], column[2], column[3]);
								}
							}
						} catch (Exception ex) {
							System.out.println("error extracting column metadata...");
							ex.printStackTrace();
						}
						System.out.println("\t\t\tcolumns extracted: " + colCount);
					}  // end for each table
					System.out.println("finished tables");
					flushOutputs();   // so the files can be inspected if a later schema fails
					    
			    	} // end of schema filter
	
			    }  // end loop for each schema
			    System.out.println("finished schemas");
			    writeViewLineage();
		    System.out.println("external lineage to s3: " + lineageTables + " tables, " + lineageColumns + " columns (" + lineageCsvName + ")");
		    if (createTableFailed > 0) {
		    	System.out.println("tables where SHOW CREATE TABLE failed: " + createTableFailed + " (location and details taken from DESCRIBE FORMATTED for " + createTableFromDescribe + ") - their columns are extracted as usual");
		    }

		    }  // end loop for each catalog (usually only 1)		    

		    System.out.println("athena calls retried because of throttling: " + throttleRetries + ", reconnects (expired credentials): " + reconnects);
		    System.out.println("closing athena jdbc connection...");
		    con.close();  
		} catch(ClassNotFoundException cne) {
				System.out.println("ERROR: the jdbc driver class " + jdbcDriver + " was not found (" + cne.getClass().getName() + ")");
				System.out.println("\tcopy the Amazon Athena JDBC driver (athena-jdbc-<version>-with-dependencies.jar) to the lib folder - see Readme.md");
				System.out.println("\tand check jdbc.driver.class in the properties file (for driver 4.x: com.amazon.athena.jdbc.AthenaDriver)");
				System.exit(1);
		} catch(Exception e) { 
			 	System.out.println(e);
				e.printStackTrace();
				if (AthenaRetry.isExpiredCredentials(e)) {
					System.out.println("the AWS credentials are expired - refresh them (profile / environment variables) and run the scan again");
				}
				System.out.println("the scan failed - exiting with exit code 1");
				System.exit(1);
		}  
    	
    }

	private boolean isObjectIncluded(String objectName, List<String> includedRegexes, List<String> excludedRegexes) {
//		System.out.println("checking to exclude" + objectName);
		boolean processSchema = true;  // assume true - until we find out otherwise
		
		// first check if the schema should be excluded (this over-rides the include list)
		if (excludedRegexes.size() > 0) {
			for (String filter: excludedRegexes) {
				if (objectName.matches(filter)) {
					System.out.println("\t\tobject: " + objectName + " is excluded");
					processSchema = false;
					return false;
				}							
			}
		}
		
		// assuming it is not specifically excluded - see if it is in the include list
		if (includedRegexes.size()>0) {
			// assume false until we know it is true (e.g. filtered in)
			processSchema = false;  // only process the ones that match (since a filter has been added
			for (String filter: includedRegexes) {
				if (objectName.matches(filter)) {
					processSchema = true;
					break;
				}							
			}
		}
		System.out.println("\t\tobject: " + objectName + " included:" + processSchema);
		return processSchema;
	}
    
    private boolean initFiles() {
    	// assume working, until it is not
    	boolean initialized=true;
    	 
		try { 
//			otherObjWriter = new CSVWriter(new FileWriter(otherObjectCsvName), ',', CSVWriter.NO_QUOTE_CHARACTER); 
			otherObjWriter = new CSVWriter(utf8Writer(otherObjectCsvName)); 
			tableWriter = new CSVWriter(utf8Writer(this.tabCsvName)); 
			viewWriter = new CSVWriter(utf8Writer(this.viewCsvName)); 
			viewColumnWriter = new CSVWriter(utf8Writer(this.viewColumnCsvName)); 
			this.columnWriter = new CSVWriter(utf8Writer(columnCsvName)); 
			this.linksWriter = new CSVWriter(utf8Writer(this.linksCsvName)); 
			this.lineageWriter = new CSVWriter(utf8Writer(this.lineageCsvName));
			lineageWriter.writeNext(new String[]{"Association","From Connection","To Connection","From Object","To Object","com.infa.ldm.etl.ETLContext"});
			
			otherObjWriter.writeNext(new String[]{"class","identity","core.name"});
			String[] tabHeader = new String[]{"class","identity","core.name", "com.infa.ldm.relational.ViewStatement", "com.infa.ldm.relational.Location"};
			tableWriter.writeNext(tabHeader);
			viewWriter.writeNext(tabHeader);
			String[] colHeader = new String[]{"class","identity","core.name","com.infa.ldm.relational.Datatype"
												,"com.infa.ldm.relational.DatatypeLength", "com.infa.ldm.relational.Position"
											   };   // no uuid columns (core.dataSetUuid): edc creates them
			columnWriter.writeNext(colHeader);
			viewColumnWriter.writeNext(colHeader);
			
			linksWriter.writeNext(new String[]{"association","fromObjectIdentity","toObjectIdentity"});
			
		} catch (IOException e1) { 
			initialized=false;
			// TODO Auto-generated catch block 
			e1.printStackTrace(); 
		} 
 
		return initialized;
    }
    
    
    private boolean closeFiles() {
		System.out.println("closing output files");

		try { 
			otherObjWriter.close(); 
			tableWriter.close();
			viewWriter.close();
			viewColumnWriter.close();
			columnWriter.close(); 
			linksWriter.close();
			lineageWriter.close();
		} catch (IOException e) { 
			// TODO Auto-generated catch block 
			e.printStackTrace(); 
			return false;
		} 
		
		return true;

    }
    
    /**
     * zip the csv files into athena_edc_custom.zip (flat, no folders) - written in java like the denodo scanner, so it does not depend on a zip tool
     */
    private void createZip() {
    	String[] files = { otherObjectCsvName, tabCsvName, viewCsvName, viewColumnCsvName, columnCsvName, linksCsvName, lineageCsvName };
    	System.out.println("creating zip file: " + zipName);
    	try (ZipOutputStream zipOut = new ZipOutputStream(new FileOutputStream(zipName))) {
    		byte[] buf = new byte[8192];
    		for (String name : files) {
    			File f = new File(name);
    			zipOut.putNextEntry(new ZipEntry(f.getName()));
    			try (FileInputStream in = new FileInputStream(f)) {
    				int n;
    				while ((n = in.read(buf)) >= 0) {
    					zipOut.write(buf, 0, n);
    				}
    			}
    			zipOut.closeEntry();
    		}
    	} catch (IOException e) {
    		System.out.println("ERROR: could not create " + zipName + ": " + e);
    		System.exit(1);
    	}
    }

    private void createDatabase(String dbName) {
    	System.out.println("\tcreating database: " + dbName);
    	
    	try {
    		this.otherObjWriter.writeNext(new String[] {dbType,dbName,dbName});
    		this.linksWriter.writeNext(new String[] {"core.ResourceParentChild","",dbName});
    	} catch (Exception ex) {
    		ex.printStackTrace();
    	} 
    	
    	return;
    }

    private void createSchema(String dbName, String schema) {
//    	System.out.println("\tcreating database: " + dbName);
    	
    	String schId = dbName + "/" + schema;
    	
    	try {
    		this.otherObjWriter.writeNext(new String[] {schType,schId,schema});
    		this.linksWriter.writeNext(new String[] {"com.infa.ldm.relational.DatabaseSchema",dbName,schId});
    	} catch (Exception ex) {
    		ex.printStackTrace();
    	} 
    	
    	return;
    }

    private void createTable(String dbName, String schema, String table, String type, String ddl, String location) {
    	
    	String schId = dbName + "/" + schema;
    	String tabId = schId + "/" + table;
    	
    	try {
    		viewLineage.addObject(schema, table);
    		if (type=="TABLE") {
        		this.tableWriter.writeNext(new String[] {tabType,tabId,table,ddl,location});
        		if (currentS3 != null) {
        			lineageWriter.writeNext(new String[] {"core.DataSetDataFlow", currentS3[0], "", currentS3[1], "$etlRes://" + tabId, ""});
        			lineageTables++;
        		}
    			this.linksWriter.writeNext(new String[] {"com.infa.ldm.relational.SchemaTable",schId,tabId});
    		} else {
    			// there is no location for a view
        		viewLineage.addView(schema, table, ddl);
        		this.viewWriter.writeNext(new String[] {vewType,tabId,table, ddl, ""});
    			this.linksWriter.writeNext(new String[] {"com.infa.ldm.relational.SchemaView",schId,tabId});
    		}
    	} catch (Exception ex) {
    		ex.printStackTrace();
    	} 
    	
    	return;
    }

    
    // links for the views of the catalog: the tables and columns the view sql selects from -> the view and its columns
    private void writeViewLineage() {
    	if (!parseViewSql || viewLineage == null) {
    		return;
    	}
    	System.out.println("	parsing the sql of the views for lineage");
    	try {
    		for (String[] link : viewLineage.analyze()) {
    			linksWriter.writeNext(link);
    		}
    	} catch (Throwable t) {
    		// lineage is extra information - a problem here must not fail the scan
    		System.out.println("WARNING: view lineage failed: " + t);
    		t.printStackTrace();
    	}
    	System.out.println("view lineage: " + viewLineage.viewsAnalyzed + " views parsed, " + viewLineage.viewsFailed + " without lineage, "
    			+ viewLineage.tableLinks + " table links, " + viewLineage.columnLinks + " column links, "
    			+ viewLineage.unresolvedSources + " column sources not linked (" + linksCsvName + ")");
    }

    /** the csv files are utf-8: FileWriter uses the platform charset (windows-1252) and replaces characters like chinese names with ? */
    private static Writer utf8Writer(String fileName) throws IOException {
    	return new OutputStreamWriter(new FileOutputStream(fileName), StandardCharsets.UTF_8);
    }

    private void createColumn(String dbName, String schema, String table, String tableType, String column, String type, String length, String pos) {
    	viewLineage.addColumn(schema, table, column);
    	
    	String schId = dbName + "/" + schema;
    	String tabId = schId + "/" + table;
    	String colId = tabId + "/" + column;
    	
    	try {
    		if (tableType=="TABLE") {
	    		this.columnWriter.writeNext(new String[] {colType,colId,column,"\""+type+"\"",length, pos});
	    		this.linksWriter.writeNext(new String[] {"com.infa.ldm.relational.TableColumn",tabId,colId});
	    		// partition columns are folder names in s3 (year=2024/), not columns in the files
	    		if (currentS3 != null && !currentTableLevelOnly && !currentPartitionCols.contains(column.toLowerCase())) {
	    			lineageWriter.writeNext(new String[] {"core.DirectionalDataFlow", currentS3[0], "", currentS3[1] + "/" + column, "$etlRes://" + colId, ""});
	    			lineageColumns++;
	    		}
    		} else {
    			// view
	    		this.viewColumnWriter.writeNext(new String[] {vewColType,colId,column,"\""+type+"\"",length, pos});
	    		this.linksWriter.writeNext(new String[] {"com.infa.ldm.relational.ViewViewColumn",tabId,colId});
   			
    		}
    	} catch (Exception ex) {
    		ex.printStackTrace();
    	} 
    	
    	return;
    }
    
    private String extractLocation(String sqlStatement) {
    	String theLocation="";
    	
    	// find "LOCATION" and 
    	int locStart = sqlStatement.indexOf("LOCATION");
    	int aposStart = sqlStatement.indexOf("'", locStart+9);
    	int aposEnd = sqlStatement.indexOf("'", aposStart+2);
    	
    	theLocation = sqlStatement.substring(aposStart +1, aposEnd);
    	
    	
    	return theLocation;
    }
    
	
	/**
	 * @param args
	 */
	/**
	 * the s3 source of a table as [connection, object key] for the external lineage (null if there is none):
	 * s3://bucket/a/b/orders  ->  connection "s3.bucket", key "a/b/orders" (the path after the bucket: the parent folders joined with the folder separator, then the file or the dataset folder)
	 */
	static String[] s3Source(String location, String folderSep) {
		if (location == null) {
			return null;
		}
		String loc = location.trim();
		int sep = loc.indexOf("://");
		if (sep < 0 || !loc.substring(0, sep).toLowerCase().matches("s3[an]?")) {
			return null;
		}
		String scheme = "s3";
		String rest = loc.substring(sep + 3).replaceAll("/+$", "");
		int slash = rest.indexOf('/');
		if (slash <= 0 || slash == rest.length() - 1) {
			return null; // bucket only: no file / folder to link to
		}
		String[] folders = rest.substring(slash + 1).split("/+");
		StringBuilder key = new StringBuilder();
		for (int i = 0; i < folders.length - 1; i++) {
			key.append(folders[i]).append(i < folders.length - 2 ? folderSep : "");
		}
		key.append(key.length() > 0 ? "/" : "").append(folders[folders.length - 1]);
		return new String[] { scheme + "." + rest.substring(0, slash), key.toString() };
	}

	/**
	 * xml and json tables (a .xml / .json file, or a table glue created without a serde so SHOW CREATE TABLE failed) have nested elements: only the table is linked for now
	 */
	static boolean tableLevelOnly(String[] s3, String ddl) {
		return (s3 != null && (s3[1].toLowerCase().endsWith(".xml") || s3[1].toLowerCase().endsWith(".json"))) || (ddl != null && ddl.startsWith("-- SHOW CREATE TABLE is not available"));
	}

	/**
	 * the (lower case) names of the partition columns in a SHOW CREATE TABLE statement: PARTITIONED BY ( `year` string, `month` string )
	 */
	static Set<String> partitionColumns(String ddl) {
		Set<String> cols = new HashSet<String>();
		if (ddl == null) {
			return cols;
		}
		int p = ddl.toUpperCase().indexOf("PARTITIONED BY");
		if (p < 0) {
			return cols;
		}
		int open = ddl.indexOf('(', p);
		if (open < 0) {
			return cols;
		}
		int depth = 0, end = ddl.length();
		for (int i = open; i < ddl.length(); i++) {
			char c = ddl.charAt(i);
			if (c == '(') depth++;
			if (c == ')' && --depth == 0) { end = i; break; }
		}
		java.util.regex.Matcher m = java.util.regex.Pattern.compile("`([^`]+)`").matcher(ddl.substring(open, end));
		while (m.find()) {
			cols.add(m.group(1).toLowerCase());
		}
		return cols;
	}

	/**
	 * the message of an exception as one short line (for the console, instead of a stack trace)
	 */
	static String shortMessage(Throwable ex) {
		String m = ex.getMessage();
		if (m == null) {
			return ex.getClass().getSimpleName();
		}
		m = m.replaceAll("\\s+", " ").trim();
		return m.length() > 220 ? m.substring(0, 220) + "..." : m;
	}

	// the jdbc connection and its metadata are fields, so they can be replaced when the credentials expire
	private volatile Connection con = null;
	private volatile DatabaseMetaData dbMetaData = null;
	// several worker threads share the connection: when the credentials expire the first one reconnects, the others use the new connection
	private volatile int connectionGeneration = 0;
	private final Object connectionLock = new Object();
	// property parallel.queries: how many SHOW CREATE TABLE / VIEW commands run at the same time (default 4)
	private int parallelQueries = 4;
	private static final int MAX_THROTTLE_RETRIES = 8;
	private static final String DEFAULT_CATALOG = "AwsDataCatalog";
	private final AtomicInteger throttleRetries = new AtomicInteger();
	private int reconnects = 0;
	// property credentials.expired.wait.minutes: how long to wait (reconnecting every 30 seconds) for refreshed credentials, default 0 = stop at once
	private int credentialsWaitMinutes = 0;
	private final java.util.Random random = new java.util.Random();

	private interface JdbcCall<T> {
		T run() throws java.sql.SQLException;
	}

	private void connect() throws java.sql.SQLException {
		con = useCredentialsProvider ? DriverManager.getConnection(jdbcUrl) : DriverManager.getConnection(jdbcUrl, userId, passwd);
		dbMetaData = con.getMetaData();
	}

	/** a query on the current connection (see withRetry) */
	private ResultSet query(String sql) throws java.sql.SQLException {
		return withRetry(sql, () -> {
			Statement statement = con.createStatement();
			try {
				statement.closeOnCompletion();   // closed with the result set - open statements use up the connections of the aws client
				return statement.executeQuery(sql);
			} catch (java.sql.SQLException | RuntimeException ex) {
				statement.close();
				throw ex;
			}
		});
	}

	private ResultSet columnsOf(String catalog, String schema, String table) throws java.sql.SQLException {
		return withRetry("getColumns " + schema + "." + table, () -> dbMetaData.getColumns(catalog, schema, table, null));
	}

	/**
	 * run a jdbc call: when athena throttles (Rate exceeded) wait - longer each time - and try again; when the credentials have expired
	 * reconnect (the credentials are read again) and try again; if they are still expired the scan is stopped - every other call would
	 * fail too, and carrying on would write tables without columns
	 */
	private <T> T withRetry(String what, JdbcCall<T> call) throws java.sql.SQLException {
		int throttled = 0;
		boolean reconnected = false;
		while (true) {
			int generation = connectionGeneration;
			try {
				return call.run();
			} catch (java.sql.SQLException ex) {
				if (AthenaRetry.isThrottled(ex) && throttled < MAX_THROTTLE_RETRIES) {
					throttled++;
					throttleRetries.incrementAndGet();
					long wait = AthenaRetry.backoffMillis(throttled, random);
					System.out.println("\t\t\tthrottled by athena - waiting " + (wait / 1000) + "s, retry " + throttled + " of " + MAX_THROTTLE_RETRIES + " (" + shortText(what) + ")");
					sleep(wait);
				} else if (AthenaRetry.isExpiredCredentials(ex) && !reconnected) {
					reconnected = true;
					reconnectOrStop(generation);
				} else if (AthenaRetry.isExpiredCredentials(ex)) {
					stopCredentialsExpired();
				} else {
					throw ex;
				}
			}
		}
	}

	private void reconnectOrStop(int generation) {
		synchronized (connectionLock) {
			if (generation != connectionGeneration) {
				return; // another thread has already reconnected
			}
			reconnectLocked();
		}
	}

	private void reconnectLocked() {
		System.out.println("WARNING: the AWS credentials have expired - reconnecting (the credentials are read again)");
		long deadline = System.currentTimeMillis() + credentialsWaitMinutes * 60000L;
		boolean announced = false;
		while (true) {
			try {
				try {
					if (con != null) {
						con.close();
					}
				} catch (Exception ignore) {
					// the old connection is not usable anyway
				}
				connect();
				reconnects++;
				connectionGeneration++;
				System.out.println("reconnected - the scan continues");
				return;
			} catch (Exception ex) {
				if (AthenaRetry.isExpiredCredentials(ex) && System.currentTimeMillis() < deadline) {
					if (!announced) {
						System.out.println("waiting up to " + credentialsWaitMinutes + " minutes for refreshed credentials (update the profile / environment variables) - trying again every 30 seconds");
						announced = true;
					}
					sleep(30000L);
				} else {
					System.out.println("could not reconnect: " + shortMessage(ex));
					stopCredentialsExpired();
				}
			}
		}
	}

	private void stopCredentialsExpired() {
		System.out.println("ERROR: the AWS credentials have expired and are still expired after reconnecting.");
		System.out.println("\tthe scan is stopped (exit code 1): the output files are incomplete and no zip is created.");
		System.out.println("\trefresh the credentials and run the scan again - or set credentials.expired.wait.minutes=<n> in the properties file, to wait for refreshed credentials during the scan");
		System.exit(1);
	}

	private static void sleep(long millis) {
		try {
			Thread.sleep(millis);
		} catch (InterruptedException ie) {
			Thread.currentThread().interrupt();
		}
	}

	private static String shortText(String text) {
		return text.length() > 80 ? text.substring(0, 80) + "..." : text;
	}

	/** write what was collected so far to the csv files (after each schema), so a scan that stops later leaves usable partial results */
	private void flushOutputs() {
		try {
			otherObjWriter.flush();
			tableWriter.flush();
			viewWriter.flush();
			viewColumnWriter.flush();
			columnWriter.flush();
			linksWriter.flush();
			lineageWriter.flush();
		} catch (Exception ex) {
			System.out.println("WARNING: could not flush the output files: " + ex.getMessage());
		}
	}

	/** what SHOW CREATE TABLE / VIEW (or DESCRIBE FORMATTED) returned for a table - read by a worker thread, written to the output by the main thread */
	private static class TableDetails {
		String ddl = "";
		String location = "";
		boolean ddlFailed = false;      // SHOW CREATE TABLE failed
		boolean fromDescribe = false;   // ... and the details of DESCRIBE FORMATTED are used instead
		final List<String> log = new ArrayList<String>();
	}

	private TableDetails fetchDetails(String schemaName, String tableName, boolean isView) {
		TableDetails d = new TableDetails();
		StringBuffer buf = new StringBuffer();
		if (isView) {
			d.log.add("\t\t\t" + tableName + " is a view");
			d.log.add("\t\t\textracting create view statement:  SHOW CREATE VIEW " + schemaName + "." + tableName);
			try {
				try (ResultSet rs = query("SHOW CREATE VIEW " + quotedTrino(schemaName) + "." + quotedTrino(tableName))) {
					while (rs.next()) {
						buf.append(rs.getString(1) + "\n"); // show create view: 1 column
					}
				}
			} catch (Exception ex) {
				d.log.add("\t\t\tWARNING: SHOW CREATE VIEW failed: " + shortMessage(ex));
			}
			d.ddl = buf.toString();
		} else {
			d.log.add("\t\t\textracting create table statement:  SHOW CREATE TABLE " + schemaName + "." + tableName);
			try {
				try (ResultSet rs = query("SHOW CREATE TABLE " + quoted(schemaName) + "." + quoted(tableName))) {
					while (rs.next()) {
						buf.append(rs.getString(1) + "\n"); // show create table: 1 column
					}
				}
				d.ddl = buf.toString();
				d.location = extractLocation(d.ddl);
				d.log.add("\t\t\tLocation=" + d.location);
			} catch (Exception ex) {
				// SHOW CREATE TABLE is not available for every table: a table created by a glue crawler for an xml file has no serde / input format
				// ("SerDe Library: null") and athena fails with a NullPointerException. DESCRIBE FORMATTED works for those tables
				d.ddlFailed = true;
				d.log.add("\t\t\tWARNING: SHOW CREATE TABLE failed: " + shortMessage(ex));
				List<String> describe = describeFormatted(schemaName, tableName);
				if (describe != null) {
					d.location = locationFromDescribe(describe);
					d.ddl = "-- SHOW CREATE TABLE is not available for this table\n-- details from DESCRIBE FORMATTED:\n" + describeDetails(describe);
					d.fromDescribe = true;
					d.log.add("\t\t\tusing DESCRIBE FORMATTED instead, Location=" + d.location);
				} else {
					d.ddl = "";
					d.location = "";
					d.log.add("\t\t\tno DDL / location for this table - its columns are still extracted");
				}
			}
		}
		return d;
	}

	/** start reading the DDL of all the tables - several at the same time (parallel.queries); the results are collected in order by awaitDetails */
	private Map<String, Future<TableDetails>> prefetchDetails(final String schemaName, List<String> tables, final Set<String> views) {
		Map<String, Future<TableDetails>> result = new LinkedHashMap<String, Future<TableDetails>>();
		ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, parallelQueries));
		for (final String table : tables) {
			result.put(table, pool.submit(() -> fetchDetails(schemaName, table, views.contains(table))));
		}
		pool.shutdown();   // the tasks that are waiting still run
		return result;
	}

	private TableDetails awaitDetails(Future<TableDetails> future) {
		try {
			return future.get();
		} catch (InterruptedException ie) {
			Thread.currentThread().interrupt();
		} catch (ExecutionException ee) {
			System.out.println("WARNING: could not read the create statement: " + shortMessage(ee));
		}
		TableDetails failed = new TableDetails();
		failed.ddlFailed = true;
		return failed;
	}

	/** jdbc search patterns treat _ and % as wildcards (a_b also matches aXb) - results are checked against the exact name */
	private static boolean sameName(String found, String wanted) {
		return found == null || found.equalsIgnoreCase(wanted);
	}

	/** the tables and views of a schema: name -> TABLE / VIEW (one call) */
	private Map<String, String> schemaObjects(String catalog, String schema) throws java.sql.SQLException {
		Map<String, String> objects = new LinkedHashMap<String, String>();
		try (ResultSet rs = withRetry("getTables " + schema, () -> dbMetaData.getTables(catalog, schema, null, null))) {
			while (rs.next()) {
				if (sameName(rs.getString("TABLE_SCHEM"), schema)) {
					objects.put(rs.getString("TABLE_NAME"), rs.getString("TABLE_TYPE"));
				}
			}
		}
		return objects;
	}

	/** the columns of all the tables of a schema: table -> {name, type, size, position} (one call) */
	private Map<String, List<String[]>> schemaColumns(String catalog, String schema) throws java.sql.SQLException {
		Map<String, List<String[]>> columns = new LinkedHashMap<String, List<String[]>>();
		try (ResultSet rs = withRetry("getColumns " + schema, () -> dbMetaData.getColumns(catalog, schema, null, null))) {
			while (rs.next()) {
				if (sameName(rs.getString("TABLE_SCHEM"), schema)) {
					columns.computeIfAbsent(rs.getString("TABLE_NAME"), k -> new ArrayList<String[]>()).add(new String[] {
						rs.getString("COLUMN_NAME"), rs.getString("TYPE_NAME"), rs.getString("COLUMN_SIZE"), rs.getString("ORDINAL_POSITION") });
				}
			}
		}
		return columns;
	}

	/** the columns of one table (when the bulk call is not available) */
	private List<String[]> tableColumns(String catalog, String schema, String table) throws java.sql.SQLException {
		List<String[]> rows = new ArrayList<String[]>();
		try (ResultSet rs = columnsOf(catalog, schema, table)) {
			while (rs.next()) {
				if (sameName(rs.getString("TABLE_SCHEM"), schema) && table.equalsIgnoreCase(rs.getString("TABLE_NAME"))) {
					rows.add(new String[] { rs.getString("COLUMN_NAME"), rs.getString("TYPE_NAME"), rs.getString("COLUMN_SIZE"), rs.getString("ORDINAL_POSITION") });
				}
			}
		}
		return rows;
	}

	/** for drivers where getTables returns nothing (the old v2 driver): show views / show tables */
	private void legacyObjects(String schemaName, Set<String> views, List<String> tableList) {
		System.out.println("\t\tgetting view list using: 'show views in " + schemaName + "' command");
		try {
			try (ResultSet viewRs = query("show views in " + quotedTrino(schemaName))) {
				while (viewRs.next()) {
					views.add(viewRs.getString(1)); // show views: 1 column
				}
			}
		} catch (Exception ex) {
			System.out.println("\t\tWARNING: show views in " + schemaName + " failed: " + shortMessage(ex));
		}
		System.out.println("\t\tgetting table list using: 'show tables in " + schemaName + "' command");
		try {
			try (ResultSet tables = query("show tables in " + quoted(schemaName))) {
				while (tables.next()) {
					tableList.add(tables.getString(1)); // show tables: 1 column
				}
			}
		} catch (Exception ex) {
			// one schema that cannot be read must not stop the scan of the others
			System.out.println("\t\tWARNING: show tables in " + schemaName + " failed - schema skipped: " + shortMessage(ex));
		}
	}

	/**
	 * a database / view name for the commands that athena runs with the trino parser (show views, show create view): double quotes.
	 * (the hive style commands - show tables, show create table, describe formatted - use backticks: see quoted)
	 */
	private static String quotedTrino(String name) {
		return "\"" + name.replace("\"", "\"\"") + "\"";
	}

	/**
	 * a database / table name for the athena DDL commands (show tables in .., show create table ..): in backticks, so names with special
	 * characters (e.g. #$pecialdb) work
	 */
	private static String quoted(String name) {
		return "`" + name.replace("`", "``") + "`";
	}

	/**
	 * DESCRIBE FORMATTED <schema>.<table>: one text line per row (null if the command fails)
	 */
	private List<String> describeFormatted(String schemaName, String tableName) {
		try (ResultSet rs = query("DESCRIBE FORMATTED " + quoted(schemaName) + "." + quoted(tableName))) {
			List<String> rows = new ArrayList<String>();
			while (rs.next()) {
				rows.add(rs.getString(1));
			}
			return rows;
		} catch (Exception ex) {
			System.out.println("\t\t\tWARNING: DESCRIBE FORMATTED failed: " + shortMessage(ex));
			return null;
		}
	}

	/** the non-empty, trimmed, tab separated parts of one DESCRIBE FORMATTED row */
	private static List<String> describeFields(String row) {
		List<String> parts = new ArrayList<String>();
		if (row != null) {
			for (String p : row.split("\t")) {
				if (p.trim().length() > 0) {
					parts.add(p.trim());
				}
			}
		}
		return parts;
	}

	/**
	 * the s3 location from the "Location:" row of DESCRIBE FORMATTED ("" if there is none)
	 */
	static String locationFromDescribe(List<String> rows) {
		for (String row : rows) {
			List<String> f = describeFields(row);
			if (f.size() >= 2 && f.get(0).equals("Location:")) {
				return f.get(1).equals("null") ? "" : f.get(1);
			}
		}
		return "";
	}

	/**
	 * the detail part of DESCRIBE FORMATTED (from "# Detailed Table Information" on: location, table type, table parameters,
	 * serde / formats) as readable text - used when SHOW CREATE TABLE is not available
	 */
	static String describeDetails(List<String> rows) {
		StringBuilder sb = new StringBuilder();
		boolean details = false;
		for (String row : rows) {
			if (row != null && row.trim().startsWith("# Detailed Table Information")) {
				details = true;
			}
			if (!details) {
				continue;
			}
			List<String> f = describeFields(row);
			if (f.isEmpty()) {
				continue;
			}
			if (f.size() == 1) {
				sb.append(f.get(0));
			} else if (f.get(0).endsWith(":")) {
				sb.append(f.get(0)).append(" ").append(String.join(" ", f.subList(1, f.size())));
			} else {
				sb.append("  ").append(f.get(0)).append(" = ").append(String.join(" ", f.subList(1, f.size())));
			}
			sb.append("\n");
		}
		return sb.toString();
	}

	/**
	 * true if the jdbc url names an AWS credentials provider (CredentialsProvider=.., or the older AwsCredentialsProviderClass=..)
	 */
	static boolean usesCredentialsProvider(String url) {
		return url != null && java.util.regex.Pattern.compile("(?i)[;?&/]\\s*(?:AWS)?CredentialsProvider(?:Class)?\\s*=").matcher(url).find();
	}

	/**
	 * the jdbc url for messages: the values of secret parameters (session token, secret key, password ..)
	 * are replaced, so they do not end up in a log file
	 */
	static String maskUrl(String url) {
		if (url == null) {
			return null;
		}
		return url.replaceAll("(?i)((?:SessionToken|SecretAccessKey|Password|PWD|ProxyPassword|ProxyPWD|OidcClientSecret|JwtWebIdentityToken|AwsCredentialsProviderArguments|CredentialsProviderArguments)\\s*=)[^;&]*", "$1********");
	}

	public static void main(String[] args) {
		AthenaScanner scanner;
		if (args.length==0) {
			System.out.println("AthenaScanner: missing configuration properties file: using athena.properties in current folder");
			scanner = new AthenaScanner("athena.properties");
		} else {
			System.out.println("AthenaScanner: " + args[0] + " currentTimeMillis=" +System.currentTimeMillis());
			
			// pass the property file - the constructor will read all input properties
			scanner = new AthenaScanner(args[0]);			
		}	
		scanner.initFiles();
		scanner.run();
		if (scanner.closeFiles()) {
			scanner.createZip();
		}
		
		System.out.println("Finished");

	}  // end main()
	


	/**
	 * prompt the user for a password, using the console (default)
	 * for development environments like eclipse, their is no standard console.
	 * so in that case we open a swing ui panel with an input field to accept a password
	 * 
	 * @return the password entered
	 * 
	 * @author dwrigley
	 */
	protected String getPassword() {
		String password;
		Console c=System.console();
		if (c==null) { //IN ECLIPSE IDE (prompt for password using swing ui    	
			final JPasswordField pf = new JPasswordField(); 
			String message = "AWS Secret Access Key:";
			password = JOptionPane.showConfirmDialog( null, pf, message, JOptionPane.OK_CANCEL_OPTION, 
						JOptionPane.QUESTION_MESSAGE ) == JOptionPane.OK_OPTION ? new String( pf.getPassword() ) : "enter your pwd here...."; 
		} else { //Outside Eclipse IDE  (e.g. windows/linux console)
			password = new String(c.readPassword("User password: "));
		}		
		return password;
	}

}
