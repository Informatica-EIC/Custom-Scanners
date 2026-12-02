#!/bin/bash

# usage: ./athena.sh [propertyFile]   (default athena.properties)
propfile=${1:-athena.properties}

java -cp "athenaScan.jar:lib/*" com.informatica.edc.custom.AthenaScanner ${propfile}
# keep the exit code of java, so a scheduler (cron etc.) can see a failure
rc=$?
if [ $rc -ne 0 ]; then
   echo "the scan failed (exit code $rc)"
   exit $rc
fi

zip athena_edc_custom.zip athenaObjects.csv athenaTablesViews.csv athenaColumns.csv links.csv

#complete
echo 'Finished'
