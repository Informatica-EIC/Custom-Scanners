@echo off
rem Athena scanner - windows launcher
rem   usage:  athena.cmd [propertyFile]      (default: athena.properties)
rem   needs java 1.8 or newer: JAVA_HOME is used when it is set, otherwise java must be in the PATH
rem
rem   credentials (when jdbc.url has CredentialsProvider=DefaultChain - see athena.properties) are the standard AWS ones:
rem     set AWS_ACCESS_KEY_ID=...        set AWS_SECRET_ACCESS_KEY=...        set AWS_SESSION_TOKEN=...   (temporary credentials only)
rem     or the credentials file %USERPROFILE%\.aws\credentials (the profile in AWS_PROFILE, default: [default])
rem   the csv files are written to the current folder and zipped into athena_edc_custom.zip

setlocal
set "PROPFILE=%~1"
if "%PROPFILE%"=="" set "PROPFILE=athena.properties"

set "JAVA_CMD=java"
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" set "JAVA_CMD=%JAVA_HOME%\bin\java.exe"

if not exist "%PROPFILE%" (
   echo the properties file %PROPFILE% was not found
   exit /b 2
)

rem the jar and the lib folder are found relative to this script, so it can be started from any folder
call "%JAVA_CMD%" -cp "%~dp0athenaScan.jar;%~dp0lib\*" com.informatica.edc.custom.AthenaScanner "%PROPFILE%"
set RC=%ERRORLEVEL%
if not %RC%==0 (
   echo the scan failed ^(exit code %RC%^)
   exit /b %RC%
)

powershell -NoProfile -Command "Compress-Archive -Force -Path athenaObjects.csv,athenaTablesViews.csv,athenaColumns.csv,links.csv -DestinationPath athena_edc_custom.zip"
if errorlevel 1 (
   echo could not create athena_edc_custom.zip
   exit /b 1
)

echo Finished: athena_edc_custom.zip
exit /b 0
