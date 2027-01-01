@echo off
rem mw-in-one launcher for Windows
setlocal

set "SCRIPT_DIR=%~dp0"
set "APP_HOME="
if exist "%SCRIPT_DIR%config\application.yml" set "APP_HOME=%SCRIPT_DIR%"
if not defined APP_HOME if exist "%SCRIPT_DIR%mw-in-one.jar" set "APP_HOME=%SCRIPT_DIR%"
if not defined APP_HOME set "APP_HOME=%SCRIPT_DIR%.."
for %%I in ("%APP_HOME%") do set "APP_HOME=%%~fI"

if defined MW_JAR for %%I in ("%MW_JAR%") do set "MW_JAR=%%~fI"
cd /d "%APP_HOME%"

set "JAR="
if defined MW_JAR if exist "%MW_JAR%" set "JAR=%MW_JAR%"
if not defined JAR if exist "%APP_HOME%\mw-in-one.jar" set "JAR=%APP_HOME%\mw-in-one.jar"
if not defined JAR if exist "%APP_HOME%\apps\app\build\libs\mw-in-one.jar" set "JAR=%APP_HOME%\apps\app\build\libs\mw-in-one.jar"
if not defined JAR if exist "%SCRIPT_DIR%mw-in-one.jar" set "JAR=%SCRIPT_DIR%mw-in-one.jar"
if not defined JAR if exist "%SCRIPT_DIR%..\mw-in-one.jar" set "JAR=%SCRIPT_DIR%..\mw-in-one.jar"
if not defined JAR if exist "%SCRIPT_DIR%..\apps\app\build\libs\mw-in-one.jar" set "JAR=%SCRIPT_DIR%..\apps\app\build\libs\mw-in-one.jar"

if not defined JAR (
  echo mw-in-one.jar not found. Build it with "gradlew.bat :app:bootJar", or set MW_JAR.
  exit /b 1
)

if not defined JAVA_OPTS set "JAVA_OPTS=-Xms64m -Xmx384m"

rem Spring Boot reads .\config\application.yml from APP_HOME; plugin data such as Apollo
rem configs is stored under APP_HOME\data.
if defined JAVA_HOME (
  "%JAVA_HOME%\bin\java.exe" %JAVA_OPTS% -jar "%JAR%" %*
) else (
  java %JAVA_OPTS% -jar "%JAR%" %*
)