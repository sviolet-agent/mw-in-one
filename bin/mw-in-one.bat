@echo off
rem mw-in-one launcher for Windows
setlocal

set "SCRIPT_DIR=%~dp0"
set "JAR="

if defined MW_JAR if exist "%MW_JAR%" set "JAR=%MW_JAR%"
if not defined JAR if exist "%SCRIPT_DIR%mw-in-one.jar" set "JAR=%SCRIPT_DIR%mw-in-one.jar"
if not defined JAR if exist "%SCRIPT_DIR%..\mw-in-one.jar" set "JAR=%SCRIPT_DIR%..\mw-in-one.jar"
if not defined JAR if exist "%SCRIPT_DIR%..\apps\app\build\libs\mw-in-one.jar" set "JAR=%SCRIPT_DIR%..\apps\app\build\libs\mw-in-one.jar"

if not defined JAR (
  echo mw-in-one.jar not found. Build it with "gradlew.bat :app:bootJar", or set MW_JAR.
  exit /b 1
)

if not defined JAVA_OPTS set "JAVA_OPTS=-Xms64m -Xmx384m"

if defined JAVA_HOME (
  "%JAVA_HOME%\bin\java.exe" %JAVA_OPTS% -jar "%JAR%" %*
) else (
  java %JAVA_OPTS% -jar "%JAR%" %*
)