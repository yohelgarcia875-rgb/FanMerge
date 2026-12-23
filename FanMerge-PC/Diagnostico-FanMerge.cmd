@echo off
chcp 65001 >nul
setlocal
set "FANMERGE_TIMINGS=1"
call "%~dp0FanMerge.cmd"
