@echo off
rem Create E:\DockerData for Docker Desktop's disk image.
if not exist E:\DockerData mkdir E:\DockerData
if exist E:\DockerData (echo ok> "%~dp0..\runs\logs\make-dockerdata.log") else (echo failed> "%~dp0..\runs\logs\make-dockerdata.log")
