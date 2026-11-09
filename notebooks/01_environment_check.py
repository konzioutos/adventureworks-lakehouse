# Databricks notebook source

df = spark.table("adventureworks.bronze.product")

print("Product rows:", df.count())

display(df.limit(5))