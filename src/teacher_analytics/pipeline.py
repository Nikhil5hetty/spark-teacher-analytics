from __future__ import annotations

from pyspark.sql import SparkSession

from teacher_analytics.config import Config
from teacher_analytics.metrics import (
    build_assignment_summary,
    build_enriched_submissions,
    build_student_rankings,
    build_teacher_scorecard,
    clean_assignments,
    clean_students,
    clean_submissions,
)


def create_spark_session(app_name: str = "spark-teacher-analytics") -> SparkSession:
    return SparkSession.builder.master("local[*]").appName(app_name).config("spark.sql.shuffle.partitions", "4").getOrCreate()


def run_pipeline(config: Config) -> None:
    config.paths.ensure()
    spark = create_spark_session(config.app_name)

    students = clean_students(spark.read.option("header", True).option("inferSchema", True).csv(str(config.paths.raw_dir / "students.csv")))
    assignments = clean_assignments(spark.read.option("header", True).option("inferSchema", True).csv(str(config.paths.raw_dir / "assignments.csv")))
    submissions = clean_submissions(spark.read.option("header", True).option("inferSchema", True).csv(str(config.paths.raw_dir / "submissions.csv")))

    enriched = build_enriched_submissions(submissions, students, assignments)
    teacher_scorecard = build_teacher_scorecard(enriched)
    assignment_summary = build_assignment_summary(enriched)
    student_rankings = build_student_rankings(enriched)

    enriched.write.mode("overwrite").parquet(str(config.paths.output_dir / "silver" / "enriched_submissions"))
    teacher_scorecard.write.mode("overwrite").parquet(str(config.paths.output_dir / "gold" / "teacher_scorecard"))
    assignment_summary.write.mode("overwrite").parquet(str(config.paths.output_dir / "gold" / "assignment_summary"))
    student_rankings.write.mode("overwrite").parquet(str(config.paths.output_dir / "gold" / "student_rankings"))

