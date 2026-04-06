from __future__ import annotations


def clean_students(df):
    from pyspark.sql import functions as F

    return (
        df.dropDuplicates(["student_id"])
        .withColumn("student_name", F.trim(F.col("student_name")))
        .withColumn("school_id", F.trim(F.col("school_id")))
        .withColumn("class_id", F.trim(F.col("class_id")))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
    )


def clean_assignments(df):
    from pyspark.sql import functions as F

    return (
        df.dropDuplicates(["assignment_id"])
        .withColumn("class_id", F.trim(F.col("class_id")))
        .withColumn("teacher_id", F.trim(F.col("teacher_id")))
        .withColumn("assignment_name", F.trim(F.col("assignment_name")))
        .withColumn("max_score", F.col("max_score").cast("double"))
        .withColumn("assigned_date", F.to_date("assigned_date"))
        .withColumn("due_date", F.to_date("due_date"))
    )


def clean_submissions(df):
    from pyspark.sql import functions as F

    return (
        df.withColumn("submission_id", F.trim(F.col("submission_id")))
        .withColumn("assignment_id", F.trim(F.col("assignment_id")))
        .withColumn("student_id", F.trim(F.col("student_id")))
        .withColumn("submitted_at", F.to_timestamp("submitted_at"))
        .withColumn("score", F.col("score").cast("double"))
        .withColumn("attempt_number", F.col("attempt_number").cast("int"))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
    )


def build_enriched_submissions(submissions_df, students_df, assignments_df):
    from pyspark.sql import functions as F

    students = students_df.select(
        "student_id",
        "student_name",
        "school_id",
        F.col("class_id").alias("student_class_id"),
    )
    assignments = assignments_df.select(
        "assignment_id",
        F.col("class_id").alias("assignment_class_id"),
        "teacher_id",
        "assignment_name",
        "max_score",
        "assigned_date",
        "due_date",
    )
    submissions = submissions_df.select(
        "submission_id",
        "assignment_id",
        "student_id",
        F.col("status").alias("submission_status"),
        "submitted_at",
        "score",
        "attempt_number",
    )

    return (
        submissions.join(students, "student_id", "left")
        .join(assignments, "assignment_id", "left")
        .withColumn("class_id", F.coalesce(F.col("student_class_id"), F.col("assignment_class_id")))
        .drop("student_class_id", "assignment_class_id")
        .withColumn("submission_date", F.to_date("submitted_at"))
        .withColumn("is_passing", F.col("score") >= F.lit(80))
        .withColumn("is_late", F.col("submitted_at") > F.to_timestamp(F.col("due_date")))
    )


def build_teacher_scorecard(enriched_df):
    from pyspark.sql import functions as F

    return (
        enriched_df.groupBy("teacher_id", "school_id", "class_id")
        .agg(
            F.count("*").alias("submission_count"),
            F.countDistinct("student_id").alias("student_count"),
            F.round(F.avg("score"), 2).alias("avg_score"),
            F.round(F.avg(F.col("is_passing").cast("int")) * 100, 1).alias("pass_rate_pct"),
            F.sum(F.col("is_late").cast("int")).alias("late_submissions"),
        )
    )


def build_assignment_summary(enriched_df):
    from pyspark.sql import functions as F

    return (
        enriched_df.groupBy("teacher_id", "class_id", "assignment_id", "assignment_name")
        .agg(
            F.count("*").alias("submission_count"),
            F.round(F.avg("score"), 2).alias("avg_score"),
            F.round(F.max("score"), 2).alias("best_score"),
            F.round(F.min("score"), 2).alias("lowest_score"),
        )
    )


def build_student_rankings(enriched_df):
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    class_scores = (
        enriched_df.groupBy("school_id", "class_id", "student_id", "student_name")
        .agg(
            F.count("*").alias("submission_count"),
            F.round(F.avg("score"), 2).alias("avg_score"),
            F.sum(F.col("is_passing").cast("int")).alias("passed_submissions"),
        )
    )
    window = Window.partitionBy("class_id").orderBy(F.col("avg_score").desc(), F.col("student_id"))
    return class_scores.withColumn("class_rank", F.row_number().over(window))
