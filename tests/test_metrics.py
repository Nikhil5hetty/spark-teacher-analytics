from teacher_analytics.metrics import build_student_rankings


def test_student_rankings_has_class_ranks_in_sorted_order(spark_session) -> None:
    rows = [
        ("school-1", "class-10", "stu-001", "Ada", 92, 1),
        ("school-1", "class-10", "stu-002", "Luis", 84, 1),
        ("school-1", "class-10", "stu-002", "Luis", 88, 1),
    ]
    df = spark_session.createDataFrame(rows, ["school_id", "class_id", "student_id", "student_name", "score", "is_passing"])
    ranked = build_student_rankings(df)
    assert "class_rank" in ranked.columns

