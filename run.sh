#!/usr/bin/env bash
# Run DS200 Lab03 tasks 1-6 with Java Spark RDD in local mode.
# Prerequisites: Java 11+, Maven, and Spark (spark-submit on PATH).

set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
JAR="$ROOT/target/lab03-rdd-1.0.0.jar"
DATA="$ROOT/dataset"
OUT="$ROOT/output"

for cmd in spark-submit mvn; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "Missing '$cmd' on PATH. Install Apache Spark and Maven, then retry." >&2
    exit 1
  fi
done

mkdir -p "$OUT"

(
  cd "$ROOT"
  mvn -q package -DskipTests
)

echo "Task 1 - movie average and rating count..."
spark-submit --master local[*] --class task1.main "$JAR" \
  "$DATA/movies.txt" "$DATA/ratings_1.txt" "$DATA/ratings_2.txt" \
  "$OUT/task1.txt" "5"

echo "Task 2 - average rating by genre..."
spark-submit --master local[*] --class task2.main "$JAR" \
  "$DATA/movies.txt" "$DATA/ratings_1.txt" "$DATA/ratings_2.txt" \
  "$OUT/task2.txt"

echo "Task 3 - average rating by gender per movie..."
spark-submit --master local[*] --class task3.main "$JAR" \
  "$DATA/movies.txt" "$DATA/users.txt" "$DATA/ratings_1.txt" "$DATA/ratings_2.txt" \
  "$OUT/task3.txt"

echo "Task 4 - average rating by age group per movie..."
spark-submit --master local[*] --class task4.main "$JAR" \
  "$DATA/movies.txt" "$DATA/users.txt" "$DATA/ratings_1.txt" "$DATA/ratings_2.txt" \
  "$OUT/task4.txt"

echo "Task 5 - average rating by occupation..."
spark-submit --master local[*] --class task5.main "$JAR" \
  "$DATA/users.txt" "$DATA/occupation.txt" "$DATA/ratings_1.txt" "$DATA/ratings_2.txt" \
  "$OUT/task5.txt"

echo "Task 6 - average rating by year..."
spark-submit --master local[*] --class task6.main "$JAR" \
  "$DATA/ratings_1.txt" "$DATA/ratings_2.txt" \
  "$OUT/task6.txt"

echo "Done. Reports written to: $OUT"
