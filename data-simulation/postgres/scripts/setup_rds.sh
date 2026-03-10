#!/bin/bash
# Usage: bash setup_rds.sh <RDS_ENDPOINT>

RDS_HOST=$1
RDS_USER="postgres"
DATA_DIR="$HOME/other/Student_Performance/data-simulation/postgres/data"
INIT_SQL="$HOME/other/Student_Performance/data-simulation/postgres/init.sql"

if [ -z "$RDS_HOST" ]; then
    echo "Please provide your RDS endpoint: bash setup_rds.sh <RDS_ENDPOINT>"
    exit 1
fi

read -s -p "Enter RDS password: " PGPASSWORD
echo ""
export PGPASSWORD

echo "Creating database..."
psql -h $RDS_HOST -U $RDS_USER -d postgres -c "CREATE DATABASE student_performance;" || exit 1

echo "Creating tables..."
psql -h $RDS_HOST -U $RDS_USER -d student_performance -f $INIT_SQL || exit 1

echo "Importing data..."

import_table() {
    echo "  $1..."
    psql -h $RDS_HOST -U $RDS_USER -d student_performance \
        -c "\COPY $1($3) FROM '$DATA_DIR/$2' DELIMITER ',' CSV HEADER;"
}

import_table "academic_years"     "academic_years.csv"     "academic_year_id, start_year, end_year, start_date, end_date"
import_table "departments"        "department.csv"          "dept_code, division, name, office_number, building_code, blurb"
import_table "degree_names"       "degree_names.csv"        "dept_code, department, major, degree_name"
import_table "students"           "all_students.csv"        "name, phone, address, gender, student_id, email"
import_table "faculty"            "instructor.csv"          "instructor_code, first_name, last_name, dept_code, phone, email, office_number, building_code, status, terminal_degree, institution"
import_table "courses"            "course.csv"              "course_code, title, description, dept_code, credits, pre_reqs, core_area, inquiry_area, recommendation"
import_table "enrollment"         "enrollment.csv"          "student_id, course_code, semester, is_taking, grade"
import_table "evaluations"        "evaluations.csv"         "student_id, course_code, evaluation, weight, score"
import_table "dropouts"           "dropouts.csv"            "student_id, dropout_year"
import_table "graduations"        "graduations.csv"         "student_id, dept_code, graduation_year"
import_table "leave_of_absence"   "leave_of_absence.csv"    "student_id, loa_year, return_year"
import_table "student_enrollment" "student_enrollment.csv"  "student_id, academic_year, year, major"

echo "Done. Connection: postgresql://postgres@$RDS_HOST/student_performance"