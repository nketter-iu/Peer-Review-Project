from pyspark.sql import SparkSession
import re


# Create Spark Session

spark = SparkSession.builder.appName("GCode").master("local[*]").getOrCreate()


# Machine Profiles
# Machine 1 is the default/original setup

machine_profiles = {
    "1": {
        "name": "Haas Machine 1",
        "tool": "T1",
        "rpm": "S10000"
    },
    "2": {
        "name": "Haas Machine 2",
        "tool": "T3",
        "rpm": "S8000"
    },
    "3": {
        "name": "Haas Machine 3",
        "tool": "T5",
        "rpm": "S12000"
    }
}


# Master G-code Programs
# Stored centrally like a cloud repository

gcode_programs = {

    "1": [
        "%",
        "O1 (Example Program for part 1) ;",
        "T1 M06 (Tool T# Select - 0.5 Endmill) ;",
        "G00 G90 G40 G49 G54 X1 Y1; (Safe Start, Starts at X1,Y1) ;",
        "S10000 M03 (Starts at #RPM) ;",
        "M30 (End Program) ;",
        "%"
    ],

    "2": [
        "%",
        "O2 (Example Program for part 2) ;",
        "T1 M06 (Tool T# Select - 0.5 Endmill) ;",
        "G00 G90 G40 G49 G54 X1 Y1; (Safe Start, Starts at X1,Y1) ;",
        "S10000 M03 (Starts at #RPM) ;",
        "M30 (End Program) ;",
        "%"
    ]
}


# User selects part number

print("Available Part Programs:")
print("1 - Part 1")
print("2 - Part 2")

part_selection = input("Enter Part Number (1 or 2 for prototype): ")

if part_selection not in gcode_programs:
    print("Invalid part number. Defaulting to Part 1.")
    part_selection = "1"

selected_program = gcode_programs[part_selection]


# User selects Haas machine

print("\nSelect Haas Machine:")
print("1 - Haas Machine 1")
print("2 - Haas Machine 2")
print("3 - Haas Machine 3")

machine_selection = input("Enter Machine Number (1 ,2, or 3): ")

if machine_selection not in machine_profiles:
    print("Invalid machine selection. Defaulting to Machine 1.")
    machine_selection = "1"

selected_machine = machine_profiles[machine_selection]

new_tool = selected_machine["tool"]
new_rpm = selected_machine["rpm"]


# Convert G-code program into Spark RDD

gcode_rdd = spark.sparkContext.parallelize(selected_program)


# Function to modify G-code

def adapt_gcode(line):

    # Replace tool number
    line = re.sub(r"\bT1\b", new_tool, line)

    # Replace spindle speed
    line = re.sub(r"\bS10000\b", new_rpm, line)

    return line


# Apply Spark Transformation

modified_rdd = gcode_rdd.map(adapt_gcode)

# Collect modified program
final_program = modified_rdd.collect()


# Display Results

print("\n--------------------------------")
print("Selected Part:", part_selection)
print("Selected Machine:", selected_machine["name"])
print("--------------------------------")
print("Modified G-code Program:\n")

for line in final_program:
    print(line)


# Save Modified Program

output_filename = f"Part{part_selection}_Machine{machine_selection}.nc"

with open(output_filename, "w") as file:
    for line in final_program:
        file.write(line + "\n")

print("\nModified program saved as:", output_filename)


# Stop Spark Session

spark.stop()
