# Scan figures per query and layout (local-1797412991154)

Input bytes and rows are what the scan stages read (the history server's stage input), summed over the stages of each query run; the figure is the median across repetitions, with the range in brackets. Tasks = tasks of the scan stages.

| Query | Layout | Reps | MB read (median) | MB range | Rows read (median) | Scan tasks (median) |
|---|---|---:|---:|---|---:|---:|
| q1 | days | 5 | 0.6 | 0.6 to 0.6 | 759,730 | 23 |
| q1 | days_category | 5 | 1.9 | 1.9 to 1.9 | 759,730 | 90 |
| q1 | days_sorted | 5 | 0.5 | 0.5 to 0.5 | 759,730 | 23 |
| q1 | months | 5 | 0.7 | 0.7 to 0.7 | 774,684 | 1 |
| q2 | days | 5 | 6.2 | 6.2 to 6.2 | 759,730 | 23 |
| q2 | days_category | 5 | 0.5 | 0.5 to 0.5 | 267,536 | 23 |
| q2 | days_sorted | 5 | 6.2 | 6.2 to 6.2 | 759,730 | 23 |
| q2 | months | 5 | 0.9 | 0.9 to 0.9 | 774,684 | 1 |
| q3 | days | 5 | 0.0 | 0.0 to 0.0 | 56,603 | 2 |
| q3 | days_category | 5 | 0.1 | 0.1 to 0.1 | 56,603 | 7 |
| q3 | days_sorted | 5 | 0.0 | 0.0 to 0.0 | 56,603 | 2 |
| q3 | months | 5 | 0.7 | 0.7 to 0.7 | 256,672 | 1 |
