# Scan figures per query and layout (local-1797413873527)

Input bytes and rows are what the scan stages read (the history server's stage input), summed over the stages of each query run; the figure is the median across repetitions, with the range in brackets. Tasks = tasks of the scan stages.

| Query | Layout | Reps | MB read (median) | MB range | Rows read (median) | Scan tasks (median) |
|---|---|---:|---:|---|---:|---:|
| q1 | category | 5 | 0.0 | 0.0 to 0.0 | 5,089,479 | 4 |
| q1 | days | 5 | 0.6 | 0.6 to 0.6 | 759,730 | 23 |
| q2 | category | 5 | 0.0 | 0.0 to 0.0 | 1,936,009 | 1 |
| q2 | days | 5 | 6.2 | 6.2 to 6.2 | 759,730 | 23 |
| q3 | category | 5 | 0.0 | 0.0 to 0.0 | 5,089,479 | 4 |
| q3 | days | 5 | 0.0 | 0.0 to 0.0 | 56,603 | 2 |
