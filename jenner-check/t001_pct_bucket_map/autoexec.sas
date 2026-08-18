/* cap input rows for the captured run */
options obs=100;

/* Mock county-level dose-1 vaccination percentages, standing in for the
   restricted CMS Medicare claims aggregate the original script reads
   (stack.pct_overall / the `have` dataset in generic_map_code.sas). Column
   shape mirrors the source: county FIPS, state abbrev, and Moderna/Pfizer
   dose-1 uptake percentages used to bucket counties for the choropleth. */
data have;
    length county $5 state $2;
    input county $ state $ pct_mod_dose_1 pct_pfi_dose_1;
    datalines;
10001 DE 0.92 0.05
10003 DE 0.65 0.30
24001 MD 0.40 0.55
24003 MD 0.10 0.72
36001 NY 0.50 0.20
36005 NY 0.15 0.91
42001 PA 0.05 0.60
;
run;
