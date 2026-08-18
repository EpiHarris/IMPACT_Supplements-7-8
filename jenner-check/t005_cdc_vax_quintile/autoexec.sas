/* cap input rows for the captured run */
options obs=100;

/* Mock county-level Medicare-vs-CDC vaccination penetration ratios,
   standing in for cdc._3_pct_w_tot_medi in 07_total_cdc_vax.sas (built
   there from a join of restricted CMS claims against the CDC's public
   COVID-19 county vaccination feed). */
data have;
    length county $5 state $2;
    input county $ state $ pct_cdc;
    datalines;
10001 DE 0.65
10003 DE 0.15
24001 MD 0.42
24003 MD 0.08
36001 NY 0.55
36005 NY 0.30
42001 PA 0.12
42003 PA 0.75
;
run;
