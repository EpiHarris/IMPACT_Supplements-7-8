/* Adapted from "County-level variation in mRNA vaccines/07_total_cdc_vax.sas".
   The original derives county-level Medicare vaccination penetration
   (pct_cdc = tot_dose_1 / ADMINISTERED_DOSE1_RECIP_65PLUS) by joining a
   restricted CMS Medicare claims summary against the CDC's public
   COVID-19 County-level vaccination dataset, then buckets counties into
   three coverage bands from PROC UNIVARIATE percentiles. This bundle keeps
   the percentile-derived tercile bucketing exactly as written, against a
   small synthetic county-level penetration table (the CDC vaccination
   feed itself is public but not embedded here). */

proc univariate noprint data=have;
    var pct_cdc;
    output out=quintiles pctlpts=10 20 50 pctlpre=pct;
run;

data _null_;
    set quintiles;
    call symput('q1', pct10);
    call symput('q2', pct20);
    call symput('q3', pct50);
run;

data classified;
    set have;
    if pct_cdc = . then x_quint = .;
    else if pct_cdc le .20 then x_quint = 1;
    else if pct_cdc gt .20 and pct_cdc le .50 then x_quint = 2;
    else if pct_cdc gt .50 then x_quint = 3;
run;

proc means data=classified missing;
    class x_quint;
    var pct_cdc;
run;

proc print data=classified; run;
