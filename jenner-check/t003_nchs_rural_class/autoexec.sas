/* cap input rows for the captured run */
options obs=100;

/* Mock county-level records already carrying an NCHS 2013 Urban-Rural
   Classification code, standing in for the merge output in
   05_kc_rurals.sas (rural.pct_overall_w_rural), whose upstream hash join
   against the restricted CMS Medicare claims stack isn't reproducible
   here. code_2013 is the NCHS's own six-level scheme (1=large central
   metro ... 6=non-core/most rural). */
data have;
    length county $5 state $2;
    input county $ state $ code_2013;
    datalines;
10001 DE 2
10003 DE 4
24001 MD 1
24003 MD 6
36001 NY 1
36005 NY 5
42001 PA 3
42003 PA 6
;
run;
