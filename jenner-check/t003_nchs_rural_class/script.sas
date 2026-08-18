/* Adapted from "County-level variation in mRNA vaccines/05_kc_rurals.sas".
   The original merges county-level vaccination percentages (built from
   restricted CMS Medicare claims) against the NCHS 2013 Urban-Rural
   Classification Scheme via a hash-object county/state lookup, then maps
   the numeric NCHS code_2013 onto its six-level urbanicity label. That
   merge depends on data not present in this repo, so this bundle keeps the
   NCHS code-to-label mapping -- the actual classification logic from
   05_kc_rurals.sas -- against a small synthetic table of county-level
   records already carrying an NCHS code_2013 value. */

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

data classified;
    set have;
    length class $25;
    if code_2013 = 1 then class = "Large central metro";
    if code_2013 = 2 then class = "Large fringe metro";
    if code_2013 = 3 then class = "Medium metro";
    if code_2013 = 4 then class = "Small metro";
    if code_2013 = 5 then class = "Micropolitan";
    if code_2013 = 6 then class = "Non-core";
run;

proc freq data=classified;
    tables class;
run;

proc print data=classified; run;
