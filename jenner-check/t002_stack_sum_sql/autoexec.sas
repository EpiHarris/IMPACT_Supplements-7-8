/* cap input rows for the captured run */
options obs=100;

/* Mock beneficiary-level dose1/booster table, standing in for the
   restricted CMS Medicare claims extract the original macro reads
   (stack.agg_dose1_booster_1_100 in 03_kc_stack_and_sum.sas). Column
   shape mirrors the source enough to exercise the percentage-by-county
   PROC SQL logic: bid_cwb_5 (beneficiary id), county/state for each of
   dose_1 and booster, manufacturer, and in-study flags. */
data agg_dose1_booster;
    length bid_cwb_5 $10 county_dose_1 $5 state_dose_1 $2 dose_1 $10
           county_booster $5 state_booster $2 booster $10;
    input bid_cwb_5 $ county_dose_1 $ state_dose_1 $ dose_1 $ instudy_dose_1
          county_booster $ state_booster $ booster $ instudy_booster;
    datalines;
B0001 10001 DE pfizer 1 10001 DE pfizer 1
B0002 10001 DE pfizer 1 10001 DE moderna 1
B0003 10001 DE moderna 1 10001 DE . 0
B0004 10003 DE moderna 1 10003 DE moderna 1
B0005 10003 DE pfizer 1 10003 DE pfizer 1
B0006 24001 MD pfizer 1 24001 MD . 0
B0007 24001 MD moderna 1 24001 MD moderna 1
B0008 24001 MD moderna 1 24001 MD moderna 1
B0009 36001 NY pfizer 1 36001 NY pfizer 1
B0010 36001 NY pfizer 1 36001 NY pfizer 1
;
run;
