/* cap input rows for the captured run */
options obs=100;

/* Mock beneficiary-level ages and post-dose-1/booster state codes, standing
   in for the restricted CMS Medicare claims stack
   (stack.n_agg_dose1_booster_1_100) that 03_kc_stack_and_sum.sas reads. */
data have;
    length bid_cwb_5 $10 f_state_final $2 b_state_final $2;
    input bid_cwb_5 $ age_dose_1 f_state_final $ age_booster b_state_final $;
    datalines;
B0001 64 NY 64 NY
B0002 67 CA 67 CA
B0003 72 TX 73 TX
B0004 77 IL .  .
B0005 82 MA 83 MA
B0006 88 WA 88 WA
B0007 93 PR 93 PR
B0008 .  .  69 OH
;
run;
