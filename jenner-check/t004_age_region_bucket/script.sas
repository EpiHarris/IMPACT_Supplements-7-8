/* Adapted from "County-level variation in mRNA vaccines/03_kc_stack_and_sum.sas"
   (the age-category and Census-region derivation inside the `stacks` branch
   of the %stacking macro). The original runs against
   stack.n_agg_dose1_booster_1_100, a restricted CMS Medicare claims stack;
   this bundle keeps the exact age-bucket and region-bucket logic against a
   small synthetic beneficiary-level table carrying the same age_dose_1 /
   age_booster / f_state_final / b_state_final columns. */

data agg;
    set have;

    if age_dose_1 = . then age_cat_dose_1 = .;
    if age_dose_1 < 66 then age_cat_dose_1 = 0;
    if age_dose_1 >= 66 and age_dose_1 < 70 then age_cat_dose_1 = 1;
    if age_dose_1 >= 70 and age_dose_1 < 75 then age_cat_dose_1 = 2;
    if age_dose_1 >= 75 and age_dose_1 < 80 then age_cat_dose_1 = 3;
    if age_dose_1 >= 80 and age_dose_1 < 85 then age_cat_dose_1 = 4;
    if age_dose_1 >= 85 and age_dose_1 < 90 then age_cat_dose_1 = 5;
    if age_dose_1 >= 90 then age_cat_dose_1 = 6;

    if age_booster = . then age_cat_booster = .;
    if age_booster < 66 then age_cat_booster = 0;
    if age_booster >= 66 and age_booster < 70 then age_cat_booster = 1;
    if age_booster >= 70 and age_booster < 75 then age_cat_booster = 2;
    if age_booster >= 75 and age_booster < 80 then age_cat_booster = 3;
    if age_booster >= 80 and age_booster < 85 then age_cat_booster = 4;
    if age_booster >= 85 and age_booster < 90 then age_cat_booster = 5;
    if age_booster >= 90 then age_cat_booster = 6;

    if missing(f_state_final) then region_dose_1 = .;
    if f_state_final in ("CT","ME","MA","NH","RI","VT","NJ","NY","PA") then region_dose_1 = 0; *Northeast;
    if f_state_final in ("IN","IL","MI","OH","WI","IA","KS","MN","MO","NE","ND","SD") then region_dose_1 = 1; *Midwest;
    if f_state_final in ("DE","DC","FL","GA","MD","NC","SC","VA","WV","AL","KY","MS","TN","AR","LA","OK","TX") then region_dose_1 = 2; *South;
    if f_state_final in ("AZ","CO","ID","NM","MT","UT","NV","WY","AK","CA","HI","OR","WA") then region_dose_1 = 3; *West;
    if f_state_final in ("PR","TR","EX") then region_dose_1 = 4; *Other territories;

    if missing(b_state_final) then region_booster = .;
    if b_state_final in ("CT","ME","MA","NH","RI","VT","NJ","NY","PA") then region_booster = 0; *Northeast;
    if b_state_final in ("IN","IL","MI","OH","WI","IA","KS","MN","MO","NE","ND","SD") then region_booster = 1; *Midwest;
    if b_state_final in ("DE","DC","FL","GA","MD","NC","SC","VA","WV","AL","KY","MS","TN","AR","LA","OK","TX") then region_booster = 2; *South;
    if b_state_final in ("AZ","CO","ID","NM","MT","UT","NV","WY","AK","CA","HI","OR","WA") then region_booster = 3; *West;
    if b_state_final in ("PR","TR","EX") then region_booster = 4; *Other territories;

    if region_dose_1 = 4 or region_booster = 4 then delete;
run;

proc freq data=agg;
    tables age_cat_dose_1 region_dose_1 / missing;
run;

proc print data=agg;
    var bid_cwb_5 age_dose_1 age_cat_dose_1 f_state_final region_dose_1 age_booster age_cat_booster b_state_final region_booster;
run;
