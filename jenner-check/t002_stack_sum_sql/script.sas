/* Adapted from "County-level variation in mRNA vaccines/03_kc_stack_and_sum.sas"
   (the %stacking macro's `summs` branch). The original builds county-level
   dose-1 / booster vaccination percentages by manufacturer from a restricted
   CMS Medicare claims extract (stack.agg_dose1_booster_1_100). That extract
   isn't available here, so this bundle keeps the three-way PROC SQL
   aggregation exactly as written -- county/state totals, per-manufacturer
   counts via correlated subqueries, and the final percentage join -- against
   a small synthetic beneficiary-level table with the same shape
   (bid_cwb_5, county_dose_1, state_dose_1, dose_1, instudy_dose_1). */

proc sql;
    create table percentages_dose_1 as
    select
        a.county_dose_1,
        a.state_dose_1,
        n_pfi_dose_1,
        n_mod_dose_1,
        tot_dose_1,
        n_pfi_dose_1 / tot_dose_1 as pct_pfi_dose_1,
        n_mod_dose_1 / tot_dose_1 as pct_mod_dose_1
    from
        (select county_dose_1, state_dose_1,
                count(distinct bid_cwb_5) as tot_dose_1
         from agg_dose1_booster
         where instudy_dose_1 = 1
         group by county_dose_1, state_dose_1) as a

        left join
        (select county_dose_1, state_dose_1,
                count(distinct bid_cwb_5) as n_pfi_dose_1
         from agg_dose1_booster
         where dose_1 = "pfizer" and instudy_dose_1 = 1
         group by county_dose_1, state_dose_1) as b
        on a.county_dose_1 = b.county_dose_1 and a.state_dose_1 = b.state_dose_1

        left join
        (select county_dose_1, state_dose_1,
                count(distinct bid_cwb_5) as n_mod_dose_1
         from agg_dose1_booster
         where dose_1 = "moderna" and instudy_dose_1 = 1
         group by county_dose_1, state_dose_1) as c
        on a.county_dose_1 = c.county_dose_1 and a.state_dose_1 = c.state_dose_1;
quit;

proc sql;
    create table percentages_booster as
    select
        a.county_booster,
        a.state_booster,
        n_pfi_booster,
        n_mod_booster,
        tot_booster,
        n_pfi_booster / tot_booster as pct_pfi_booster,
        n_mod_booster / tot_booster as pct_mod_booster
    from
        (select county_booster, state_booster,
                count(distinct bid_cwb_5) as tot_booster
         from agg_dose1_booster
         where instudy_booster = 1
         group by county_booster, state_booster) as a

        left join
        (select county_booster, state_booster,
                count(distinct bid_cwb_5) as n_pfi_booster
         from agg_dose1_booster
         where booster = "pfizer" and instudy_booster = 1
         group by county_booster, state_booster) as b
        on a.county_booster = b.county_booster and a.state_booster = b.state_booster

        left join
        (select county_booster, state_booster,
                count(distinct bid_cwb_5) as n_mod_booster
         from agg_dose1_booster
         where booster = "moderna" and instudy_booster = 1
         group by county_booster, state_booster) as c
        on a.county_booster = c.county_booster and a.state_booster = c.state_booster;
quit;

proc sql;
    create table pct_overall as
    select
        coalesce(x.county_dose_1, y.county_booster) as county,
        coalesce(x.state_dose_1, y.state_booster)     as state,
        pct_pfi_dose_1,
        pct_pfi_booster,
        pct_mod_dose_1,
        pct_mod_booster,
        tot_dose_1,
        tot_booster,
        n_pfi_dose_1,
        n_pfi_booster,
        n_mod_dose_1,
        n_mod_booster
    from percentages_dose_1 as x full join percentages_booster as y
        on x.county_dose_1 = y.county_booster and x.state_dose_1 = y.state_booster;
quit;

proc print data=pct_overall; run;
