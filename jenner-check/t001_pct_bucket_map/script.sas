/* Adapted from "County-level variation in mRNA vaccines/generic_map_code.sas"
   (also mirrored in 04_kc_dose_1_map.sas / 04a_kc_booster_map.sas).
   The original reads a county-level vaccine-percentage dataset built
   upstream from restricted CMS Medicare claims, buckets each county into
   one of eight Moderna/Pfizer dose-1 uptake tiers, builds an HTML tooltip
   string for the eventual choropleth, then joins the result against the
   SAS-supplied mapsgfk.us_counties map library before rendering with
   PROC GMAP. Neither the claims extract nor mapsgfk are available here
   (mapsgfk is a SAS/GRAPH map library not bundled with this engine), so
   this bundle keeps the pct_bucket classification and my_html tooltip
   construction -- the actual epidemiological categorization logic -- run
   against a small hand-built sample of county-level Pfizer/Moderna dose-1
   percentages. The gproject/gmap/ODS HTML rendering steps are SAS/GRAPH
   output and are not part of this bundle. */

data want;
    length id $15;
    set have;
    fips_final = county;
    id = 'US-' || trim(left(fips_final));
    length my_html $200;

    if pct_mod_dose_1 ge .90 then pct_bucket = 1;
    else if pct_mod_dose_1 ge .70 and pct_mod_dose_1 lt .90 then pct_bucket = 2;
    else if pct_mod_dose_1 gt .50 and pct_mod_dose_1 lt .70 then pct_bucket = 3;
    else if pct_mod_dose_1 eq .50 then pct_bucket = 4;
    else if pct_pfi_dose_1 gt .50 and pct_pfi_dose_1 lt .70 then pct_bucket = 5;
    else if pct_pfi_dose_1 ge .70 and pct_pfi_dose_1 lt .90 then pct_bucket = 6;
    else if pct_pfi_dose_1 ge .90 then pct_bucket = 7;
    else if pct_bucket = . then pct_bucket = 8;

    my_html = 'title=' || quote(trim(left(catt(state, '-', fips_final))) || '0d'x ||
        "Moderna: " || put(pct_mod_dose_1, percentn7.1) || '0d'x ||
        "Pfizer: " || put(pct_pfi_dose_1, percentn7.1));
run;

proc freq data=want;
    tables pct_bucket;
run;

proc print data=want;
    var state fips_final pct_mod_dose_1 pct_pfi_dose_1 pct_bucket;
run;
