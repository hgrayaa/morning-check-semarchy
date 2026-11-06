package com.cdh.monitoring;

import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.TimerTrigger;

import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.ZoneId;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Morning Check – Semarchy xDM (Java Azure Function)
 *
 * Sections included (validated):
 *  - Jobs & Integration (mta_integ_batch)
 *  - Volume & Activity (Golden + errors + loads + golden by status)
 *  - Matching & Survivorship (DU_ACCOUNT + b_matchrule)
 *  - Data Notifications (mta_data_notif + mta_data_notif_log)
 *
 * Notes:
 *  - Adjust schema/table names if your DataLocation schema differs.
 *  - Ensure DbUtil.query() returns List<Map<String,Object>> and toHtmlTable() renders it.
 */
public class MorningCheckFunction {
    private static final String MONITORING_TIMEZONE = getenv("MONITORING_TIMEZONE", "Europe/Paris");
    private static final boolean SKIP_WEEKEND = Boolean.parseBoolean(getenv("SKIP_WEEKEND", "true"));

    // ✅ Scheduling:
    //   - Production example: "0 30 7 * * *"  (07:30 UTC)
    //   - Quick test:         "0 */5 * * * *" (every 5 minutes)
    private static final String CRON = "0 30 7 * * *";

    // ---------- A) Jobs & Integration ----------
    private static final String SQL_JOBS_STATUS_COUNTS_24H = """
        select
          coalesce(mib.status,'(null)') as status,
          count(*) as nb
        from semarchy_repository.mta_integ_batch mib
        where mib.upddate >= now() - interval '24 hours'
        group by coalesce(mib.status,'(null)')
        order by nb desc;
        """;

    private static final String SQL_JOBS_STATUS_BY_DATALOC_24H = """
        select
          mdl."name" as datalocation,
          mib.status,
          count(*) as nb
        from semarchy_repository.mta_integ_batch mib
        join semarchy_repository.mta_data_location mdl
          on mdl."uuid" = mib.o_datalocation
        where mib.upddate >= now() - interval '24 hours'
        group by mdl."name", mib.status
        order by mdl."name", nb desc;
        """;

    private static final String SQL_JOBS_LAST_GLOBAL = """
        select
          mdl."name" as datalocation,
          mib.upddate,
          mib.status,
          mib.job_name,
          mib.batchid,
          left(coalesce(mib.job_message,''),400) as job_message
        from semarchy_repository.mta_integ_batch mib
        join semarchy_repository.mta_data_location mdl
          on mdl."uuid" = mib.o_datalocation
        order by mib.upddate desc
        limit 1;
        """;

    private static final String SQL_JOBS_LAST_PER_DATALOC = """
        select *
        from (
          select
            mdl."name" as datalocation,
            mib.upddate,
            mib.status,
            mib.job_name,
            mib.batchid,
            left(coalesce(mib.job_message,''),200) as job_message,
            row_number() over (partition by mdl."name" order by mib.upddate desc) as rn
          from semarchy_repository.mta_integ_batch mib
          join semarchy_repository.mta_data_location mdl
            on mdl."uuid" = mib.o_datalocation
        ) x
        where x.rn = 1
        order by x.upddate desc;
        """;

    // Thresholds (minutes/hours) can be configured via App Settings if you want
    private static final int ENGINE_STOPPED_HOURS = Integer.parseInt(getenv("ENGINE_STOPPED_HOURS", "8"));

    private static String sqlEngineProbablyStoppedOverXHours(int hours) {
        return """
            select max(upddate) as last_batch_execution,
                   now() - max(upddate) as age,
                   case when max(upddate) is null then 'NO_BATCH_FOUND'
                        else 'ENGINE_PROBABLY_STOPPED' end as engine_status
            from semarchy_repository.mta_integ_batch
            having max(upddate) is null
                or max(upddate) < now() - (%d * interval '1 hour');
            """.formatted(hours);
    }

    private static final int STUCK_MINUTES = Integer.parseInt(getenv("STUCK_MINUTES", "60"));
    private static final int BLOCKED_HOURS = Integer.parseInt(getenv("BLOCKED_HOURS", "24"));

    private static String sqlJobsRunningPendingOverXMin(int minutes) {
        return """
            select
              mdl."name" as datalocation,
              mib.job_name,
              mib.status,
              mib.upddate,
              now() - mib.upddate as running_since,
              mib.batchid
            from semarchy_repository.mta_integ_batch mib
            join semarchy_repository.mta_data_location mdl
              on mdl."uuid" = mib.o_datalocation
            where mib.status in ('RUNNING','PENDING')
              and mib.upddate < now() - interval '%d minutes'
            order by mib.upddate asc;
            """.formatted(minutes);
    }

    private static String sqlJobsBlockedNotDoneOverXHours(int hours) {
        return """
            select
              mdl."name" as datalocation,
              mib.job_name,
              mib.status,
              mib.upddate,
              now() - mib.upddate as age,
              mib.batchid,
              left(coalesce(mib.job_message,''),400) as job_message
            from semarchy_repository.mta_integ_batch mib
            join semarchy_repository.mta_data_location mdl
              on mdl."uuid" = mib.o_datalocation
            where mib.status = 'ERROR'
              and mib.upddate > now() - interval '%d hours'
            order by mib.upddate asc;
            """.formatted(hours);
    }

    private static final String SQL_JOBS_FAILED_DETAILS_24H = """
        select
          mdl."name" as datalocation,
          mib.upddate,
          mib.status,
          mib.job_name,
          mib.batchid,
          left(coalesce(mib.job_message,''), 700) as job_message
        from semarchy_repository.mta_integ_batch mib
        join semarchy_repository.mta_data_location mdl
          on mdl."uuid" = mib.o_datalocation
        where mib.upddate >= now() - interval '24 hours'
          and mib.status in ('FAILED','ERROR','SUSPENDED')
        order by mib.upddate desc;
        """;

    // ---------- C) Volume & Activity (Account data location – adapt schema/table if needed) ----------
    private static final String SQL_GOLDEN_CREATED_24H = """
        select count(*) as golden_created_24h
        from semarchy_data_location_account.md_account
        where b_credate >= now() - interval '24 hours';
        """;

    private static final String SQL_GOLDEN_UPDATED_24H = """
        select count(*) as golden_updated_24h
        from semarchy_data_location_account.md_account
        where b_upddate >= now() - interval '24 hours';
        """;

    private static final String SQL_RECORDS_IN_ERROR_24H = """
        select count(*) as records_in_error_24h
        from semarchy_data_location_account.sd_account
        where b_credate >= now() - interval '24 hours'
          and b_error_status is not null;
        """;

    private static final String SQL_LOADS_24H = """
        select count(*) as loads_24h
        from semarchy_repository.mta_integ_batch
        where upddate >= now() - interval '24 hours';
        """;

    // b_pubid is not a business status; preserve this legacy breakdown but cap its email footprint.
    private static final String SQL_GOLDEN_BY_STATUS = """
        select
          b_pubid,
          count(*) as nb
        from semarchy_data_location_account.md_account
        group by b_pubid
        order by nb desc
        limit 20;
        """;

    // ---------- Matching & Survivorship (DU_ACCOUNT + b_matchrule) ----------
    private static final String SQL_MATCH_SUSPECTS_BY_RULE_24H = """
        select
          b_matchrule as match_rule,
          count(*) as suspects_24h
        from semarchy_data_location_account.du_account
        where b_credate >= now() - interval '24 hours'
        group by b_matchrule
        order by suspects_24h desc;
        """;

    // Requires DU_ACCOUNT having b_groupid. If not present in your DU table, remove this query.
    private static final String SQL_MATCH_GROUPS_BY_RULE_24H = """
        select
          b_matchrule as match_rule,
          count(distinct b_matchscore) as distinct_match_scores,
          count(*) as suspects
        from semarchy_data_location_account.du_account
        where b_credate >= now() - interval '24 hours'
        group by b_matchrule
        order by suspects desc;
        """;

    private static final String SQL_MATCH_SUSPECTS_TOTAL_BY_RULE = """
        select
          b_matchrule as match_rule,
          count(*) as suspects_total
        from semarchy_data_location_account.du_account
        group by b_matchrule
        order by suspects_total desc;
        """;

    // ---------- Data Notifications (mta_data_notif + mta_data_notif_log) ----------
    private static final String SQL_NOTIF_LAST_GLOBAL = """
        select
          dn."name" as notif_name,
          dnl.execution_status,
          coalesce(dnl."timestamp", dnl.upddate, dnl.credate) as event_ts,
          dnl.attempt_count,
          dnl.record_count,
          dnl.message_count,
          dnl.query_duration,
          dnl.sending_duration,
          left(coalesce(dnl.error_message,''),600) as error_message
        from semarchy_repository.mta_data_notif_log dnl
        left join semarchy_repository.mta_data_notif dn
          on dn."uuid" = dnl.r_datanotif
        order by coalesce(dnl."timestamp", dnl.upddate, dnl.credate) desc
        limit 1;
        """;

    private static final String SQL_NOTIF_LAST_PER_NOTIF = """
        select *
        from (
          select
            dn."name" as notif_name,
            dnl.execution_status,
            coalesce(dnl."timestamp", dnl.upddate, dnl.credate) as event_ts,
            dnl.attempt_count,
            dnl.record_count,
            dnl.message_count,
            dnl.query_duration,
            dnl.sending_duration,
            left(coalesce(dnl.error_message,''),400) as error_message,
            row_number() over (
              partition by dn."uuid"
              order by coalesce(dnl."timestamp", dnl.upddate, dnl.credate) desc
            ) as rn
          from semarchy_repository.mta_data_notif dn
          left join semarchy_repository.mta_data_notif_log dnl
            on dnl.r_datanotif = dn."uuid"
        ) x
        where rn = 1
        order by event_ts desc nulls last;
        """;

    private static final String SQL_NOTIF_STATUS_COUNTS_24H = """
        select
          coalesce(dnl.execution_status,'(null)') as execution_status,
          count(*) as nb
        from semarchy_repository.mta_data_notif_log dnl
        where coalesce(dnl."timestamp", dnl.upddate, dnl.credate) >= now() - interval '24 hours'
        group by coalesce(dnl.execution_status,'(null)')
        order by nb desc;
        """;

    private static final String SQL_NOTIF_ERRORS_24H = """
        select
          dn."name" as notif_name,
          dnl.execution_status,
          coalesce(dnl."timestamp", dnl.upddate, dnl.credate) as event_ts,
          dnl.attempt_count,
          dnl.record_count,
          dnl.message_count,
          left(coalesce(dnl.error_message,''),800) as error_message
        from semarchy_repository.mta_data_notif_log dnl
        join semarchy_repository.mta_data_notif dn
          on dn."uuid" = dnl.r_datanotif
        where coalesce(dnl."timestamp", dnl.upddate, dnl.credate) >= now() - interval '24 hours'
          and (
            dnl.execution_status in ('FAILED','ERROR','SUSPENDED')
            or dnl.error_message is not null
          )
        order by event_ts desc;
        """;



    // Rolling 24-hour snapshot. Counts represent activity/events, not necessarily active incidents.
    private static final String SQL_DAILY_SNAPSHOT = """
        select
          (select count(*) from semarchy_data_location_account.md_account
             where b_credate >= now() - interval '24 hours') as golden_created,
          (select count(*) from semarchy_data_location_account.md_account
             where b_upddate >= now() - interval '24 hours') as golden_updated,
          (select count(*) from semarchy_data_location_account.sd_account
             where b_credate >= now() - interval '24 hours'
               and b_error_status is not null) as rejected,
          (select count(*) from semarchy_data_location_account.du_account
             where b_credate >= now() - interval '24 hours') as suspects,
          (select count(*) from semarchy_repository.mta_integ_batch
             where upddate >= now() - interval '24 hours'
               and status in ('FAILED','ERROR','SUSPENDED')) as job_errors,
          (select count(*) from semarchy_repository.mta_integ_batch
             where upddate >= now() - interval '24 hours') as job_total,
          (select count(*) from semarchy_repository.mta_data_notif_log
             where coalesce("timestamp",upddate,credate) >= now() - interval '24 hours'
               and execution_status in ('FAILED','ERROR','SUSPENDED')) as notif_errors,
          (select count(*) from semarchy_repository.mta_data_notif_log
             where coalesce("timestamp",upddate,credate) >= now() - interval '24 hours') as notif_total;
        """;

    // One query for the last 30 completed calendar days; the last 7 form the weekly dashboard.
    // Rejection and matching KPIs are proxies (SD_ACCOUNT errors and DU_ACCOUNT suspects).
    private static final String SQL_DAILY_TREND_30D = """
        with days as (
          select generate_series(
              (current_date - 30)::timestamp,
              (current_date - 1)::timestamp,
              interval '1 day'
          )::date as day
        ),
        gc as (
          select b_credate::date as day, count(*) as nb
          from semarchy_data_location_account.md_account
          where b_credate >= current_date - 30 and b_credate < current_date
          group by 1
        ),
        gu as (
          select b_upddate::date as day, count(*) as nb
          from semarchy_data_location_account.md_account
          where b_upddate >= current_date - 30 and b_upddate < current_date
          group by 1
        ),
        rej as (
          select b_credate::date as day, count(*) as nb
          from semarchy_data_location_account.sd_account
          where b_credate >= current_date - 30 and b_credate < current_date
            and b_error_status is not null
          group by 1
        ),
        matching as (
          select b_credate::date as day, count(*) as nb
          from semarchy_data_location_account.du_account
          where b_credate >= current_date - 30 and b_credate < current_date
          group by 1
        ),
        jobs as (
          select upddate::date as day,
                 count(*) as total,
                 count(*) filter (where status in ('FAILED','ERROR','SUSPENDED')) as errors
          from semarchy_repository.mta_integ_batch
          where upddate >= current_date - 30 and upddate < current_date
          group by 1
        ),
        notifs as (
          select coalesce("timestamp",upddate,credate)::date as day,
                 count(*) as total,
                 count(*) filter (
                    where execution_status in ('FAILED','ERROR','SUSPENDED')
                 ) as errors
          from semarchy_repository.mta_data_notif_log
          where coalesce("timestamp",upddate,credate) >= current_date - 30
            and coalesce("timestamp",upddate,credate) < current_date
          group by 1
        )
        select d.day,
               coalesce(gc.nb,0) as golden_created,
               coalesce(gu.nb,0) as golden_updated,
               coalesce(rej.nb,0) as rejected,
               coalesce(matching.nb,0) as suspects,
               coalesce(jobs.errors,0) as job_errors,
               coalesce(jobs.total,0) as job_total,
               coalesce(notifs.errors,0) as notif_errors,
               coalesce(notifs.total,0) as notif_total
        from days d
        left join gc       on gc.day = d.day
        left join gu       on gu.day = d.day
        left join rej      on rej.day = d.day
        left join matching on matching.day = d.day
        left join jobs     on jobs.day = d.day
        left join notifs   on notifs.day = d.day
        order by d.day;
        """;
    // Active issues: latest state per job and location / notification UUID.
    private static final String SQL_ACTIVE_JOB_ERRORS = """
        select datalocation,job_name,status,upddate,batchid,job_message from (
          select coalesce(mdl."name",'(unknown)') as datalocation,mib.job_name,mib.status,
                 mib.upddate,mib.batchid,left(coalesce(mib.job_message,''),400) as job_message,
                 row_number() over (partition by mib.o_datalocation,mib.job_name
                                    order by mib.upddate desc,mib.credate desc,mib.batchid desc) as rn
          from semarchy_repository.mta_integ_batch mib
          left join semarchy_repository.mta_data_location mdl on mdl."uuid"=mib.o_datalocation
        ) x where rn=1 and status in ('FAILED','ERROR','SUSPENDED') order by upddate desc;
        """;

    private static final String SQL_ACTIVE_NOTIF_ERRORS = """
        select notif_name,execution_status,event_ts,error_message from (
          select dn."name" as notif_name,dnl.execution_status,
                 coalesce(dnl."timestamp",dnl.upddate,dnl.credate) as event_ts,
                 left(coalesce(dnl.error_message,''),400) as error_message,
                 row_number() over (partition by dn."name"
                    order by coalesce(dnl."timestamp",dnl.upddate,dnl.credate) desc,
                             dnl.upddate desc,dnl.credate desc,dnl.uuid desc) as rn
          from semarchy_repository.mta_data_notif_log dnl
          join semarchy_repository.mta_data_notif dn on dn."uuid"=dnl.r_datanotif
        ) x where rn=1 and execution_status in ('FAILED','ERROR','SUSPENDED')
        order by event_ts desc;
        """;


    private static final int DETAIL_MAX_ROWS =
            Integer.parseInt(getenv("DETAIL_MAX_ROWS", "30"));

    private static final Locale FR = Locale.FRANCE;
    private static final DateTimeFormatter DATE_TIME_FORMAT =
            DateTimeFormatter.ofPattern("dd MMMM yyyy 'à' HH:mm", FR);
    private static final DateTimeFormatter SHORT_DAY_FORMAT =
            DateTimeFormatter.ofPattern("EEE dd", FR);
    private static final DateTimeFormatter SHORT_DATE_FORMAT =
            DateTimeFormatter.ofPattern("dd/MM", FR);

    private static final String NAVY = "#142440";
    private static final String TEXT = "#1B2B46";
    private static final String MUTED = "#75839B";
    private static final String BLUE = "#4B7CF5";
    private static final String TEAL = "#10B6A4";
    private static final String AMBER = "#E7A23B";
    private static final String PURPLE = "#9672E8";
    private static final String CORAL = "#EE6A69";
    private static final String PINK = "#E66CA4";

    /** A timer trigger runs daily at 07:30 UTC; the weekend test uses Europe/Paris. */
    @FunctionName("MorningCheckSemarchy")
    public void run(
            @TimerTrigger(name = "timerInfo", schedule = CRON) String timerInfo,
            final ExecutionContext context
    ) {
        var log = context.getLogger();
        log.info("MorningCheck START - timerInfo=" + timerInfo);

        try {
            ZonedDateTime currentTime = ZonedDateTime.now(ZoneId.of(MONITORING_TIMEZONE));
            DayOfWeek day = currentTime.getDayOfWeek();
            if (SKIP_WEEKEND && (day == DayOfWeek.SATURDAY || day == DayOfWeek.SUNDAY)) {
                log.info("MorningCheck ignored during weekend: " + currentTime);
                return;
            }

            String envName = getenv("ENV_NAME", "DEV");
            String dbHost = mustGet("DB_HOST");
            String dbPort = getenv("DB_PORT", "5432");
            String dbName = mustGet("DB_NAME");
            String dbUser = mustGet("DB_USER");
            String dbPass = mustGet("DB_PASS");

            String smtpHost = mustGet("SMTP_HOST");
            int smtpPort = Integer.parseInt(getenv("SMTP_PORT", "587"));
            String smtpUser = mustGet("SMTP_USER");
            String smtpPass = mustGet("SMTP_PASS");
            String mailFrom = mustGet("MAIL_FROM");
            String mailTo = mustGet("MAIL_TO");

            String jdbcUrl = "jdbc:postgresql://" + dbHost + ":" + dbPort + "/" + dbName
                    + "?sslmode=require";
            logDnsResolution(log, dbHost);

            // 1) The snapshot covers the last rolling 24 hours.
            List<Map<String, Object>> dailyRows =
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_DAILY_SNAPSHOT);
            if (!hasRows(dailyRows)) {
                throw new IllegalStateException("SQL_DAILY_SNAPSHOT did not return a row");
            }
            Map<String, Object> daily = dailyRows.get(0);

            // 2) The 7-day and 30-day dashboards use a single SQL scan for 30 full days.
            List<Map<String, Object>> trend30 =
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_DAILY_TREND_30D);
            if (trend30 == null || trend30.size() != 30) {
                throw new IllegalStateException("Expected 30 rows in SQL_DAILY_TREND_30D, got "
                        + (trend30 == null ? "null" : trend30.size()));
            }

            List<Map<String, Object>> activeJobs =
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_ACTIVE_JOB_ERRORS);
            List<Map<String, Object>> activeNotifs =
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_ACTIVE_NOTIF_ERRORS);
            List<Map<String, Object>> engineStopped =
                    DbUtil.query(jdbcUrl, dbUser, dbPass,
                            sqlEngineProbablyStoppedOverXHours(ENGINE_STOPPED_HOURS));

            // 3) Existing 24-hour technical tables, retained below the charts.
            Map<String, List<Map<String, Object>>> details24h = new LinkedHashMap<>();
            details24h.put("Jobs · Statuts sur 24 h",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_JOBS_STATUS_COUNTS_24H));
            details24h.put("Jobs · Statuts par DataLocation sur 24 h",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_JOBS_STATUS_BY_DATALOC_24H));
            details24h.put("Jobs · Historique des erreurs sur 24 h",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_JOBS_FAILED_DETAILS_24H));
            details24h.put("Jobs · Erreurs récentes (fenêtre " + BLOCKED_HOURS + " h)",
                    DbUtil.query(jdbcUrl, dbUser, dbPass,
                            sqlJobsBlockedNotDoneOverXHours(BLOCKED_HOURS)));
            details24h.put("Golden · Créations sur les 24 dernières heures",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_GOLDEN_CREATED_24H));
            details24h.put("Golden · Mises à jour sur les 24 dernières heures",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_GOLDEN_UPDATED_24H));
            details24h.put("Données · Rejets SD_ACCOUNT sur 24 h",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_RECORDS_IN_ERROR_24H));
            details24h.put("Intégration · Nombre de batches sur 24 h",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_LOADS_24H));
            details24h.put("Matching · Suspects par règle sur 24 h",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_MATCH_SUSPECTS_BY_RULE_24H));
            details24h.put("Matching · Scores de matching distincts par règle (24 h)",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_MATCH_GROUPS_BY_RULE_24H));
            details24h.put("Notifications · Statuts sur 24 h",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_NOTIF_STATUS_COUNTS_24H));
            details24h.put("Notifications · Historique des erreurs sur 24 h",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_NOTIF_ERRORS_24H));

            // 4) Latest-state / global technical tables, separate from 24-hour history.
            Map<String, List<Map<String, Object>>> currentState = new LinkedHashMap<>();
            currentState.put("Incidents actifs · Jobs (dernier état)", activeJobs);
            currentState.put("Incidents actifs · Notifications (dernier état)", activeNotifs);
            currentState.put("Moteur d'exécution · Inactivité de plus de "
                    + ENGINE_STOPPED_HOURS + " h (à vérifier)", engineStopped);
            currentState.put("Jobs · RUNNING / PENDING depuis plus de " + STUCK_MINUTES + " min",
                    DbUtil.query(jdbcUrl, dbUser, dbPass,
                            sqlJobsRunningPendingOverXMin(STUCK_MINUTES)));
            currentState.put("Jobs · Dernière exécution globale",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_JOBS_LAST_GLOBAL));
            currentState.put("Jobs · Dernière exécution par DataLocation",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_JOBS_LAST_PER_DATALOC));
            currentState.put("Notifications · Dernière exécution globale",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_NOTIF_LAST_GLOBAL));
            currentState.put("Notifications · Dernière exécution par notification",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_NOTIF_LAST_PER_NOTIF));
            currentState.put("Matching · Suspects par règle (état global)",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_MATCH_SUSPECTS_TOTAL_BY_RULE));
            currentState.put("Golden · Top 20 des valeurs b_pubid (état global)",
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_GOLDEN_BY_STATUS));

            boolean hasRed = hasRows(activeJobs) || hasRows(activeNotifs) || hasRows(engineStopped);
            String now = currentTime.format(DATE_TIME_FORMAT);
            String subject = (hasRed ? "[ALERT] " : "[OK] ")
                    + "Morning Check Semarchy xDM - " + envName + " - "
                    + currentTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"));
            String html = buildHtml(envName, now, daily, trend30, activeJobs, activeNotifs,
                    engineStopped, details24h, currentState);

            MailUtil.sendHtml(smtpHost, smtpPort, smtpUser, smtpPass,
                    mailFrom, mailTo, subject, html);
            log.info("MorningCheck OK - email sent; activeJobs=" + safeSize(activeJobs)
                    + ", activeNotifs=" + safeSize(activeNotifs)
                    + ", rows30days=" + trend30.size());

        } catch (Exception e) {
            log.severe("MorningCheck FAILED: " + e.getClass().getName() + " - " + e.getMessage());
            Throwable cause = e.getCause();
            int depth = 0;
            while (cause != null && depth++ < 10) {
                log.severe("Caused by: " + cause.getClass().getName()
                        + " - " + cause.getMessage());
                cause = cause.getCause();
            }
            // Mark the Azure invocation as FAILED instead of reporting a false 'Succeeded'.
            throw new IllegalStateException("MorningCheckSemarchy failed", e);
        } finally {
            log.info("MorningCheck END");
        }
    }

    private static String buildHtml(
            String env,
            String now,
            Map<String, Object> daily,
            List<Map<String, Object>> trend30,
            List<Map<String, Object>> activeJobs,
            List<Map<String, Object>> activeNotifs,
            List<Map<String, Object>> engineStopped,
            Map<String, List<Map<String, Object>>> details24h,
            Map<String, List<Map<String, Object>>> currentState
    ) {
        boolean hasAlert = hasRows(activeJobs) || hasRows(activeNotifs) || hasRows(engineStopped);
        int activeCount = safeSize(activeJobs) + safeSize(activeNotifs);
        List<Map<String, Object>> trend7 =
                trend30.subList(Math.max(0, trend30.size() - 7), trend30.size());
        List<Map<String, Object>> monthBuckets = aggregateToSixFiveDayBuckets(trend30);

        StringBuilder h = new StringBuilder(65_536);
        h.append("<!DOCTYPE html><html lang='fr'><head>")
         .append("<meta charset='UTF-8'><meta name='viewport' content='width=device-width, initial-scale=1'>")
         .append("<title>ELIS - MDM Morning Pulse</title></head>")
         .append("<body bgcolor='#F1F5FA' style='margin:0;padding:0;background-color:#F1F5FA;")
         .append("font-family:Arial,Helvetica,sans-serif;color:").append(TEXT).append(";'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("bgcolor='#F1F5FA' style='border-collapse:collapse;background-color:#F1F5FA;'>")
         .append("<tr><td align='center' style='padding:28px 12px 38px;'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='740'")
         .append(" style='width:100%;max-width:740px;border-collapse:collapse;'>");

        // Solid background, no CSS gradients or scripts: stable in Outlook.
        h.append("<tr><td bgcolor='").append(NAVY)
         .append("' style='background-color:").append(NAVY)
         .append(";padding:31px 34px 30px;border-radius:20px;'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%'>")
         .append("<tr><td style='font-size:11px;letter-spacing:2px;font-weight:bold;color:#9EB7D6;'>")
         .append("ELIS &nbsp; / &nbsp; CUSTOMER DATA HUB</td><td align='right'>")
         .append("<span style='font-size:10px;font-weight:bold;letter-spacing:1px;color:")
         .append(hasAlert ? "#FFC8C4" : "#A8F0D8").append(";'>")
         .append(hasAlert ? "&#9679; &nbsp;ATTENTION" : "&#9679; &nbsp;OPERATIONAL")
         .append("</span></td></tr></table>")
         .append("<p style='font-size:34px;line-height:39px;letter-spacing:-1px;")
         .append("font-weight:bold;color:#FFFFFF;margin:26px 0 8px;'>Morning Pulse<span style='color:#5C9AFD;'>.</span></p>")
         .append("<p style='font-size:13px;line-height:22px;color:#B8C9E2;margin:0;'>")
         .append("Votre activit&eacute; Semarchy, la qualit&eacute; des donn&eacute;es et la sant&eacute; des flux.")
         .append("</p>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='margin-top:23px;'><tr>")
         .append("<td style='font-size:12px;color:#C9D8EB;'>")
         .append(escape(env)).append(" &nbsp;&nbsp;&bull;&nbsp;&nbsp; ").append(escape(now))
         .append(" &nbsp;&nbsp;&bull;&nbsp;&nbsp; ").append(escape(MONITORING_TIMEZONE)).append("</td>")
         .append("<td align='right' style='font-size:12px;color:#FFFFFF;font-weight:bold;'>")
         .append(fmt(activeCount)).append(" incident(s) actif(s)")
         .append(hasRows(engineStopped) ? " &nbsp; / &nbsp; moteur &agrave; v&eacute;rifier" : "")
         .append("</td></tr></table></td></tr>");

        h.append("<tr><td style='padding:24px 4px 4px;'>");
        h.append(sectionHeading("01", "Synthèse journalière", "Les dernières 24 heures glissantes"));
        h.append(dailyGrid(daily));

        h.append(sectionHeading("02", "Activité hebdomadaire", "7 derniers jours calendaires complets"));
        h.append(chartGrid(trend7, false));

        h.append(sectionHeading("03", "Tendance mensuelle", "30 derniers jours complets · 6 périodes de 5 jours"));
        h.append(chartGrid(monthBuckets, true));

        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='margin-top:10px;'><tr><td style='font-size:11px;color:").append(MUTED)
         .append(";line-height:19px;padding:8px 10px;'>")
         .append("Les graphiques montrent les &eacute;v&eacute;nements historiques par date de la base PostgreSQL. ")
         .append("Les rejets proviennent de SD_ACCOUNT (b_error_status non nul) et le matching ")
         .append("repr&eacute;sente des suspects DU_ACCOUNT, pas des fusions confirm&eacute;es.")
         .append("</td></tr></table>");

        h.append(sectionHeading("04", "Statistiques techniques", "Tableaux existants · dernières 24 heures"));
        h.append(technicalTables(details24h));

        h.append(sectionHeading("05", "État actuel et diagnostics", "Derniers statuts, jobs en cours et informations globales"));
        h.append(technicalTables(currentState));

        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='margin-top:28px;'><tr><td style='padding:18px 10px;font-size:11px;")
         .append("color:#8793A6;line-height:18px;text-align:center;'>")
         .append("G&eacute;n&eacute;r&eacute; automatiquement par Azure Functions &middot; Java 17 ")
         .append("&middot; ELIS MDM Monitoring<br>")
         .append("Les incidents actifs reposent sur la derni&egrave;re ex&eacute;cution connue ; ")
         .append("l'absence de batch ne prouve pas l'arr&ecirc;t du moteur.")
         .append("</td></tr></table>");
        h.append("</td></tr></table></td></tr></table></body></html>");
        return h.toString();
    }

    private static String sectionHeading(String number, String title, String subtitle) {
        return "<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' "
                + "style='margin:19px 0 13px;border-collapse:collapse;'><tr>"
                + "<td width='40' valign='top' style='padding:0 0 0 9px;font-size:13px;"
                + "font-weight:bold;color:" + BLUE + ";'>" + escape(number) + "</td>"
                + "<td><div style='font-size:21px;line-height:26px;color:" + NAVY
                + ";font-weight:bold;letter-spacing:-.4px;'>" + escape(title) + "</div>"
                + "<div style='font-size:12px;line-height:20px;color:" + MUTED + ";'>"
                + escape(subtitle) + "</div></td></tr></table>";
    }

    /** Exactly two borderless columns and three rows. */
    private static String dailyGrid(Map<String, Object> d) {
        String[][] specs = {
                {"Golden créés", "golden_created", BLUE, "Nouveaux golden records"},
                {"Golden mis à jour", "golden_updated", TEAL, "Golden records modifiés"},
                {"Rejets", "rejected", AMBER, "Lignes SD_ACCOUNT en erreur"},
                {"Suspects de matching", "suspects", PURPLE, "Lignes DU_ACCOUNT créées"},
                {"Jobs en erreur", "job_errors", CORAL, "Événements historiques sur 24 h"},
                {"Notifications en erreur", "notif_errors", PINK, "Événements historiques sur 24 h"}
        };
        StringBuilder h = new StringBuilder();
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='border-collapse:collapse;'>");
        for (int row = 0; row < 3; row++) {
            h.append("<tr>");
            for (int col = 0; col < 2; col++) {
                String[] s = specs[row * 2 + col];
                h.append("<td width='50%' valign='top' style='width:50%;padding:6px;'>")
                 .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' ")
                 .append("width='100%' bgcolor='#FFFFFF' style='background-color:#FFFFFF;")
                 .append("border-collapse:collapse;border-radius:13px;'>")
                 .append("<tr><td style='padding:19px 21px 20px;'>")
                 .append("<div style='color:").append(MUTED)
                 .append(";font-size:12px;font-weight:bold;line-height:18px;'>")
                 .append("<span style='color:").append(s[2]).append(";'>&#9679;</span> &nbsp;")
                 .append(escape(s[0])).append("</div>")
                 .append("<div style='color:").append(TEXT)
                 .append(";font-size:29px;font-weight:bold;line-height:39px;margin-top:5px;'>")
                 .append(fmt(number(d, s[1]))).append("</div>")
                 .append("<div style='color:").append(MUTED)
                 .append(";font-size:11px;line-height:17px;'>")
                 .append(escape(s[3])).append("</div></td></tr></table></td>");
            }
            h.append("</tr>");
        }
        h.append("</table>");
        return h.toString();
    }

    private record ChartSpec(String title, String subtitle, String[] metrics,
                             String[] names, String[] colors) {}

    private static final ChartSpec[] CHART_SPECS = {
            new ChartSpec("Golden Records", "Créations et mises à jour",
                    new String[]{"golden_created", "golden_updated"},
                    new String[]{"Créations", "Mises à jour"}, new String[]{BLUE, TEAL}),
            new ChartSpec("Rejets", "Lignes SD_ACCOUNT en erreur",
                    new String[]{"rejected"}, new String[]{"Rejets"}, new String[]{AMBER}),
            new ChartSpec("Matching", "Suspects de dédoublonnage",
                    new String[]{"suspects"}, new String[]{"Suspects"}, new String[]{PURPLE}),
            new ChartSpec("Erreurs jobs", "Événements en erreur",
                    new String[]{"job_errors"}, new String[]{"Anomalies"}, new String[]{CORAL}),
            new ChartSpec("Erreurs notifications", "Événements en erreur",
                    new String[]{"notif_errors"}, new String[]{"Anomalies"}, new String[]{PINK}),
            new ChartSpec("Activité jobs", "Nombre de batches",
                    new String[]{"job_total"}, new String[]{"Batches"}, new String[]{BLUE})
    };

    /** Exactly two columns by three rows, Outlook-friendly table bars, no chart borders. */
    private static String chartGrid(List<Map<String, Object>> data, boolean monthly) {
        StringBuilder h = new StringBuilder();
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='border-collapse:collapse;'>");
        for (int row = 0; row < 3; row++) {
            h.append("<tr>");
            for (int col = 0; col < 2; col++) {
                h.append("<td width='50%' valign='top' style='width:50%;padding:6px;'>")
                 .append(chartTile(CHART_SPECS[row * 2 + col], data, monthly))
                 .append("</td>");
            }
            h.append("</tr>");
        }
        h.append("</table>");
        return h.toString();
    }

    private static String chartTile(ChartSpec spec, List<Map<String, Object>> points,
                                    boolean monthly) {
        StringBuilder h = new StringBuilder();
        long total = 0;
        double max = 0;
        for (Map<String, Object> row : points) {
            for (String key : spec.metrics()) {
                long v = number(row, key);
                total += v;
                max = Math.max(max, v);
            }
        }
        h.append("<table width='100%' cellpadding='0' cellspacing='0' bgcolor='#FFFFFF' ")
         .append("style='background:#FFFFFF;border-radius:14px'><tr><td style='padding:18px 17px 15px'>")
         .append("<table width='100%' cellpadding='0' cellspacing='0'><tr><td valign='top'>")
         .append("<div style='font-size:14px;font-weight:bold;color:").append(NAVY)
         .append(";line-height:20px'>").append(escape(spec.title())).append("</div>")
         .append("<div style='font-size:10px;color:").append(MUTED).append(";line-height:17px'>")
         .append(escape(spec.subtitle())).append("</div></td>")
         .append("<td align='right' valign='top' style='font-size:20px;font-weight:bold;color:")
         .append(TEXT).append(";white-space:nowrap'>").append(fmt(total))
         .append("</td></tr></table>")
         .append("<div style='margin:11px 0 4px;font-size:10px'>");
        for (int i = 0; i < spec.metrics().length; i++) {
            h.append("<span style='color:").append(spec.colors()[i]).append("'>&#9632;</span> ")
             .append("<span style='color:").append(MUTED).append("'>")
             .append(escape(spec.names()[i])).append("</span>&nbsp;&nbsp;");
        }
        h.append("</div><table width='100%' cellpadding='0' cellspacing='0' ")
         .append("style='table-layout:fixed'><tr>");
        for (Map<String, Object> p : points) {
            h.append("<td valign='bottom' align='center' height='100' style='height:100px'>")
             .append("<table cellpadding='0' cellspacing='0' height='100'><tr>");
            for (int m = 0; m < spec.metrics().length; m++) {
                long value = number(p, spec.metrics()[m]);
                int height = value <= 0 ? 0 : Math.max(4, (int) Math.round(value * 94.0 / max));
                h.append("<td valign='bottom' align='center' height='100' style='padding:0 2px'>");
                if (height > 0) {
                    h.append("<table cellpadding='0' cellspacing='0' width='")
                     .append(spec.metrics().length > 1 ? 11 : 18)
                     .append("'><tr><td height='").append(height).append("' bgcolor='")
                     .append(spec.colors()[m]).append("' style='height:").append(height)
                     .append("px;background:").append(spec.colors()[m])
                     .append(";font-size:0;line-height:0'>&nbsp;</td></tr></table>");
                }
                h.append("</td>");
            }
            h.append("</tr></table></td>");
        }
        h.append("</tr><tr>");
        for (Map<String, Object> p : points) {
            h.append("<td align='center' style='padding-top:8px;color:").append(MUTED)
             .append(";font-size:9px;white-space:nowrap'>")
             .append(escape(chartLabel(p, monthly))).append("</td>");
        }
        h.append("</tr></table></td></tr></table>");
        return h.toString();
    }

    private static String chartLabel(Map<String, Object> row, boolean monthly) {
        Object label = row.get("label");
        if (label != null) return String.valueOf(label);
        Object day = row.get("day");
        if (day == null) return "?";
        try {
            LocalDate date = LocalDate.parse(String.valueOf(day).substring(0, 10));
            return date.format(SHORT_DAY_FORMAT).replace(".", "");
        } catch (Exception ignored) {
            return String.valueOf(day);
        }
    }

    /** 30 daily values -> 6 chronological five-day buckets for legible vertical bars. */
    private static List<Map<String, Object>> aggregateToSixFiveDayBuckets(
            List<Map<String, Object>> trend30) {
        List<Map<String, Object>> out = new ArrayList<>();
        String[] metrics = {"golden_created", "golden_updated", "rejected", "suspects",
                "job_errors", "job_total", "notif_errors", "notif_total"};
        for (int start = 0; start < trend30.size(); start += 5) {
            int end = Math.min(start + 5, trend30.size());
            Map<String, Object> bucket = new LinkedHashMap<>();
            String first = String.valueOf(trend30.get(start).get("day"));
            String last = String.valueOf(trend30.get(end - 1).get("day"));
            try {
                bucket.put("label", LocalDate.parse(first.substring(0, 10)).format(SHORT_DATE_FORMAT));
            } catch (Exception ignored) {
                bucket.put("label", first.substring(0, Math.min(5, first.length())));
            }
            bucket.put("period_end", last);
            for (String metric : metrics) {
                long sum = 0;
                for (int i = start; i < end; i++) sum += number(trend30.get(i), metric);
                bucket.put(metric, sum);
            }
            out.add(bucket);
        }
        return out;
    }

    private static String technicalTables(Map<String, List<Map<String, Object>>> sections) {
        StringBuilder h = new StringBuilder();
        for (Map.Entry<String, List<Map<String, Object>>> section : sections.entrySet()) {
            h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
             .append("bgcolor='#FFFFFF' style='background-color:#FFFFFF;border-collapse:collapse;")
             .append("margin-bottom:11px;border-radius:12px;'><tr><td style='padding:16px 15px;'>")
             .append("<div style='font-size:14px;line-height:21px;font-weight:bold;color:")
             .append(NAVY).append(";margin-bottom:10px;'>")
             .append(escape(section.getKey())).append("</div>")
             .append(styledTable(section.getValue()))
             .append("</td></tr></table>")
             .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' ")
             .append("width='100%'><tr><td height='10' style='height:10px;font-size:0;line-height:0;'>")
             .append("&nbsp;</td></tr></table>");
        }
        return h.toString();
    }

    private static String styledTable(List<Map<String, Object>> rows) {
        if (!hasRows(rows)) {
            return "<div style='font-size:12px;padding:7px 0;color:#15816F;'>"
                    + "&#10003; Aucun &eacute;l&eacute;ment</div>";
        }
        List<String> columns = new ArrayList<>(rows.get(0).keySet());
        StringBuilder h = new StringBuilder();
        h.append("<table border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='width:100%;border-collapse:collapse;table-layout:auto;'>")
         .append("<tr bgcolor='#EDF3FA' style='background-color:#EDF3FA;'>");
        for (String col : columns) {
            h.append("<th align='left' style='font-family:Arial,sans-serif;color:#536680;")
             .append("font-size:10px;line-height:16px;text-align:left;padding:9px 6px;")
             .append("overflow-wrap:anywhere;'>").append(escape(col)).append("</th>");
        }
        h.append("</tr>");
        int displayed = Math.min(rows.size(), Math.max(1, DETAIL_MAX_ROWS));
        for (int i = 0; i < displayed; i++) {
            Map<String, Object> row = rows.get(i);
            h.append(i % 2 == 0
                    ? "<tr bgcolor='#FFFFFF' style='background-color:#FFFFFF;'>"
                    : "<tr bgcolor='#F7FAFD' style='background-color:#F7FAFD;'>");
            for (String col : columns) {
                Object value = row.get(col);
                h.append("<td valign='top' style='font-family:Arial,sans-serif;font-size:10px;")
                 .append("color:#30415A;line-height:16px;padding:9px 6px;vertical-align:top;")
                 .append("overflow-wrap:anywhere;word-break:break-word;'>")
                 .append(escape(value == null ? "" : String.valueOf(value)))
                 .append("</td>");
            }
            h.append("</tr>");
        }
        h.append("</table>");
        if (rows.size() > displayed) {
            h.append("<div style='font-size:10px;color:").append(MUTED)
             .append(";padding:8px 2px;'>Affichage limit&eacute; aux ")
             .append(displayed).append(" premi&egrave;res lignes sur ")
             .append(fmt(rows.size())).append(".</div>");
        }
        return h.toString();
    }

    private static long number(Map<String, Object> row, String key) {
        if (row == null) return 0;
        Object value = row.get(key);
        if (value == null) {
            for (Map.Entry<String, Object> e : row.entrySet()) {
                if (key.equalsIgnoreCase(e.getKey())) {
                    value = e.getValue();
                    break;
                }
            }
        }
        if (value instanceof Number num) return num.longValue();
        if (value == null) return 0;
        try { return Long.parseLong(value.toString()); }
        catch (NumberFormatException e) { return 0; }
    }

    private static String fmt(long n) {
        return java.text.NumberFormat.getIntegerInstance(FR).format(n)
                .replace('\u202f', ' ')
                .replace('\u00a0', ' ');
    }

    private static boolean hasRows(List<Map<String, Object>> rows) {
        return rows != null && !rows.isEmpty();
    }

    private static int safeSize(List<Map<String, Object>> rows) {
        return rows == null ? 0 : rows.size();
    }

    private static String mustGet(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing app setting: " + key);
        }
        return value.trim();
    }

    private static String getenv(String key, String defaultValue) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    private static String escape(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&#39;");
    }

    private static void logDnsResolution(java.util.logging.Logger log, String host) {
        try {
            var addresses = java.net.InetAddress.getAllByName(host);
            log.info("DNS OK for " + host + " => " + java.util.Arrays.toString(addresses));
        } catch (Exception e) {
            log.warning("DNS FAIL for " + host + " => " + e.getMessage());
        }
    }
}
