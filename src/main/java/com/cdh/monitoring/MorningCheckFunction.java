package com.cdh.monitoring;

import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.TimerTrigger;

import java.sql.Connection;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Morning Check – Semarchy xDM (Java Azure Function)
 *
 * Email sections:
 *  - 00 Incidents to handle now (only when something is active)
 *  - 01 Rolling 24-hour summary, compared with the previous 24 hours (incl. rapprochement rate
 *       and merge suggestions waiting for a decision)
 *  - 02 Weekly activity (7 full days) compared with the previous 7 days
 *  - 03 Monthly trend (30 full days, 6 buckets of 5 days) compared with the previous 30 days
 *  - 04 Technical tables for the last 24 hours
 *  - 05 Current state and diagnostics
 *
 * Golden records are counted in GD_ACCOUNT (Account is a fuzzy-matched entity:
 * MD_ACCOUNT holds master records, GD_ACCOUNT holds golden records).
 *
 * The HTML only uses tables and inline styles (no JavaScript, no CSS gradients)
 * so that it renders the same way in Outlook.
 */
public class MorningCheckFunction {
    private static final String MONITORING_TIMEZONE = getenv("MONITORING_TIMEZONE", "Europe/Paris");
    private static final boolean SKIP_WEEKEND = Boolean.parseBoolean(getenv("SKIP_WEEKEND", "true"));

    // Scheduling: the CRON is evaluated in UTC unless the Function App sets WEBSITE_TIME_ZONE
    // (see README). "0 30 7 * * *" = 07:30 UTC = 08:30 Paris in winter, 09:30 in summer.
    private static final String CRON = "0 30 7 * * *";

    private static final String APPLICATION_NAME = "MorningCheck";

    // Thresholds can be configured via App Settings.
    private static final int ENGINE_STOPPED_HOURS = Integer.parseInt(getenv("ENGINE_STOPPED_HOURS", "8"));
    private static final int STUCK_MINUTES = Integer.parseInt(getenv("STUCK_MINUTES", "60"));
    private static final int STATEMENT_TIMEOUT_SECONDS =
            Integer.parseInt(getenv("STATEMENT_TIMEOUT_SECONDS", "120"));
    private static final int DETAIL_MAX_ROWS = Integer.parseInt(getenv("DETAIL_MAX_ROWS", "30"));

    /** Number of full calendar days loaded for the charts: 30 shown + 30 for the comparison. */
    private static final int TREND_DAYS = 60;

    // ---------- 01) Rolling 24 h snapshot, with the previous 24 h for comparison ----------
    private static final String SQL_DAILY_SNAPSHOT = """
        with g as (
          select
            count(*) filter (where b_credate >= now() - interval '24 hours') as golden_created,
            count(*) filter (where b_credate >= now() - interval '48 hours'
                               and b_credate <  now() - interval '24 hours') as golden_created_prev,
            count(*) filter (where b_upddate >= now() - interval '24 hours') as golden_updated,
            count(*) filter (where b_upddate >= now() - interval '48 hours'
                               and b_upddate <  now() - interval '24 hours') as golden_updated_prev
          from semarchy_data_location_account.gd_account
          where b_credate >= now() - interval '48 hours'
             or b_upddate >= now() - interval '48 hours'
        ),
        r as (
          select
            count(*) filter (where b_credate >= now() - interval '24 hours') as rejected,
            count(*) filter (where b_credate <  now() - interval '24 hours') as rejected_prev
          from semarchy_data_location_account.sd_account
          where b_credate >= now() - interval '48 hours'
            and b_error_status is not null
        ),
        s as (
          select
            count(*) filter (where b_credate >= now() - interval '24 hours') as suspects,
            count(*) filter (where b_credate <  now() - interval '24 hours') as suspects_prev
          from semarchy_data_location_account.du_account
          where b_credate >= now() - interval '48 hours'
        ),
        j as (
          select
            count(*) filter (where upddate >= now() - interval '24 hours') as job_total,
            count(*) filter (where upddate <  now() - interval '24 hours') as job_total_prev,
            count(*) filter (where upddate >= now() - interval '24 hours'
                               and status in ('FAILED','ERROR','SUSPENDED')) as job_errors,
            count(*) filter (where upddate <  now() - interval '24 hours'
                               and status in ('FAILED','ERROR','SUSPENDED')) as job_errors_prev
          from semarchy_repository.mta_integ_batch
          where upddate >= now() - interval '48 hours'
        ),
        n as (
          select
            count(*) filter (where ts >= now() - interval '24 hours') as notif_total,
            count(*) filter (where ts <  now() - interval '24 hours') as notif_total_prev,
            count(*) filter (where ts >= now() - interval '24 hours'
                               and execution_status in ('FAILED','ERROR','SUSPENDED')) as notif_errors,
            count(*) filter (where ts <  now() - interval '24 hours'
                               and execution_status in ('FAILED','ERROR','SUSPENDED')) as notif_errors_prev
          from (
            select coalesce("timestamp", upddate, credate) as ts, execution_status
            from semarchy_repository.mta_data_notif_log
          ) x
          where ts >= now() - interval '48 hours'
        ),
        m as (
          -- New masters and how many joined a golden that already existed before them.
          -- Within a job the golden is certified after the master, so a golden created
          -- by the same load has b_credate >= the master's b_credate.
          select
            count(*) filter (where md.b_credate >= now() - interval '24 hours') as masters_new,
            count(*) filter (where md.b_credate <  now() - interval '24 hours') as masters_new_prev,
            count(*) filter (where md.b_credate >= now() - interval '24 hours'
                               and gd.b_credate < md.b_credate) as masters_attached,
            count(*) filter (where md.b_credate <  now() - interval '24 hours'
                               and gd.b_credate < md.b_credate) as masters_attached_prev
          from semarchy_data_location_account.md_account md
          left join semarchy_data_location_account.gd_account gd
            on gd.account_id = md.account_id
          where md.b_credate >= now() - interval '48 hours'
        )
        select * from g, r, s, j, n, m;
        """;

    // ---------- 01) Merge suggestions waiting for a decision (current state) ----------
    private static final String SQL_SUGGESTED_MERGES = """
        select count(*) as suggested_merges
        from semarchy_data_location_account.gd_account
        where b_hassuggmerge;
        """;

    // ---------- 02/03) Daily trend over the last 60 full calendar days ----------
    // The last 30 days are drawn; the 30 days before are only used for the comparison.
    private static final String SQL_DAILY_TREND = """
        with days as (
          select generate_series(
              (current_date - %1$d)::timestamp,
              (current_date - 1)::timestamp,
              interval '1 day'
          )::date as day
        ),
        gc as (
          select b_credate::date as day, count(*) as nb
          from semarchy_data_location_account.gd_account
          where b_credate >= current_date - %1$d and b_credate < current_date
          group by 1
        ),
        gu as (
          select b_upddate::date as day, count(*) as nb
          from semarchy_data_location_account.gd_account
          where b_upddate >= current_date - %1$d and b_upddate < current_date
          group by 1
        ),
        rej as (
          select b_credate::date as day, count(*) as nb
          from semarchy_data_location_account.sd_account
          where b_credate >= current_date - %1$d and b_credate < current_date
            and b_error_status is not null
          group by 1
        ),
        matching as (
          select b_credate::date as day, count(*) as nb
          from semarchy_data_location_account.du_account
          where b_credate >= current_date - %1$d and b_credate < current_date
          group by 1
        ),
        jobs as (
          select upddate::date as day,
                 count(*) as total,
                 count(*) filter (where status in ('FAILED','ERROR','SUSPENDED')) as errors
          from semarchy_repository.mta_integ_batch
          where upddate >= current_date - %1$d and upddate < current_date
          group by 1
        ),
        notifs as (
          select coalesce("timestamp",upddate,credate)::date as day,
                 count(*) as total,
                 count(*) filter (
                    where execution_status in ('FAILED','ERROR','SUSPENDED')
                 ) as errors
          from semarchy_repository.mta_data_notif_log
          where coalesce("timestamp",upddate,credate) >= current_date - %1$d
            and coalesce("timestamp",upddate,credate) < current_date
          group by 1
        ),
        mst as (
          select md.b_credate::date as day,
                 count(*) as total,
                 count(*) filter (where gd.b_credate < md.b_credate) as attached
          from semarchy_data_location_account.md_account md
          left join semarchy_data_location_account.gd_account gd
            on gd.account_id = md.account_id
          where md.b_credate >= current_date - %1$d and md.b_credate < current_date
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
               coalesce(notifs.total,0) as notif_total,
               coalesce(mst.total,0) as masters_new,
               coalesce(mst.attached,0) as masters_attached
        from days d
        left join gc       on gc.day = d.day
        left join gu       on gu.day = d.day
        left join rej      on rej.day = d.day
        left join matching on matching.day = d.day
        left join jobs     on jobs.day = d.day
        left join notifs   on notifs.day = d.day
        left join mst      on mst.day = d.day
        order by d.day;
        """.formatted(TREND_DAYS);

    // ---------- 00) Active issues: latest state per job and location / notification ----------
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

    /** Jobs RUNNING or PENDING for too long, measured from their start (not their last update). */
    private static String sqlJobsStuckOverXMin(int minutes) {
        return """
            select
              coalesce(mdl."name",'(unknown)') as datalocation,
              mib.job_name,
              mib.status,
              coalesce(mib.job_start_date, mib.credate) as started_at,
              now() - coalesce(mib.job_start_date, mib.credate) as running_since,
              mib.cur_task_name,
              mib.batchid
            from semarchy_repository.mta_integ_batch mib
            left join semarchy_repository.mta_data_location mdl
              on mdl."uuid" = mib.o_datalocation
            where mib.status in ('RUNNING','PENDING')
              and coalesce(mib.job_start_date, mib.credate) < now() - (%d * interval '1 minute')
            order by 4 asc;
            """.formatted(minutes);
    }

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

    // ---------- 04) Technical tables, last 24 hours ----------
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

    private static final String SQL_MATCH_SUSPECTS_BY_RULE_24H = """
        select
          b_matchrule as match_rule,
          count(*) as suspects_24h
        from semarchy_data_location_account.du_account
        where b_credate >= now() - interval '24 hours'
        group by b_matchrule
        order by suspects_24h desc;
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

    // ---------- 05) Current state ----------
    private static final String SQL_JOBS_LAST_PER_DATALOC = """
        select datalocation, upddate, status, job_name, batchid, job_message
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

    private static final String SQL_NOTIF_LAST_PER_NOTIF = """
        select notif_name, execution_status, event_ts, attempt_count, record_count,
               message_count, query_duration, sending_duration, error_message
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

    private static final String SQL_MATCH_SUSPECTS_TOTAL_BY_RULE = """
        select
          b_matchrule as match_rule,
          count(*) as suspects_total
        from semarchy_data_location_account.du_account
        group by b_matchrule
        order by suspects_total desc;
        """;

    // ---------- Formatting ----------
    private static final Locale FR = Locale.FRANCE;
    private static final DateTimeFormatter DATE_TIME_FORMAT =
            DateTimeFormatter.ofPattern("EEEE dd MMMM yyyy 'à' HH:mm", FR);
    private static final DateTimeFormatter SHORT_DAY_FORMAT =
            DateTimeFormatter.ofPattern("EEE dd", FR);
    private static final DateTimeFormatter SHORT_DATE_FORMAT =
            DateTimeFormatter.ofPattern("dd/MM", FR);

    private static final String BG = "#EEF2F8";
    private static final String NAVY = "#142440";
    private static final String TEXT = "#1B2B46";
    private static final String MUTED = "#75839B";
    private static final String GRID = "#E7ECF3";
    private static final String AXIS = "#C5CFDC";
    private static final String BLUE = "#4B7CF5";
    private static final String TEAL = "#10B6A4";
    private static final String AMBER = "#E7A23B";
    private static final String PURPLE = "#9672E8";
    private static final String CORAL = "#EE6A69";
    private static final String PINK = "#E66CA4";
    private static final String GREEN = "#15816F";
    private static final String SKY = "#2D9CDB";
    private static final String INDIGO = "#5B5BD6";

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

            Report report;
            // One connection for the whole run instead of one per query.
            try (Connection conn = DbUtil.open(jdbcUrl, dbUser, dbPass,
                    APPLICATION_NAME, STATEMENT_TIMEOUT_SECONDS)) {
                report = loadReport(conn);
            }

            boolean hasRed = report.hasAlert();
            String now = currentTime.format(DATE_TIME_FORMAT);
            String subject = (hasRed ? "[ALERT] " : "[OK] ")
                    + "Morning Check Semarchy xDM - " + envName + " - "
                    + currentTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"))
                    + (hasRed ? " - " + report.incidentCount() + " incident(s)" : "");
            String html = buildHtml(envName, now, report);

            MailUtil.sendHtml(smtpHost, smtpPort, smtpUser, smtpPass,
                    mailFrom, mailTo, subject, html);
            log.info("MorningCheck OK - email sent; activeJobs=" + safeSize(report.activeJobs())
                    + ", activeNotifs=" + safeSize(report.activeNotifs())
                    + ", stuckJobs=" + safeSize(report.stuckJobs())
                    + ", rowsTrend=" + report.trend().size());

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

    /** Everything the email needs, loaded once. */
    record Report(
            Map<String, Object> daily,
            long suggestedMerges,
            List<Map<String, Object>> trend,
            List<Map<String, Object>> activeJobs,
            List<Map<String, Object>> activeNotifs,
            List<Map<String, Object>> stuckJobs,
            List<Map<String, Object>> engineStopped,
            Map<String, List<Map<String, Object>>> details24h,
            Map<String, List<Map<String, Object>>> currentState
    ) {
        boolean hasAlert() {
            return hasRows(activeJobs) || hasRows(activeNotifs)
                    || hasRows(stuckJobs) || hasRows(engineStopped);
        }

        int incidentCount() {
            return safeSize(activeJobs) + safeSize(activeNotifs)
                    + safeSize(stuckJobs) + (hasRows(engineStopped) ? 1 : 0);
        }
    }

    private static Report loadReport(Connection conn) throws Exception {
        List<Map<String, Object>> dailyRows = DbUtil.query(conn, SQL_DAILY_SNAPSHOT);
        if (!hasRows(dailyRows)) {
            throw new IllegalStateException("SQL_DAILY_SNAPSHOT did not return a row");
        }

        List<Map<String, Object>> trend = DbUtil.query(conn, SQL_DAILY_TREND);
        if (trend == null || trend.size() != TREND_DAYS) {
            throw new IllegalStateException("Expected " + TREND_DAYS + " rows in SQL_DAILY_TREND, got "
                    + (trend == null ? "null" : trend.size()));
        }

        List<Map<String, Object>> activeJobs = DbUtil.query(conn, SQL_ACTIVE_JOB_ERRORS);
        List<Map<String, Object>> activeNotifs = DbUtil.query(conn, SQL_ACTIVE_NOTIF_ERRORS);
        List<Map<String, Object>> stuckJobs = DbUtil.query(conn, sqlJobsStuckOverXMin(STUCK_MINUTES));
        List<Map<String, Object>> engineStopped =
                DbUtil.query(conn, sqlEngineProbablyStoppedOverXHours(ENGINE_STOPPED_HOURS));

        Map<String, List<Map<String, Object>>> details24h = new LinkedHashMap<>();
        details24h.put("Jobs · Statuts sur 24 h", DbUtil.query(conn, SQL_JOBS_STATUS_COUNTS_24H));
        details24h.put("Jobs · Statuts par DataLocation sur 24 h",
                DbUtil.query(conn, SQL_JOBS_STATUS_BY_DATALOC_24H));
        details24h.put("Jobs · Historique des erreurs sur 24 h",
                DbUtil.query(conn, SQL_JOBS_FAILED_DETAILS_24H));
        details24h.put("Matching · Suspects par règle sur 24 h",
                DbUtil.query(conn, SQL_MATCH_SUSPECTS_BY_RULE_24H));
        details24h.put("Notifications · Statuts sur 24 h", DbUtil.query(conn, SQL_NOTIF_STATUS_COUNTS_24H));
        details24h.put("Notifications · Historique des erreurs sur 24 h",
                DbUtil.query(conn, SQL_NOTIF_ERRORS_24H));

        Map<String, List<Map<String, Object>>> currentState = new LinkedHashMap<>();
        currentState.put("Jobs · Dernière exécution par DataLocation",
                DbUtil.query(conn, SQL_JOBS_LAST_PER_DATALOC));
        currentState.put("Notifications · Dernière exécution par notification",
                DbUtil.query(conn, SQL_NOTIF_LAST_PER_NOTIF));
        currentState.put("Matching · Suspects par règle (état global)",
                DbUtil.query(conn, SQL_MATCH_SUSPECTS_TOTAL_BY_RULE));

        List<Map<String, Object>> suggestedRows = DbUtil.query(conn, SQL_SUGGESTED_MERGES);
        long suggestedMerges = hasRows(suggestedRows) ? number(suggestedRows.get(0), "suggested_merges") : 0;

        return new Report(dailyRows.get(0), suggestedMerges, trend, activeJobs, activeNotifs, stuckJobs,
                engineStopped, details24h, currentState);
    }

    // =====================================================================================
    // HTML
    // =====================================================================================

    static String buildHtml(String env, String now, Report r) {
        boolean hasAlert = r.hasAlert();
        List<Map<String, Object>> trend = withMatchRate(r.trend());
        int n = trend.size();
        List<Map<String, Object>> week = trend.subList(Math.max(0, n - 7), n);
        List<Map<String, Object>> weekPrev = trend.subList(Math.max(0, n - 14), Math.max(0, n - 7));
        List<Map<String, Object>> month = trend.subList(Math.max(0, n - 30), n);
        List<Map<String, Object>> monthPrev = trend.subList(Math.max(0, n - 60), Math.max(0, n - 30));

        StringBuilder h = new StringBuilder(131_072);
        h.append("<!DOCTYPE html><html lang='fr'><head>")
         .append("<meta charset='UTF-8'><meta name='viewport' content='width=device-width, initial-scale=1'>")
         .append("<title>ELIS - MDM Morning Pulse</title></head>")
         .append("<body bgcolor='").append(BG).append("' style='margin:0;padding:0;background-color:").append(BG)
         .append(";font-family:Arial,Helvetica,sans-serif;color:").append(TEXT).append(";'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("bgcolor='").append(BG).append("' style='border-collapse:collapse;background-color:").append(BG).append(";'>")
         .append("<tr><td align='center' style='padding:28px 12px 38px;'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='760'")
         .append(" style='width:100%;max-width:760px;border-collapse:collapse;'>");

        h.append("<tr><td>").append(header(env, now, r)).append("</td></tr>");

        h.append("<tr><td style='padding:20px 4px 4px;'>");

        if (hasAlert) {
            h.append(sectionHeading("00", "À traiter maintenant",
                    "Incidents actifs d'après le dernier état connu", CORAL));
            h.append(incidentsBlock(r));
        }

        h.append(sectionHeading("01", "Synthèse journalière",
                "24 dernières heures glissantes · comparées aux 24 heures précédentes", BLUE));
        h.append(dailyGrid(r.daily(), week, r.suggestedMerges()));

        h.append(sectionHeading("02", "Activité hebdomadaire",
                "7 derniers jours complets · comparés aux 7 jours précédents", BLUE));
        h.append(chartGrid(week, weekPrev, "/ jour", "vs sem. préc."));

        h.append(sectionHeading("03", "Tendance mensuelle",
                "30 derniers jours complets en 6 périodes de 5 jours · comparés aux 30 jours précédents", BLUE));
        h.append(chartGrid(withMatchRate(aggregateToFiveDayBuckets(month)), monthPrev, "/ 5 j", "vs 30 j préc."));

        h.append(note("Les graphiques comptent des événements par date dans PostgreSQL. Golden records : "
                + "GD_ACCOUNT. Rejets : lignes SD_ACCOUNT avec b_error_status. Matching : suspects "
                + "DU_ACCOUNT, pas des fusions confirmées. Rapprochement : nouveau master (MD_ACCOUNT) rattaché "
                + "à un golden créé avant lui. La barre foncée marque le pic de la période."));

        h.append(sectionHeading("04", "Statistiques techniques", "Dernières 24 heures", BLUE));
        h.append(technicalTables(r.details24h()));

        h.append(sectionHeading("05", "État actuel et diagnostics",
                "Derniers statuts et informations globales", BLUE));
        Map<String, List<Map<String, Object>>> state = new LinkedHashMap<>();
        state.put("Moteur d'exécution · Inactivité de plus de " + ENGINE_STOPPED_HOURS
                + " h (à vérifier)", r.engineStopped());
        state.putAll(r.currentState());
        h.append(technicalTables(state));

        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='margin-top:24px;'><tr><td style='padding:18px 10px;font-size:11px;")
         .append("color:#8793A6;line-height:18px;text-align:center;'>")
         .append("G&eacute;n&eacute;r&eacute; automatiquement par Azure Functions &middot; Java 17 ")
         .append("&middot; ELIS MDM Monitoring<br>")
         .append("Les incidents actifs reposent sur la derni&egrave;re ex&eacute;cution connue ; ")
         .append("l'absence de batch ne prouve pas l'arr&ecirc;t du moteur.")
         .append("</td></tr></table>");
        h.append("</td></tr></table></td></tr></table></body></html>");
        return h.toString();
    }

    private static String header(String env, String now, Report r) {
        boolean hasAlert = r.hasAlert();
        StringBuilder h = new StringBuilder();
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("bgcolor='").append(NAVY).append("' style='background-color:").append(NAVY)
         .append(";border-radius:20px;border-collapse:separate;'>")
         .append("<tr><td style='padding:30px 34px 28px;'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%'>")
         .append("<tr><td style='font-size:11px;letter-spacing:2px;font-weight:bold;color:#9EB7D6;'>")
         .append("ELIS &nbsp; / &nbsp; CUSTOMER DATA HUB</td><td align='right'>")
         .append("<span style='display:inline-block;padding:5px 11px;border-radius:20px;font-size:10px;")
         .append("font-weight:bold;letter-spacing:1px;background-color:")
         .append(hasAlert ? "#4A2233" : "#123F45").append(";color:")
         .append(hasAlert ? "#FFB3AE" : "#8FF0CF").append(";'>")
         .append(hasAlert ? "&#9679;&nbsp; ATTENTION" : "&#9679;&nbsp; OPERATIONAL")
         .append("</span></td></tr></table>")
         .append("<p style='font-size:34px;line-height:39px;letter-spacing:-1px;")
         .append("font-weight:bold;color:#FFFFFF;margin:22px 0 6px;'>Morning Pulse")
         .append("<span style='color:#5C9AFD;'>.</span></p>")
         .append("<p style='font-size:13px;line-height:21px;color:#B8C9E2;margin:0;'>")
         .append(escape(env)).append(" &nbsp;&bull;&nbsp; ").append(escape(now))
         .append(" &nbsp;&bull;&nbsp; ").append(escape(MONITORING_TIMEZONE)).append("</p>");

        // Health strip: four status tiles.
        boolean engineOk = !hasRows(r.engineStopped());
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='margin-top:22px;border-collapse:separate;border-spacing:0;'><tr>")
         .append(healthTile("Jobs en erreur", fmt(safeSize(r.activeJobs())), !hasRows(r.activeJobs()), true))
         .append(healthTile("Notifications", fmt(safeSize(r.activeNotifs())), !hasRows(r.activeNotifs()), false))
         .append(healthTile("Jobs &gt; " + STUCK_MINUTES + " min", fmt(safeSize(r.stuckJobs())),
                 !hasRows(r.stuckJobs()), false))
         .append(healthTile("Moteur", engineOk ? "OK" : "&Agrave; v&eacute;rifier", engineOk, false))
         .append("</tr></table>");
        h.append("</td></tr></table>");
        return h.toString();
    }

    private static String healthTile(String label, String value, boolean ok, boolean first) {
        return "<td width='25%' valign='top' style='width:25%;padding:0 " + (first ? "6px 0 0" : "6px 0 6px")
                + ";'><table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' "
                + "bgcolor='#1E3254' style='background-color:#1E3254;border-radius:12px;'>"
                + "<tr><td style='padding:11px 13px;border-left:3px solid " + (ok ? TEAL : CORAL)
                + ";border-radius:12px;'>"
                + "<div style='font-size:10px;line-height:15px;color:#9EB7D6;'>" + label + "</div>"
                + "<div style='font-size:19px;line-height:25px;font-weight:bold;color:"
                + (ok ? "#FFFFFF" : "#FFB3AE") + ";'>" + value + "</div></td></tr></table></td>";
    }

    private static String sectionHeading(String number, String title, String subtitle, String color) {
        return "<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' "
                + "style='margin:22px 0 12px;border-collapse:collapse;'><tr>"
                + "<td width='42' valign='top' style='padding:4px 0 0 8px;font-size:12px;"
                + "font-weight:bold;color:" + color + ";'>" + escape(number) + "</td>"
                + "<td><div style='font-size:21px;line-height:26px;color:" + NAVY
                + ";font-weight:bold;letter-spacing:-.4px;'>" + escape(title) + "</div>"
                + "<div style='font-size:12px;line-height:20px;color:" + MUTED + ";'>"
                + escape(subtitle) + "</div></td></tr></table>";
    }

    private static String note(String text) {
        return "<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' "
                + "style='margin-top:6px;'><tr><td style='font-size:11px;color:" + MUTED
                + ";line-height:18px;padding:6px 10px;'>" + escape(text) + "</td></tr></table>";
    }

    // ---------- 00) Incidents ----------

    private static String incidentsBlock(Report r) {
        StringBuilder h = new StringBuilder();
        if (hasRows(r.activeJobs())) {
            h.append(card("Jobs en erreur (dernier état)", r.activeJobs(), CORAL,
                    "Semarchy &gt; Application Builder &gt; Management &gt; Moteur d'ex&eacute;cution : "
                            + "analyser job_message puis relancer le job."));
        }
        if (hasRows(r.activeNotifs())) {
            h.append(card("Notifications en erreur (dernier état)", r.activeNotifs(), PINK,
                    "Semarchy &gt; Management &gt; Notifications des donn&eacute;es : consulter les "
                            + "journaux puis traiter les instances suspendues en un lot."));
        }
        if (hasRows(r.stuckJobs())) {
            h.append(card("Jobs RUNNING / PENDING depuis plus de " + STUCK_MINUTES + " min",
                    r.stuckJobs(), AMBER,
                    "V&eacute;rifier la t&acirc;che courante (cur_task_name) et les logs avant de "
                            + "relancer."));
        }
        if (hasRows(r.engineStopped())) {
            h.append(card("Aucun batch depuis plus de " + ENGINE_STOPPED_HOURS + " h",
                    r.engineStopped(), CORAL,
                    "V&eacute;rifier l'&eacute;tat du moteur d'ex&eacute;cution et le red&eacute;marrer "
                            + "si n&eacute;cessaire."));
        }
        return h.toString();
    }

    private static String card(String title, List<Map<String, Object>> rows, String accent, String actionHtml) {
        return "<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' "
                + "bgcolor='#FFFFFF' style='background-color:#FFFFFF;border-collapse:separate;"
                + "border-radius:12px;margin-bottom:12px;'><tr><td style='padding:15px 16px;"
                + "border-left:4px solid " + accent + ";border-radius:12px;'>"
                + "<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%'><tr>"
                + "<td style='font-size:14px;line-height:21px;font-weight:bold;color:" + NAVY + ";'>"
                + escape(title) + "</td><td align='right'><span style='display:inline-block;"
                + "padding:2px 9px;border-radius:10px;font-size:11px;font-weight:bold;color:#FFFFFF;"
                + "background-color:" + accent + ";'>" + fmt(rows.size()) + "</span></td></tr></table>"
                + "<div style='font-size:11px;line-height:17px;color:" + MUTED + ";margin:4px 0 10px;'>"
                + "&#8594; " + actionHtml + "</div>"
                + styledTable(rows) + "</td></tr></table>";
    }

    // ---------- 01) Daily cards ----------

    /** {label, metric, color, description, polarity}. Polarity "bad": an increase is a degradation. */
    private static final String[][] DAILY_SPECS = {
            {"Golden créés", "golden_created", BLUE, "Nouveaux golden records", "neutral"},
            {"Golden mis à jour", "golden_updated", TEAL, "Golden records modifiés", "neutral"},
            {"Rejets", "rejected", AMBER, "Lignes SD_ACCOUNT en erreur", "bad"},
            {"Suspects de matching", "suspects", PURPLE, "Lignes DU_ACCOUNT créées", "bad"},
            {"Jobs en erreur", "job_errors", CORAL, "Sur " + "%s" + " batches", "bad"},
            {"Notifications en erreur", "notif_errors", PINK, "Sur " + "%s" + " envois", "bad"},
            {"Taux de rapprochement", "match_rate_pm", INDIGO,
                    "%s nouveaux masters rattachés à un golden existant sur %s", "rate"},
            {"Suggestions de fusion en attente", "suggested_merges", SKY,
                    "Goldens avec une fusion suggérée à décider", "stock"}
    };

    /** Exactly two borderless columns and three rows. */
    private static String dailyGrid(Map<String, Object> d, List<Map<String, Object>> week,
                                    long suggestedMerges) {
        StringBuilder h = new StringBuilder();
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='border-collapse:collapse;'>");
        for (int row = 0; row < DAILY_SPECS.length / 2; row++) {
            h.append("<tr>");
            for (int col = 0; col < 2; col++) {
                String[] s = DAILY_SPECS[row * 2 + col];
                boolean rate = "rate".equals(s[4]);
                boolean stock = "stock".equals(s[4]);
                long value = rate ? ratePerMille(number(d, "masters_attached"), number(d, "masters_new"))
                        : stock ? suggestedMerges : number(d, s[1]);
                long prev = rate ? ratePerMille(number(d, "masters_attached_prev"), number(d, "masters_new_prev"))
                        : number(d, s[1] + "_prev");
                String description = s[3];
                if (s[1].equals("job_errors")) description = s[3].formatted(fmt(number(d, "job_total")));
                if (s[1].equals("notif_errors")) description = s[3].formatted(fmt(number(d, "notif_total")));
                if (rate) description = s[3].formatted(fmt(number(d, "masters_attached")),
                        fmt(number(d, "masters_new")));
                h.append("<td width='50%' valign='top' style='width:50%;padding:6px;'>")
                 .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' ")
                 .append("width='100%' bgcolor='#FFFFFF' style='background-color:#FFFFFF;")
                 .append("border-collapse:separate;border-radius:13px;'>")
                 .append("<tr><td style='padding:17px 19px 16px;'>")
                 .append("<div style='color:").append(MUTED)
                 .append(";font-size:12px;font-weight:bold;line-height:18px;'>")
                 .append("<span style='color:").append(s[2]).append(";'>&#9679;</span> &nbsp;")
                 .append(escape(s[0])).append("</div>")
                 .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%'>")
                 .append("<tr><td valign='bottom'>")
                 .append("<div style='color:").append(TEXT)
                 .append(";font-size:29px;font-weight:bold;line-height:38px;margin-top:4px;'>")
                 .append(rate ? fmtRate(value) : fmt(value)).append("</div></td>")
                 .append("<td align='right' valign='bottom' style='padding-bottom:6px;'>")
                 .append(stock ? "" : sparkline(week, s[1], s[2])).append("</td></tr></table>")
                 .append("<div style='margin-top:4px;'>")
                 .append(stock ? stockPill()
                         : rate ? deltaPoints(value, prev, "vs 24 h préc. (" + fmtRate(prev) + ")")
                         : deltaPill(value, prev, "bad".equals(s[4]), "vs 24 h préc. (" + fmt(prev) + ")"))
                 .append("</div>")
                 .append("<div style='color:").append(MUTED)
                 .append(";font-size:11px;line-height:17px;margin-top:6px;'>")
                 .append(escape(description)).append("</div></td></tr></table></td>");
            }
            h.append("</tr>");
        }
        h.append("</table>");
        return h.toString();
    }

    /** Seven tiny bars (last 7 full days); the last day is drawn in full colour. */
    private static String sparkline(List<Map<String, Object>> week, String metric, String color) {
        final int maxH = 26;
        long max = 0;
        for (Map<String, Object> p : week) max = Math.max(max, number(p, metric));
        StringBuilder h = new StringBuilder();
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0'><tr>");
        for (int i = 0; i < week.size(); i++) {
            long v = number(week.get(i), metric);
            int bar = max <= 0 ? 0 : (int) Math.round(v * (double) maxH / max);
            if (v > 0) bar = Math.max(bar, 2);
            String c = i == week.size() - 1 ? color : blend(color, 0.55);
            h.append("<td valign='bottom' height='").append(maxH).append("' style='height:")
             .append(maxH).append("px;padding:0 1px;'>");
            if (bar > 0) {
                h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='6'>")
                 .append("<tr><td height='").append(bar).append("' bgcolor='").append(c)
                 .append("' style='height:").append(bar).append("px;width:6px;background-color:").append(c)
                 .append(";font-size:0;line-height:0;'>&nbsp;</td></tr></table>");
            }
            h.append("</td>");
        }
        h.append("</tr><tr><td colspan='").append(Math.max(1, week.size()))
         .append("' align='center' style='font-size:9px;line-height:12px;color:").append(MUTED)
         .append(";padding-top:2px;'>7 j</td></tr></table>");
        return h.toString();
    }

    /** ▲ / ▼ pill. For "bad" metrics an increase is red; for neutral ones it stays blue. */
    private static String deltaPill(long current, long previous, boolean upIsBad, String suffix) {
        String arrow;
        String text;
        int direction;
        if (previous == 0 && current == 0) {
            arrow = "=";
            text = "stable";
            direction = 0;
        } else if (previous == 0) {
            arrow = "&#9650;";
            text = "nouveau";
            direction = 1;
        } else {
            double pct = (current - previous) * 100.0 / previous;
            direction = Math.abs(pct) < 1 ? 0 : (pct > 0 ? 1 : -1);
            arrow = direction > 0 ? "&#9650;" : direction < 0 ? "&#9660;" : "=";
            text = direction == 0 ? "stable"
                    : (pct > 0 ? "+" : "&minus;") + fmtPct(Math.abs(pct)) + " %";
        }
        String fg;
        String bg;
        if (direction == 0) {
            fg = MUTED;
            bg = "#EEF1F6";
        } else if (!upIsBad) {
            fg = "#3159C9";
            bg = "#E8EFFE";
        } else if (direction > 0) {
            fg = "#C2403F";
            bg = "#FDECEC";
        } else {
            fg = GREEN;
            bg = "#E3F6F1";
        }
        return "<span style='display:inline-block;padding:2px 8px;border-radius:10px;font-size:10px;"
                + "line-height:16px;font-weight:bold;color:" + fg + ";background-color:" + bg + ";'>"
                + arrow + " " + text + "</span><span style='font-size:10px;color:" + MUTED + ";'>&nbsp; "
                + escape(suffix) + "</span>";
    }

    // ---------- 02/03) Charts ----------

    private record ChartSpec(String title, String subtitle, String[] metrics,
                             String[] names, String[] colors, boolean upIsBad, boolean rate,
                             String totalMetric) {
        ChartSpec(String title, String subtitle, String[] metrics,
                  String[] names, String[] colors, boolean upIsBad) {
            this(title, subtitle, metrics, names, colors, upIsBad, false, null);
        }
    }

    private static final ChartSpec[] CHART_SPECS = {
            new ChartSpec("Golden Records", "Créations et mises à jour",
                    new String[]{"golden_created", "golden_updated"},
                    new String[]{"Créations", "Mises à jour"}, new String[]{BLUE, TEAL}, false),
            new ChartSpec("Rejets", "Lignes SD_ACCOUNT en erreur",
                    new String[]{"rejected"}, new String[]{"Rejets"}, new String[]{AMBER}, true),
            new ChartSpec("Matching", "Suspects de dédoublonnage",
                    new String[]{"suspects"}, new String[]{"Suspects"}, new String[]{PURPLE}, true),
            new ChartSpec("Erreurs jobs", "Batches FAILED / ERROR / SUSPENDED",
                    new String[]{"job_errors"}, new String[]{"Erreurs"}, new String[]{CORAL}, true),
            new ChartSpec("Erreurs notifications", "Envois FAILED / ERROR / SUSPENDED",
                    new String[]{"notif_errors"}, new String[]{"Erreurs"}, new String[]{PINK}, true),
            new ChartSpec("Activité jobs", "Nombre de batches",
                    new String[]{"job_total"}, new String[]{"Batches"}, new String[]{BLUE}, false),
            new ChartSpec("Rapprochements", "Masters rapprochés (total) parmi les nouveaux masters",
                    new String[]{"masters_new", "masters_attached"},
                    new String[]{"Nouveaux masters", "Rapprochés"}, new String[]{SKY, INDIGO},
                    false, false, "masters_attached"),
            new ChartSpec("Taux de rapprochement", "Part des nouveaux masters rapprochés",
                    new String[]{"match_rate_pm"}, new String[]{"Taux"}, new String[]{INDIGO}, false, true, null)
    };

    /** Exactly two columns by three rows. */
    private static String chartGrid(List<Map<String, Object>> points, List<Map<String, Object>> previous,
                                    String perUnit, String compareLabel) {
        StringBuilder h = new StringBuilder();
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='border-collapse:collapse;'>");
        for (int row = 0; row < CHART_SPECS.length / 2; row++) {
            h.append("<tr>");
            for (int col = 0; col < 2; col++) {
                h.append("<td width='50%' valign='top' style='width:50%;padding:6px;'>")
                 .append(chartTile(CHART_SPECS[row * 2 + col], points, previous, perUnit, compareLabel))
                 .append("</td>");
            }
            h.append("</tr>");
        }
        h.append("</table>");
        return h.toString();
    }

    private static final int PLOT_HEIGHT = 112;   // height between the baseline and the top gridline
    private static final int HEADROOM = 14;       // room above the top gridline for the tallest label
    private static final int LABEL_HEIGHT = 12;

    static String chartTile(ChartSpec spec, List<Map<String, Object>> points,
                            List<Map<String, Object>> previous, String perUnit, String compareLabel) {
        int m = spec.metrics().length;
        long total = 0;
        long totalPrev = 0;
        long max = 0;
        long[] peakValue = new long[m];
        int[] peakIndex = new int[m];
        Arrays.fill(peakIndex, -1);
        for (int i = 0; i < points.size(); i++) {
            for (int k = 0; k < m; k++) {
                long v = number(points.get(i), spec.metrics()[k]);
                total += v;
                max = Math.max(max, v);
                if (v > peakValue[k]) {
                    peakValue[k] = v;
                    peakIndex[k] = i;
                }
            }
        }
        for (Map<String, Object> p : previous) {
            for (String key : spec.metrics()) totalPrev += number(p, key);
        }
        boolean rate = spec.rate();
        if (spec.totalMetric() != null) {
            // The headline counts one series only (e.g. masters rapprochés, not new + rapprochés).
            total = sum(points, spec.totalMetric());
            totalPrev = sum(previous, spec.totalMetric());
        }
        if (rate) {
            // Overall rate of the period, not the sum of the daily rates.
            total = ratePerMille(sum(points, "masters_attached"), sum(points, "masters_new"));
            totalPrev = ratePerMille(sum(previous, "masters_attached"), sum(previous, "masters_new"));
        }
        long niceMax = rate ? Math.min(1000, Math.max(100, niceCeil(max))) : niceCeil(max);
        boolean compact = m > 1;

        StringBuilder h = new StringBuilder();
        h.append("<table role='presentation' width='100%' cellpadding='0' cellspacing='0' bgcolor='#FFFFFF' ")
         .append("style='background-color:#FFFFFF;border-radius:14px;border-collapse:separate;'>")
         .append("<tr><td style='padding:17px 16px 14px;'>")
         // Title, total and comparison.
         .append("<table role='presentation' width='100%' cellpadding='0' cellspacing='0'><tr><td valign='top'>")
         .append("<div style='font-size:14px;font-weight:bold;color:").append(NAVY)
         .append(";line-height:20px'>").append(escape(spec.title())).append("</div>")
         .append("<div style='font-size:10px;color:").append(MUTED).append(";line-height:16px'>")
         .append(escape(spec.subtitle())).append("</div></td>")
         .append("<td align='right' valign='top' style='white-space:nowrap'>")
         .append("<div style='font-size:20px;line-height:24px;font-weight:bold;color:").append(TEXT).append("'>")
         .append(rate ? fmtRate(total) : fmt(total)).append("</div></td></tr></table>")
         .append("<div style='margin:6px 0 2px;'>")
         .append(rate
                 ? deltaPoints(total, totalPrev, compareLabel + " (" + fmtRate(totalPrev) + ")")
                 : deltaPill(total, totalPrev, spec.upIsBad(), compareLabel + " (" + fmt(totalPrev) + ")"))
         .append("</div>");

        // Legend for multi-series charts.
        if (m > 1) {
            h.append("<div style='margin:6px 0 0;font-size:10px'>");
            for (int k = 0; k < m; k++) {
                h.append("<span style='color:").append(spec.colors()[k]).append("'>&#9632;</span> ")
                 .append("<span style='color:").append(MUTED).append("'>")
                 .append(escape(spec.names()[k])).append("</span>&nbsp;&nbsp;");
            }
            h.append("</div>");
        }

        // Plot: rows = headroom, upper half, lower half (baseline under it); first column = y axis.
        int half = PLOT_HEIGHT / 2;
        int[] rowHeights = {HEADROOM, half, half};
        h.append("<table role='presentation' width='100%' cellpadding='0' cellspacing='0' ")
         .append("style='table-layout:fixed;border-collapse:collapse;margin-top:8px;'>");
        h.append("<col width='30'>");
        for (int i = 0; i < points.size() * m; i++) h.append("<col>");

        for (int row = 0; row < 3; row++) {
            String border = row == 0 ? "" : "border-top:1px solid " + GRID + ";";
            String bottom = row == 2 ? "border-bottom:1px solid " + AXIS + ";" : "";
            h.append("<tr>");
            // Y-axis labels sit on the gridlines.
            h.append("<td valign='top' height='").append(rowHeights[row]).append("' style='height:")
             .append(rowHeights[row]).append("px;padding:0 4px 0 0;font-size:9px;line-height:10px;color:")
             .append(MUTED).append(";text-align:right;").append(border).append(bottom).append("'>");
            if (row == 1) h.append(rate ? fmtRateShort(niceMax) : fmtCompact(niceMax, true));
            if (row == 2) h.append(rate ? fmtRateShort(niceMax / 2) : fmtCompact(niceMax / 2, true));
            h.append("</td>");

            for (int i = 0; i < points.size(); i++) {
                for (int k = 0; k < m; k++) {
                    long v = number(points.get(i), spec.metrics()[k]);
                    int bar = niceMax <= 0 || v <= 0 ? 0
                            : Math.max(2, (int) Math.round(v * (double) PLOT_HEIGHT / niceMax));
                    boolean peak = i == peakIndex[k] && v > 0;
                    String color = peak ? spec.colors()[k] : blend(spec.colors()[k], 0.35);
                    h.append("<td valign='bottom' align='center' height='").append(rowHeights[row])
                     .append("' style='height:").append(rowHeights[row]).append("px;padding:0;")
                     .append(border).append(bottom).append("'>")
                     .append(barSegment(row, bar, half, v,
                             rate ? fmtRateShort(v) : fmtCompact(v, compact), color, peak, m))
                     .append("</td>");
                }
            }
            h.append("</tr>");
        }

        // X-axis labels; "0" under the y axis.
        h.append("<tr><td valign='top' style='padding:3px 4px 0 0;font-size:9px;line-height:10px;color:")
         .append(MUTED).append(";text-align:right;'>").append(rate ? "0 %" : "0").append("</td>");
        for (int i = 0; i < points.size(); i++) {
            boolean isPeak = false;
            for (int k = 0; k < m; k++) isPeak |= peakIndex[k] == i;
            h.append("<td colspan='").append(m).append("' align='center' style='padding-top:6px;color:")
             .append(isPeak ? NAVY : MUTED).append(";font-size:9px;white-space:nowrap;")
             .append(isPeak ? "font-weight:bold;" : "").append("'>")
             .append(escape(chartLabel(points.get(i)))).append("</td>");
        }
        h.append("</tr></table>");

        // Footer: average (or overall rate) and peak.
        int mainPeak = peakIndex[m - 1] >= 0 ? peakIndex[m - 1] : peakIndex[0];
        long peak = peakValue[m - 1] > 0 ? peakValue[m - 1] : peakValue[0];
        h.append("<div style='margin-top:9px;font-size:10px;line-height:15px;color:").append(MUTED).append(";'>");
        if (rate) {
            h.append("Taux global <b style='color:").append(TEXT).append(";'>").append(fmtRate(total))
             .append("</b> (").append(fmt(sum(points, "masters_attached"))).append(" / ")
             .append(fmt(sum(points, "masters_new"))).append(")");
        } else {
            boolean perSeries = m > 1 && spec.totalMetric() == null;
            long avg = points.isEmpty() ? 0 : Math.round(total / (double) (points.size() * (perSeries ? m : 1)));
            h.append("Moy. <b style='color:").append(TEXT).append(";'>").append(fmt(avg)).append("</b> ")
             .append(escape(perUnit + (perSeries ? " par série" : "")));
        }
        if (mainPeak >= 0) {
            h.append(" &nbsp;&middot;&nbsp; Pic <b style='color:").append(TEXT).append(";'>")
             .append(escape(chartLabel(points.get(mainPeak)))).append("</b> (")
             .append(rate ? fmtRate(peak) : fmt(peak)).append(")");
        }
        h.append("</div></td></tr></table>");
        return h.toString();
    }

    /**
     * Content of one plot cell. Row 0 = headroom, row 1 = upper half, row 2 = lower half.
     * The value label goes right above the bar, or at the bottom of the row above when the
     * cell holding the top of the bar has no room left for it.
     */
    private static String barSegment(int row, int bar, int half, long value, String label,
                                     String color, boolean peak, int seriesCount) {
        int fillLower = Math.min(bar, half);
        int fillUpper = Math.max(0, Math.min(bar - half, half));
        int fill = row == 2 ? fillLower : row == 1 ? fillUpper : 0;

        // Row whose cell holds the top of the bar (2 = lower, 1 = upper).
        int topRow = bar > half ? 1 : 2;
        int freeInTopRow = topRow == 2 ? half - fillLower : half - fillUpper;
        int labelRow = value <= 0 ? -1 : (freeInTopRow >= LABEL_HEIGHT ? topRow : topRow - 1);

        int barWidth = seriesCount > 1 ? 11 : 20;
        StringBuilder h = new StringBuilder();
        if (row == labelRow) {
            h.append("<div style='font-size:9px;line-height:").append(LABEL_HEIGHT).append("px;height:")
             .append(LABEL_HEIGHT).append("px;white-space:nowrap;color:").append(peak ? NAVY : MUTED)
             .append(";").append(peak ? "font-weight:bold;" : "").append("'>")
             .append(label).append("</div>");
        }
        if (fill > 0) {
            h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='")
             .append(barWidth).append("' align='center'><tr><td height='").append(fill)
             .append("' bgcolor='").append(color).append("' style='height:").append(fill)
             .append("px;width:").append(barWidth).append("px;background-color:").append(color)
             .append(";font-size:0;line-height:0;'>&nbsp;</td></tr></table>");
        }
        return h.toString();
    }

    private static String chartLabel(Map<String, Object> row) {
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
    private static List<Map<String, Object>> aggregateToFiveDayBuckets(List<Map<String, Object>> days) {
        List<Map<String, Object>> out = new ArrayList<>();
        String[] metrics = {"golden_created", "golden_updated", "rejected", "suspects",
                "job_errors", "job_total", "notif_errors", "notif_total",
                "masters_new", "masters_attached"};
        for (int start = 0; start < days.size(); start += 5) {
            int end = Math.min(start + 5, days.size());
            Map<String, Object> bucket = new LinkedHashMap<>();
            String first = String.valueOf(days.get(start).get("day"));
            try {
                bucket.put("label", LocalDate.parse(first.substring(0, 10)).format(SHORT_DATE_FORMAT));
            } catch (Exception ignored) {
                bucket.put("label", first.substring(0, Math.min(5, first.length())));
            }
            for (String metric : metrics) {
                long sum = 0;
                for (int i = start; i < end; i++) sum += number(days.get(i), metric);
                bucket.put(metric, sum);
            }
            out.add(bucket);
        }
        return out;
    }

    /**
     * Top of the y axis: a round number at or above the maximum, always even so that the
     * middle gridline is a whole number (small values: next even number; otherwise
     * 1, 2, 2.5, 5, 7.5 or 10 times a power of ten).
     */
    static long niceCeil(long value) {
        if (value <= 0) return 4;
        if (value < 10) return value % 2 == 0 ? value : value + 1;
        double exp = Math.pow(10, Math.floor(Math.log10(value)));
        double f = value / exp;
        boolean big = exp >= 100;   // 2.5 and 7.5 only when the middle value stays whole
        double nice = f <= 1 ? 1 : f <= 2 ? 2 : (f <= 2.5 && big) ? 2.5 : f <= 5 ? 5
                : (f <= 7.5 && big) ? 7.5 : 10;
        return Math.round(nice * exp);
    }

    // ---------- 04/05) Tables ----------

    private static String technicalTables(Map<String, List<Map<String, Object>>> sections) {
        StringBuilder h = new StringBuilder();
        for (Map.Entry<String, List<Map<String, Object>>> section : sections.entrySet()) {
            List<Map<String, Object>> rows = section.getValue();
            h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
             .append("bgcolor='#FFFFFF' style='background-color:#FFFFFF;border-collapse:separate;")
             .append("margin-bottom:10px;border-radius:12px;'><tr><td style='padding:15px 15px;'>")
             .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%'><tr>")
             .append("<td style='font-size:14px;line-height:21px;font-weight:bold;color:")
             .append(NAVY).append(";'>").append(escape(section.getKey())).append("</td>")
             .append("<td align='right' style='font-size:11px;color:").append(MUTED).append(";'>")
             .append(hasRows(rows) ? fmt(rows.size()) + " ligne(s)" : "").append("</td></tr></table>")
             .append("<div style='height:8px;font-size:0;line-height:0;'>&nbsp;</div>")
             .append(styledTable(rows))
             .append("</td></tr></table>");
        }
        return h.toString();
    }

    private static final Set<String> STATUS_COLUMNS = Set.of("status", "execution_status", "engine_status");

    private static String styledTable(List<Map<String, Object>> rows) {
        if (!hasRows(rows)) {
            return "<div style='font-size:12px;padding:4px 0;color:" + GREEN + ";'>"
                    + "&#10003; Aucun &eacute;l&eacute;ment</div>";
        }
        List<String> columns = new ArrayList<>(rows.get(0).keySet());
        StringBuilder h = new StringBuilder();
        h.append("<table border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='width:100%;border-collapse:collapse;table-layout:auto;'>")
         .append("<tr bgcolor='#EDF3FA' style='background-color:#EDF3FA;'>");
        for (String col : columns) {
            h.append("<th align='left' style='font-family:Arial,sans-serif;color:#536680;")
             .append("font-size:10px;line-height:16px;text-align:left;padding:8px 6px;")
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
                String text = value == null ? "" : String.valueOf(value);
                h.append("<td valign='top' style='font-family:Arial,sans-serif;font-size:10px;")
                 .append("color:#30415A;line-height:16px;padding:8px 6px;vertical-align:top;")
                 .append("border-bottom:1px solid #F0F3F8;overflow-wrap:anywhere;word-break:break-word;'>")
                 .append(STATUS_COLUMNS.contains(col.toLowerCase(Locale.ROOT)) ? statusBadge(text) : escape(text))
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

    private static String statusBadge(String status) {
        String s = status.toUpperCase(Locale.ROOT);
        String fg;
        String bg;
        if (s.equals("FAILED") || s.equals("ERROR") || s.contains("STOPPED") || s.equals("NO_BATCH_FOUND")) {
            fg = "#C2403F";
            bg = "#FDECEC";
        } else if (s.equals("SUSPENDED") || s.equals("RUNNING") || s.equals("PENDING")) {
            fg = "#A86A0C";
            bg = "#FDF3E1";
        } else if (s.equals("DONE") || s.equals("SUCCESS") || s.equals("COMPLETED") || s.equals("OK")) {
            fg = GREEN;
            bg = "#E3F6F1";
        } else {
            fg = "#536680";
            bg = "#EEF1F6";
        }
        return "<span style='display:inline-block;padding:1px 7px;border-radius:8px;font-size:9px;white-space:nowrap;"
                + "font-weight:bold;letter-spacing:.3px;color:" + fg + ";background-color:" + bg + ";'>"
                + escape(status) + "</span>";
    }

    // ---------- Helpers ----------

    // ---------- Rapprochement (matching) ----------

    /** Adds match_rate_pm (per mille of new masters attached to an existing golden) to each row. */
    static List<Map<String, Object>> withMatchRate(List<Map<String, Object>> rows) {
        for (Map<String, Object> row : rows) {
            row.put("match_rate_pm", ratePerMille(number(row, "masters_attached"), number(row, "masters_new")));
        }
        return rows;
    }

    private static long ratePerMille(long part, long whole) {
        return whole <= 0 ? 0 : Math.round(part * 1000.0 / whole);
    }

    private static long sum(List<Map<String, Object>> rows, String key) {
        long total = 0;
        for (Map<String, Object> row : rows) total += number(row, key);
        return total;
    }

    /** Per mille -> "41,2 %". */
    private static String fmtRate(long perMille) {
        return String.format(FR, "%.1f", perMille / 10.0) + " %";
    }

    /** Per mille -> "41 %" (bar labels and axis). */
    private static String fmtRateShort(long perMille) {
        return Math.round(perMille / 10.0) + " %";
    }

    /** Difference between two rates, in percentage points. */
    private static String deltaPoints(long current, long previous, String suffix) {
        long diff = current - previous;   // per mille: 10 = 1 point
        int direction = Math.abs(diff) < 5 ? 0 : (diff > 0 ? 1 : -1);
        String arrow = direction > 0 ? "&#9650;" : direction < 0 ? "&#9660;" : "=";
        String text = direction == 0 ? "stable"
                : (diff > 0 ? "+" : "&minus;") + String.format(FR, "%.1f", Math.abs(diff) / 10.0) + " pt";
        String fg = direction == 0 ? MUTED : "#3159C9";
        String bg = direction == 0 ? "#EEF1F6" : "#E8EFFE";
        return "<span style='display:inline-block;padding:2px 8px;border-radius:10px;font-size:10px;"
                + "line-height:16px;font-weight:bold;color:" + fg + ";background-color:" + bg + ";'>"
                + arrow + " " + text + "</span><span style='font-size:10px;color:" + MUTED + ";'>&nbsp; "
                + escape(suffix) + "</span>";
    }

    private static String stockPill() {
        return "<span style='display:inline-block;padding:2px 8px;border-radius:10px;font-size:10px;"
                + "line-height:16px;font-weight:bold;color:" + MUTED + ";background-color:#EEF1F6;'>"
                + "&#9679; &eacute;tat actuel</span><span style='font-size:10px;color:" + MUTED
                + ";'>&nbsp; duplicate manager</span>";
    }

    /** Mixes a colour with white; ratio 0 = unchanged, 1 = white. */
    static String blend(String hex, double ratio) {
        int r = Integer.parseInt(hex.substring(1, 3), 16);
        int g = Integer.parseInt(hex.substring(3, 5), 16);
        int b = Integer.parseInt(hex.substring(5, 7), 16);
        r = (int) Math.round(r + (255 - r) * ratio);
        g = (int) Math.round(g + (255 - g) * ratio);
        b = (int) Math.round(b + (255 - b) * ratio);
        return String.format("#%02X%02X%02X", r, g, b);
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
                .replace(' ', ' ')
                .replace(' ', ' ');
    }

    /** 1 234 stays as is; with compact=true or from 10 000, values become 1,2k / 12,3k. */
    private static String fmtCompact(long n, boolean compact) {
        if (n < 1000 || (!compact && n < 10_000)) return fmt(n);
        double k = n / 1000.0;
        String s = k >= 100 ? String.valueOf(Math.round(k))
                : String.format(FR, "%.1f", k).replace(",0", "");
        return s + "k";
    }

    private static String fmtPct(double pct) {
        return pct >= 10 ? String.valueOf(Math.round(pct)) : String.format(FR, "%.1f", pct);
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
