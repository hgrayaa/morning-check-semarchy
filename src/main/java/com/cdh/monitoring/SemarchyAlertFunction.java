package com.cdh.monitoring;

import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.TimerTrigger;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.DayOfWeek;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;


public class SemarchyAlertFunction {

    private static final String CRON = "0 */5 * * * *";

    private static final String MONITORING_TIMEZONE =
            getenv("MONITORING_TIMEZONE", "Europe/Paris");

    private static final int MONITORING_START_HOUR =
            Integer.parseInt(getenv("MONITORING_START_HOUR", "7"));

    private static final int MONITORING_END_HOUR =
            Integer.parseInt(getenv("MONITORING_END_HOUR", "22"));

    private static final int ENGINE_IDLE_MINUTES =
            Integer.parseInt(getenv("ENGINE_IDLE_MINUTES", "15"));

    private static final int JOB_BLOCKED_MINUTES =
            Integer.parseInt(getenv("JOB_BLOCKED_MINUTES", "15"));

    private static final int RUNNING_JOB_MAX_MINUTES =
            Integer.parseInt(getenv("RUNNING_JOB_MAX_MINUTES", "30"));

    /**
     * Long batch jobs that may legitimately run for more than RUNNING_JOB_MAX_MINUTES and must
     * not raise the "RUNNING too long" alert. Comma-separated fragments of the job name,
     * case-insensitive (e.g. "Migration" excludes JI_Account_Migration, JI_MasterList_Migration...).
     */
    private static final List<String> RUNNING_JOB_EXCLUDED =
            parseList(getenv("RUNNING_JOB_EXCLUDED", "Migration,NextBI,BVD,DNB_Batch"));
    
    private static final boolean SKIP_WEEKEND =
        Boolean.parseBoolean(getenv("SKIP_WEEKEND", "true"));

    private static String sqlBlockedJobs(int minutes) {
        return """
            select
              mdl."name" as datalocation,
              mib.job_name,
              mib.status,
              mib.upddate,
              now() - mib.upddate as age,
              mib.batchid,
              left(coalesce(mib.job_message,''), 250) as job_message
            from semarchy_repository.mta_integ_batch mib
            join semarchy_repository.mta_data_location mdl
              on mdl."uuid" = mib.o_datalocation
            where mib.status in ('SUSPENDED','FAILED')
            order by mib.upddate asc;
            """;
    }

    private static String sqlRunningJobsOverXMinutes(int minutes) {
        return """
            select
              mdl."name" as datalocation,
              mib.job_name,
              mib.status,
              mib.job_start_date,
              mib.cur_task_name,
              mib.cur_task_start_date,
              now() - mib.job_start_date as running_since,
              mib.batchid,
              mib.job_queue_name,
              mib.job_nb_exec,
              left(coalesce(mib.job_message,''), 500) as job_message
            from semarchy_repository.mta_integ_batch mib
            left join semarchy_repository.mta_data_location mdl
              on mdl."uuid" = mib.o_datalocation
            where mib.status = 'RUNNING'
              and mib.job_start_date < now() - (%d * interval '1 minute')
              %s
            order by mib.job_start_date asc;
            """.formatted(minutes, excludedJobsFilter(RUNNING_JOB_EXCLUDED));
    }

    /** "and not (job_name ilike any (array['%migration%', ...]))", or "" when nothing is excluded. */
    static String excludedJobsFilter(List<String> fragments) {
        if (fragments.isEmpty()) return "";
        StringBuilder patterns = new StringBuilder();
        for (String f : fragments) {
            // Escape LIKE wildcards (backslash is PostgreSQL's default LIKE escape) and quotes.
            String literal = f.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                    .replace("'", "''");
            if (patterns.length() > 0) patterns.append(", ");
            patterns.append("'%").append(literal).append("%'");
        }
        return "and not (coalesce(mib.job_name,'') ilike any (array[" + patterns + "]))";
    }

    private static List<String> parseList(String csv) {
        List<String> out = new java.util.ArrayList<>();
        for (String part : csv.split(",")) {
            if (!part.isBlank()) out.add(part.trim());
        }
        return out;
    }

    private static final String SQL_DATA_NOTIF_ERRORS = """
        select
          x.notif_name,
          x.execution_status,
          x.event_ts,
          x.attempt_count,
          x.record_count,
          x.message_count,
          left(coalesce(x.error_message,''), 350) as error_message
        from (
          select
            dn."name" as notif_name,
            dnl.execution_status,
            coalesce(dnl."timestamp", dnl.upddate, dnl.credate) as event_ts,
            dnl.attempt_count,
            dnl.record_count,
            dnl.message_count,
            dnl.error_message,
            row_number() over (
              partition by dn."name"
              order by coalesce(dnl."timestamp", dnl.upddate, dnl.credate) desc
            ) as rn
          from semarchy_repository.mta_data_notif_log dnl
          join semarchy_repository.mta_data_notif dn
            on dn."uuid" = dnl.r_datanotif
        ) x
        where x.rn = 1
          and (
            x.execution_status in ('FAILED','SUSPENDED')
            or x.error_message is not null
          )
        order by x.event_ts desc;

        """;

    private static String sqlEngineProbablyStopped(int minutes) {
        return """
            select
              max(upddate) as last_batch_execution,
              now() - max(upddate) as age,
              case
                when max(upddate) is null then 'NO_BATCH_FOUND'
                when max(upddate) < now() - (%d * interval '1 minute') then 'ENGINE_PROBABLY_STOPPED'
                else 'OK'
              end as engine_status
            from semarchy_repository.mta_integ_batch
            having max(upddate) is null
                or max(upddate) < now() - (%d * interval '1 minute');
            """.formatted(minutes, minutes);
    }

    @FunctionName("SemarchyAlertMonitoring")
    public void run(
            @TimerTrigger(name = "timerInfo", schedule = CRON) String timerInfo,
            final ExecutionContext context
    ) {
        var log = context.getLogger();
        log.info("SemarchyAlertMonitoring START - timerInfo=" + timerInfo);

        try {
            ZonedDateTime currentTime = ZonedDateTime.now(ZoneId.of(MONITORING_TIMEZONE));
            int currentHour = currentTime.getHour();

            if (SKIP_WEEKEND && isWeekend(currentTime)) {
                log.info("Monitoring ignored during weekend. Current time="
                        + currentTime
                        + ", timezone="
                        + MONITORING_TIMEZONE);
                return;
            }    
            
            if (currentHour < MONITORING_START_HOUR || currentHour >= MONITORING_END_HOUR) {
                log.info("Monitoring ignored during night period. Current time="
                        + currentTime
                        + ", allowed window="
                        + MONITORING_START_HOUR
                        + "h-"
                        + MONITORING_END_HOUR
                        + "h, timezone="
                        + MONITORING_TIMEZONE);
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

            String jdbcUrl = "jdbc:postgresql://" + dbHost + ":" + dbPort + "/" + dbName + "?sslmode=require";

            List<Map<String, Object>> blockedJobs =
                    DbUtil.query(jdbcUrl, dbUser, dbPass, sqlBlockedJobs(JOB_BLOCKED_MINUTES));

            List<Map<String, Object>> runningLongJobs =
                    DbUtil.query(jdbcUrl, dbUser, dbPass, sqlRunningJobsOverXMinutes(RUNNING_JOB_MAX_MINUTES));

            log.info("JOB_BLOCKED_MINUTES=" + JOB_BLOCKED_MINUTES);
            log.info("blockedJobs size = " + (blockedJobs == null ? -1 : blockedJobs.size()));
            log.info("RUNNING_JOB_MAX_MINUTES=" + RUNNING_JOB_MAX_MINUTES
                    + ", RUNNING_JOB_EXCLUDED=" + RUNNING_JOB_EXCLUDED);
            log.info("runningLongJobs size = " + (runningLongJobs == null ? -1 : runningLongJobs.size()));

            List<Map<String, Object>> notifErrors =
                    DbUtil.query(jdbcUrl, dbUser, dbPass, SQL_DATA_NOTIF_ERRORS);

            List<Map<String, Object>> engineStopped =
                    DbUtil.query(jdbcUrl, dbUser, dbPass, sqlEngineProbablyStopped(ENGINE_IDLE_MINUTES));

            boolean hasAlert =
                    hasRows(blockedJobs)
                            || hasRows(runningLongJobs)
                            || hasRows(notifErrors)
                            || hasRows(engineStopped);

            if (!hasAlert) {
                log.info("No alert detected. No email sent.");
                return;
            }

            String now = currentTime.toLocalDateTime().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"));
            int incidents = blockedJobs.size() + runningLongJobs.size() + notifErrors.size()
                    + (hasRows(engineStopped) ? 1 : 0);
            String subject = "[ALERT] MDM Account Monitoring - " + envName + " - " + now
                    + " - " + incidents + " incident(s)";

            String html = buildHtml(envName, now, blockedJobs, runningLongJobs, notifErrors, engineStopped);

            MailUtil.sendHtml(
                    smtpHost,
                    smtpPort,
                    smtpUser,
                    smtpPass,
                    mailFrom,
                    mailTo,
                    subject,
                    html
            );

            log.info("Alert email sent. blockedJobs="
                    + blockedJobs.size()
                    + ", runningLongJobs="
                    + runningLongJobs.size()
                    + ", notifErrors="
                    + notifErrors.size()
                    + ", engineAlerts="
                    + engineStopped.size());

        } catch (Exception e) {
            log.severe("SemarchyAlertMonitoring FAILED: "
                    + e.getClass().getName()
                    + " - "
                    + e.getMessage());

            Throwable c = e.getCause();
            int depth = 0;

            while (c != null && depth < 10) {
                log.severe("Caused by: "
                        + c.getClass().getName()
                        + " - "
                        + c.getMessage());
                c = c.getCause();
                depth++;
            }

            e.printStackTrace();

        } finally {
            log.info("SemarchyAlertMonitoring END");
        }
    }

    // =====================================================================================
    // HTML (same visual language as the Morning Pulse; tables and inline styles only,
    // so that Outlook renders it the same way)
    // =====================================================================================

    private static final String BG = "#EEF2F8";
    private static final String NAVY = "#142440";
    private static final String TEXT = "#1B2B46";
    private static final String MUTED = "#75839B";
    private static final String CORAL = "#EE6A69";
    private static final String AMBER = "#E7A23B";
    private static final String PINK = "#E66CA4";
    private static final String TEAL = "#10B6A4";
    private static final String GREEN = "#15816F";

    private static final java.util.Set<String> STATUS_COLUMNS =
            java.util.Set.of("status", "execution_status", "engine_status");
    private static final java.util.Set<String> MESSAGE_COLUMNS =
            java.util.Set.of("job_message", "error_message");

    static String buildHtml(
            String env,
            String now,
            List<Map<String, Object>> blockedJobs,
            List<Map<String, Object>> runningLongJobs,
            List<Map<String, Object>> notifErrors,
            List<Map<String, Object>> engineStopped
    ) {
        int incidents = size(blockedJobs) + size(runningLongJobs) + size(notifErrors)
                + (hasRows(engineStopped) ? 1 : 0);

        StringBuilder h = new StringBuilder(32_768);
        h.append("<!DOCTYPE html><html lang='fr'><head>")
         .append("<meta charset='UTF-8'><meta name='viewport' content='width=device-width, initial-scale=1'>")
         .append("<title>ELIS - MDM Alert Monitoring</title></head>")
         .append("<body bgcolor='").append(BG).append("' style='margin:0;padding:0;background-color:").append(BG)
         .append(";font-family:Arial,Helvetica,sans-serif;color:").append(TEXT).append(";'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' bgcolor='")
         .append(BG).append("' style='border-collapse:collapse;background-color:").append(BG).append(";'>")
         .append("<tr><td align='center' style='padding:24px 12px 34px;'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='760'")
         .append(" style='width:100%;max-width:760px;border-collapse:collapse;'>");

        // Header: state badge, title, context and one tile per rule.
        h.append("<tr><td><table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("bgcolor='").append(NAVY).append("' style='background-color:").append(NAVY)
         .append(";border-radius:20px;border-collapse:separate;'><tr><td style='padding:28px 32px 26px;'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%'>")
         .append("<tr><td style='font-size:11px;letter-spacing:2px;font-weight:bold;color:#9EB7D6;'>")
         .append("ELIS &nbsp; / &nbsp; CUSTOMER DATA HUB</td><td align='right'>")
         .append("<span style='display:inline-block;padding:5px 11px;border-radius:20px;font-size:10px;")
         .append("font-weight:bold;letter-spacing:1px;background-color:#4A2233;color:#FFB3AE;'>")
         .append("&#9679;&nbsp; ALERTE &middot; ").append(incidents).append(" INCIDENT")
         .append(incidents > 1 ? "S" : "").append("</span></td></tr></table>")
         .append("<p style='font-size:32px;line-height:37px;letter-spacing:-1px;font-weight:bold;")
         .append("color:#FFFFFF;margin:20px 0 6px;'>Alert Monitor<span style='color:").append(CORAL)
         .append(";'>.</span></p>")
         .append("<p style='font-size:13px;line-height:21px;color:#B8C9E2;margin:0;'>")
         .append(escape(env)).append(" &nbsp;&bull;&nbsp; ").append(escape(now))
         .append(" &nbsp;&bull;&nbsp; contr&ocirc;le toutes les 5 min, ")
         .append(MONITORING_START_HOUR).append(" h &ndash; ").append(MONITORING_END_HOUR).append(" h ")
         .append(escape(MONITORING_TIMEZONE)).append("</p>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='margin-top:20px;border-collapse:separate;'><tr>")
         .append(healthTile("Jobs SUSPENDED / FAILED", String.valueOf(size(blockedJobs)), !hasRows(blockedJobs), true))
         .append(healthTile("Jobs RUNNING &gt; " + RUNNING_JOB_MAX_MINUTES + " min",
                 String.valueOf(size(runningLongJobs)), !hasRows(runningLongJobs), false))
         .append(healthTile("Notifications", String.valueOf(size(notifErrors)), !hasRows(notifErrors), false))
         .append(healthTile("Moteur", hasRows(engineStopped) ? "&Agrave; v&eacute;rifier" : "OK",
                 !hasRows(engineStopped), false))
         .append("</tr></table></td></tr></table></td></tr>");

        h.append("<tr><td style='padding:18px 0 0;'>");

        if (hasRows(blockedJobs)) {
            h.append(card("Jobs SUSPENDED / FAILED", blockedJobs, CORAL, new String[]{
                    "Ouvrir Semarchy &gt; Application Builder &gt; Management &gt; Moteur d&rsquo;ex&eacute;cution.",
                    "Red&eacute;marrer le job depuis le moteur d&rsquo;ex&eacute;cution.",
                    "Analyser ensuite l&rsquo;erreur indiqu&eacute;e dans <b>job_message</b>."}));
        }
        if (hasRows(runningLongJobs)) {
            h.append(card("Jobs RUNNING depuis plus de " + RUNNING_JOB_MAX_MINUTES + " minutes",
                    runningLongJobs, AMBER, new String[]{
                    "Ouvrir Semarchy &gt; Application Builder &gt; Management &gt; Moteur d&rsquo;ex&eacute;cution.",
                    "V&eacute;rifier le job RUNNING et sa t&acirc;che courante (<b>cur_task_name</b>, "
                            + "<b>cur_task_start_date</b>).",
                    "Contr&ocirc;ler <b>job_message</b>.",
                    "Si le job est bloqu&eacute;, analyser les logs applicatifs puis le relancer si n&eacute;cessaire.",
                    "Jobs longs exclus de cette r&egrave;gle (RUNNING_JOB_EXCLUDED) : "
                            + (RUNNING_JOB_EXCLUDED.isEmpty() ? "aucun"
                               : escape(String.join(", ", RUNNING_JOB_EXCLUDED))) + "."}));
        }
        if (hasRows(notifErrors)) {
            h.append(card("Data Notifications en erreur ou suspendues", notifErrors, PINK, new String[]{
                    "Ouvrir Semarchy &gt; Application Builder &gt; Management &gt; Notifications des donn&eacute;es.",
                    "Double-cliquer sur la notification en erreur et d&eacute;plier l&rsquo;instance suspendue.",
                    "Afficher les derniers journaux et analyser l&rsquo;erreur de suspension.",
                    "Bouton d&rsquo;action &gt; <b>traiter ces instances de notifications en un lot</b>."}));
        }
        if (hasRows(engineStopped)) {
            h.append(card("Moteur Semarchy probablement arr&ecirc;t&eacute; (aucun batch depuis plus de "
                    + ENGINE_IDLE_MINUTES + " min)", engineStopped, CORAL, new String[]{
                    "Ouvrir Semarchy &gt; Application Builder &gt; Management &gt; Moteur d&rsquo;ex&eacute;cution.",
                    "V&eacute;rifier l&rsquo;&eacute;tat du moteur.",
                    "Cliquer sur le bouton <b>Play</b> vert pour red&eacute;marrer le moteur.",
                    "Attendre la prochaine ex&eacute;cution automatique (5 min) pour confirmer le retour &agrave; la normale."}));
        }

        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='margin-top:14px;'><tr><td style='padding:14px 10px;font-size:11px;color:#8793A6;")
         .append("line-height:18px;text-align:center;'>")
         .append("G&eacute;n&eacute;r&eacute; automatiquement par Azure Functions &middot; Java 17 ")
         .append("&middot; ELIS MDM Monitoring<br>Ce mail n&rsquo;est envoy&eacute; que si au moins ")
         .append("une anomalie est d&eacute;tect&eacute;e.</td></tr></table>");

        h.append("</td></tr></table></td></tr></table></body></html>");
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

    /** One white card per rule in alert: title, count, numbered actions, then the rows. */
    private static String card(String titleHtml, List<Map<String, Object>> rows, String accent, String[] steps) {
        StringBuilder h = new StringBuilder();
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("bgcolor='#FFFFFF' style='background-color:#FFFFFF;border-collapse:separate;")
         .append("border-radius:14px;margin-bottom:14px;'><tr><td style='padding:18px 18px 16px;")
         .append("border-left:4px solid ").append(accent).append(";border-radius:14px;'>")
         .append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%'><tr>")
         .append("<td style='font-size:16px;line-height:22px;font-weight:bold;color:").append(NAVY).append(";'>")
         .append(titleHtml).append("</td><td align='right' valign='top'>")
         .append("<span style='display:inline-block;padding:2px 10px;border-radius:10px;font-size:11px;")
         .append("font-weight:bold;color:#FFFFFF;background-color:").append(accent).append(";'>")
         .append(rows.size()).append("</span></td></tr></table>");

        // Recommended actions.
        h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("bgcolor='#F6F8FC' style='background-color:#F6F8FC;border-radius:10px;margin:12px 0 14px;'>")
         .append("<tr><td style='padding:11px 14px 9px;'>")
         .append("<div style='font-size:10px;font-weight:bold;letter-spacing:1px;color:").append(MUTED)
         .append(";margin-bottom:6px;'>ACTIONS RECOMMAND&Eacute;ES</div>");
        for (int i = 0; i < steps.length; i++) {
            h.append("<table role='presentation' border='0' cellpadding='0' cellspacing='0'><tr>")
             .append("<td valign='top' style='padding:0 8px 5px 0;'><span style='display:inline-block;")
             .append("width:18px;height:18px;line-height:18px;border-radius:9px;text-align:center;")
             .append("font-size:10px;font-weight:bold;color:#FFFFFF;background-color:").append(accent)
             .append(";'>").append(i + 1).append("</span></td>")
             .append("<td valign='top' style='padding:0 0 5px;font-size:12px;line-height:18px;color:")
             .append(TEXT).append(";'>").append(steps[i]).append("</td></tr></table>");
        }
        h.append("</td></tr></table>");

        h.append(styledTable(rows)).append("</td></tr></table>");
        return h.toString();
    }

    private static String styledTable(List<Map<String, Object>> rows) {
        List<String> columns = new java.util.ArrayList<>(rows.get(0).keySet());
        // Give message columns room only when they actually hold text.
        java.util.Set<String> wideColumns = new java.util.HashSet<>();
        for (String col : columns) {
            if (!MESSAGE_COLUMNS.contains(col.toLowerCase(java.util.Locale.ROOT))) continue;
            for (Map<String, Object> row : rows) {
                Object v = row.get(col);
                if (v != null && !String.valueOf(v).isBlank()) {
                    wideColumns.add(col);
                    break;
                }
            }
        }
        StringBuilder h = new StringBuilder();
        h.append("<table border='0' cellpadding='0' cellspacing='0' width='100%' ")
         .append("style='width:100%;border-collapse:collapse;table-layout:auto;'>")
         .append("<tr bgcolor='#EDF3FA' style='background-color:#EDF3FA;'>");
        for (String col : columns) {
            h.append("<th align='left' style='font-family:Arial,sans-serif;color:#536680;font-size:10px;")
             .append("line-height:15px;text-align:left;padding:8px 6px;overflow-wrap:anywhere;'>")
             .append(escape(col)).append("</th>");
        }
        h.append("</tr>");
        for (int i = 0; i < rows.size(); i++) {
            Map<String, Object> row = rows.get(i);
            h.append(i % 2 == 0
                    ? "<tr bgcolor='#FFFFFF' style='background-color:#FFFFFF;'>"
                    : "<tr bgcolor='#F7FAFD' style='background-color:#F7FAFD;'>");
            for (String col : columns) {
                Object value = row.get(col);
                String text = value == null ? "" : String.valueOf(value);
                String key = col.toLowerCase(java.util.Locale.ROOT);
                boolean message = wideColumns.contains(col);
                h.append("<td valign='top' style='font-family:Arial,sans-serif;font-size:10px;color:#30415A;")
                 .append("line-height:16px;padding:8px 6px;border-bottom:1px solid #F0F3F8;")
                 .append(message ? "width:34%;color:#7A3B3B;" : "")
                 .append("overflow-wrap:anywhere;word-break:break-word;'>")
                 .append(STATUS_COLUMNS.contains(key) ? statusBadge(text) : escape(text))
                 .append("</td>");
            }
            h.append("</tr>");
        }
        h.append("</table>");
        return h.toString();
    }

    private static String statusBadge(String status) {
        String s = status.toUpperCase(java.util.Locale.ROOT);
        String fg;
        String bg;
        if (s.equals("FAILED") || s.equals("ERROR") || s.contains("STOPPED") || s.equals("NO_BATCH_FOUND")) {
            fg = "#C2403F";
            bg = "#FDECEC";
        } else if (s.equals("SUSPENDED") || s.equals("RUNNING") || s.equals("PENDING")) {
            fg = "#A86A0C";
            bg = "#FDF3E1";
        } else if (s.equals("DONE") || s.equals("SUCCESS") || s.equals("OK")) {
            fg = GREEN;
            bg = "#E3F6F1";
        } else {
            fg = "#536680";
            bg = "#EEF1F6";
        }
        return "<span style='display:inline-block;padding:1px 7px;border-radius:8px;font-size:9px;"
                + "font-weight:bold;letter-spacing:.3px;white-space:nowrap;color:" + fg + ";background-color:"
                + bg + ";'>" + escape(status) + "</span>";
    }

    private static int size(List<Map<String, Object>> rows) {
        return rows == null ? 0 : rows.size();
    }

    private static boolean hasRows(List<Map<String, Object>> rows) {
        return rows != null && !rows.isEmpty();
    }

    private static String mustGet(String key) {
        String v = System.getenv(key);
        if (v == null || v.isBlank()) {
            throw new IllegalStateException("Missing app setting: " + key);
        }
        return v.trim();
    }

    private static String getenv(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v.trim();
    }

    private static String escape(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&#39;");
    }

    private static boolean isWeekend(ZonedDateTime dateTime) {
    DayOfWeek day = dateTime.getDayOfWeek();
    return day == DayOfWeek.SATURDAY || day == DayOfWeek.SUNDAY;
}
}
