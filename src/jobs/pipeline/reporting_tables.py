"""ReportingTablesPipeline: reporting and performance tables from Delta."""

import logging

from cloudpathlib import AnyPath

from jobs.config.schema import get_schema
from jobs.pipeline.base import BasePipeline

logger = logging.getLogger(__name__)

# Delta table name -> the table name the SQL uses (its SQLite name)
INPUT_TABLES = {
    "log": "log",
    "source": "source",
    "endpoint": "endpoint",
    "resource": "resource",
    "organisation": "organisation",
    "spec_provision": "provision",
    "spec_issue_type": "issue_type",
    "issue": "issue",
    "column_field": "column_field",
}

# One row per (source, pipeline): source.pipelines split on ';'
SOURCE_PIPELINE_SQL = """
    SELECT s.source, p.pipeline
    FROM source s
    LATERAL VIEW explode(split(s.pipelines, ';')) p AS pipeline
    WHERE p.pipeline != ''
"""

REPORTING_MOST_RECENT_LOG_SQL = """
    select t1.*
        from log t1
        inner join (
            SELECT endpoint,max(date(entry_date)) as most_recent_log_date
            FROM log
            GROUP BY endpoint
            ) t2 on t1.endpoint = t2.endpoint
        where date(t1.entry_date) = t2.most_recent_log_date
"""

REPORTING_HISTORIC_ENDPOINTS_SQL = """
        SELECT
        s.organisation,
        o.name,
        o.name as organisation_name,
        o.dataset,
        s.collection,
        sp.pipeline,
        l.endpoint,
        e.endpoint_url,
        s.licence,
        l.status,
        l.exception,
        l.resource,

        max(l.entry_date) as latest_log_entry_date,
        max_by(e.entry_date, l.entry_date) as endpoint_entry_date,
        max_by(e.end_date, l.entry_date) as endpoint_end_date,
        max_by(r.start_date, l.entry_date) as resource_start_date,
        max_by(r.end_date, l.entry_date) as resource_end_date

    FROM
        log l
        INNER JOIN source s on l.endpoint = s.endpoint
        INNER JOIN endpoint e on l.endpoint = e.endpoint
        INNER JOIN organisation o on o.organisation = replace(s.organisation, '-eng', '')
        INNER JOIN source_pipeline sp on s.source = sp.source
        LEFT JOIN resource r on l.resource = r.resource

    GROUP BY
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12
"""

REPORTING_LATEST_ENDPOINTS_SQL = """
SELECT *
            from (
            SELECT
                s.organisation,
                o.name,
                o.name as organisation_name,
                o.dataset,
                s.collection,
                sp.pipeline,
                l.endpoint,
                e.endpoint_url,
                s.licence,
                l.status,
                t2.days_since_200,
                l.exception,
                max_by(l.resource, l.entry_date) as resource,

                max(l.entry_date) as latest_log_entry_date,
                max_by(e.entry_date, l.entry_date) as endpoint_entry_date,
                max_by(e.end_date, l.entry_date) as endpoint_end_date,
                max_by(r.start_date, l.entry_date) as resource_start_date,
                max_by(r.end_date, l.entry_date) as resource_end_date,
                row_number() over (partition by s.organisation,sp.pipeline order by max_by(e.entry_date, l.entry_date) desc, max(l.entry_date) desc) as rn

            FROM
                log l
                INNER JOIN source s on l.endpoint = s.endpoint
                INNER JOIN endpoint e on l.endpoint = e.endpoint
                INNER JOIN organisation o on o.organisation = replace(s.organisation, '-eng', '')
                INNER JOIN source_pipeline sp on s.source = sp.source
                LEFT JOIN resource r on l.resource = r.resource
                LEFT JOIN (
                    SELECT
                        endpoint,
                        cast((unix_timestamp(current_timestamp())
      - unix_timestamp(to_timestamp(max(entry_date)))) / 86400 AS int) AS days_since_200
                    FROM
                        log
                    WHERE
                        status='200'
                    GROUP BY
                        endpoint
                ) t2 on e.endpoint = t2.endpoint

            WHERE
                e.end_date=''
            GROUP BY
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12
            ) t1
        where t1.rn = 1
"""

PERFORMANCE_HISTORIC_ENDPOINTS_SQL = """
SELECT
        s.organisation,
        o.name,
        o.name as organisation_name,
        sp.pipeline as dataset,
        s.collection,
        sp.pipeline,
        l.endpoint,
        e.endpoint_url,
        s.documentation_url,
        s.licence,
        l.status as latest_status,
        l.exception as latest_exception,
        l.resource,

        substring(max(l.entry_date),1,10) as latest_log_entry_date,
        substring(max_by(e.entry_date, l.entry_date),1,10) as endpoint_entry_date,
        substring(max_by(e.end_date, l.entry_date),1,10) as endpoint_end_date,
        substring(max_by(r.start_date, l.entry_date),1,10) as resource_start_date,
        substring(max_by(r.end_date, l.entry_date),1,10) as resource_end_date

    FROM
        log l
        INNER JOIN source s on l.endpoint = s.endpoint
        INNER JOIN endpoint e on l.endpoint = e.endpoint
        INNER JOIN organisation o on o.organisation = replace(s.organisation, '-eng', '')
        INNER JOIN source_pipeline sp on s.source = sp.source
        LEFT JOIN resource r on l.resource = r.resource

    GROUP BY
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13
"""

PERFORMANCE_LATEST_ENDPOINTS_SQL = """
SELECT *
            from (
            SELECT
                s.organisation,
                o.name,
                o.name as organisation_name,
                sp.pipeline as dataset,
                s.collection,
                sp.pipeline,
                l.endpoint,
                e.endpoint_url,
                s.licence,
                l.status as latest_status,
                t2.days_since_200,
                l.exception as latest_exception,
                max_by(l.resource, l.entry_date) as resource,

                substring(max(l.entry_date),1,10) as latest_log_entry_date,
                substring(max_by(e.entry_date, l.entry_date),1,10) as endpoint_entry_date,
                substring(max_by(e.end_date, l.entry_date),1,10) as endpoint_end_date,
                substring(max_by(r.start_date, l.entry_date),1,10) as resource_start_date,
                substring(max_by(r.end_date, l.entry_date),1,10) as resource_end_date,

                row_number() over (partition by s.organisation,sp.pipeline order by max_by(e.entry_date, l.entry_date) desc, max(l.entry_date) desc) as rn

            FROM
                log l
                INNER JOIN source s on l.endpoint = s.endpoint
                INNER JOIN endpoint e on l.endpoint = e.endpoint
                INNER JOIN organisation o on o.organisation = replace(s.organisation, '-eng', '')
                INNER JOIN source_pipeline sp on s.source = sp.source
                LEFT JOIN resource r on l.resource = r.resource
                LEFT JOIN (
                    SELECT
                        endpoint,
                        cast((unix_timestamp(current_timestamp())
                              - unix_timestamp(to_timestamp(max(entry_date)))) / 86400 AS int) AS days_since_200
                    FROM
                        log
                    WHERE
                        status='200'
                    GROUP BY
                        endpoint
                ) t2 on e.endpoint = t2.endpoint

            WHERE
                e.end_date=''
            GROUP BY
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12

            ) t1
        where t1.rn = 1
"""

PROVISION_DATA_SQL = """
select p.organisation, o.name as organisation_name, p.cohort, p.dataset,p.provision_reason, p.end_date as provision_end_date from provision p
        inner join organisation o on o.organisation = p.organisation
"""

ISSUE_DATA_SQL = """
select
        count(*) as count_issues, date_format(current_date(), 'dd-MM-yyyy') as date,
        i.issue_type as issue_type, it.severity, it.responsibility, i.dataset, i.resource, i.field
        from issue i
        inner join resource r on i.resource = r.resource
        inner join issue_type it on i.issue_type = it.issue_type
        where r.end_date = '' AND i.dataset != 'title-boundary'
        group by i.dataset, i.resource, i.issue_type, i.field, it.severity, it.responsibility
"""

COLUMN_FIELD_DATA_SQL = """
select
        cf.resource,
        cf.dataset,
        nullif(concat_ws(';', collect_set(CASE
                WHEN UPPER(cf.field) = UPPER(REPLACE(REPLACE(cf.column, " ", "-"), "_", "-"))
                or cf.field in ('geometry', 'point') THEN cf.field
                ELSE NULL
            END)), '') as mapping_field,
        nullif(concat_ws(';', collect_set(CASE
                WHEN UPPER(cf.field) != UPPER(REPLACE(REPLACE(cf.column, " ", "-"), "_", "-"))
                and cf.field not in ('geometry', 'point') THEN cf.field
                WHEN cf.field in ('geometry', 'point') THEN null
                ELSE NULL
            END)), '') as non_mapping_field
        from
            column_field cf
            inner join resource r on cf.resource = r.resource
        where
            r.end_date = ''
        group by
            cf.resource,
            cf.dataset
"""

REPORTING_DATA_SQL = """
SELECT
            replace(rhe.organisation, '-eng', '') AS organisation,
            rhe.collection,
            rhe.pipeline,
            rhe.endpoint,
            max_by(rhe.endpoint_url,rhe.latest_log_entry_date) as endpoint_url,
            max_by(rhe.licence,rhe.latest_log_entry_date) as licence,
            max_by(rhe.resource,rhe.latest_log_entry_date) as resource,
            max_by(rhe.latest_status,rhe.latest_log_entry_date) as latest_status,
            max_by(rhe.latest_exception,rhe.latest_log_entry_date) as latest_exception,
            max_by(rhe.endpoint_entry_date,rhe.latest_log_entry_date) as endpoint_entry_date,
            max_by(rhe.endpoint_end_date,rhe.latest_log_entry_date) as endpoint_end_date,
            max_by(rhe.resource_start_date,rhe.latest_log_entry_date) as resource_start_date,
            max_by(rhe.resource_end_date,rhe.latest_log_entry_date) as resource_end_date,
            max(rhe.latest_log_entry_date) as latest_log_entry_date
        FROM
            performance_reporting_historic_endpoints rhe
        GROUP BY rhe.organisation,rhe.collection, rhe.pipeline,rhe.endpoint
"""

ENDPOINT_DATASET_SUMMARY_SQL = """
select  rhe.organisation,
    rhe.dataset,
    rhe.endpoint,
    max_by(rhe.endpoint_url, rhe.latest_log_entry_date) as endpoint_url,
    max_by(rhe.documentation_url, rhe.latest_log_entry_date) as documentation_url,
    max_by(rhe.resource, rhe.latest_log_entry_date) as resource,
   max_by(rhe.latest_status, rhe.latest_log_entry_date) as latest_status,
    max_by(rhe.latest_exception, rhe.latest_log_entry_date) as latest_exception,
    max(rhe.latest_log_entry_date) as latest_log_entry_date,
    max_by(rhe.endpoint_entry_date, rhe.latest_log_entry_date) as entry_date,
    max_by(rhe.endpoint_end_date, rhe.latest_log_entry_date) as end_date,
    max_by(rhe.resource_start_date, rhe.latest_log_entry_date) as latest_resource_start_date,
    max_by(rhe.resource_end_date, rhe.latest_log_entry_date) as resource_end_date
    from performance_reporting_historic_endpoints rhe
    where (rhe.endpoint_end_date = '' or rhe.endpoint_end_date is null) -- only active endpoints
    and (rhe.resource_end_date = '' or rhe.resource_end_date is null) -- only active resources
    GROUP BY rhe.organisation, rhe.dataset, rhe.endpoint
"""

ENDPOINT_DATASET_RESOURCE_SUMMARY_SQL = """
SELECT * FROM cf_merged_data
WHERE (resource IS NULL OR resource != '') AND endpoint IS NOT NULL
"""

ENDPOINT_DATASET_ISSUE_TYPE_SUMMARY_SQL = """
SELECT * FROM issue_merged_data
WHERE (resource IS NULL OR resource != '') AND endpoint IS NOT NULL
"""

PROVISION_SUMMARY_SQL = """

WITH flagged AS (
    SELECT *, (endpoint_end_date IS NULL OR endpoint_end_date = '') AS is_active
    FROM issue_merged_data
)

SELECT organisation,
       organisation_name,
       dataset,
       provision_reason,
       provision_end_date,
       count(DISTINCT CASE WHEN is_active THEN endpoint END) AS active_endpoint_count,
       count(DISTINCT CASE WHEN is_active AND coalesce(latest_status, '') != '200'
                           THEN endpoint END) AS error_endpoint_count,
       coalesce(sum(CASE WHEN is_active
                          AND severity = 'error'
                          AND responsibility = 'internal'
                         THEN count_issues END), 0) AS count_issue_error_internal,
        coalesce(sum(CASE WHEN is_active
                                  AND severity = 'error'
                                  AND responsibility = 'external'
                                 THEN count_issues END), 0) AS count_issue_error_external,
        coalesce(sum(CASE WHEN is_active
                                  AND severity = 'warning'
                                  AND responsibility = 'internal'
                                 THEN count_issues END), 0) AS count_issue_warning_internal,
        coalesce(sum(CASE WHEN is_active
                                  AND severity = 'warning'
                                  AND responsibility = 'external'
                                 THEN count_issues END), 0) AS count_issue_warning_external,
        coalesce(sum(CASE WHEN is_active
                                  AND severity = 'notice'
                                  AND responsibility = 'internal'
                                 THEN count_issues END), 0) AS count_issue_notice_internal,
        coalesce(sum(CASE WHEN is_active
                                  AND severity = 'notice'
                                  AND responsibility = 'external'
                                 THEN count_issues END), 0) AS count_issue_notice_external

FROM flagged
GROUP BY organisation, organisation_name, dataset, provision_reason, provision_end_date

"""

PROVISION_REPORTING_DATA_SQL = """
SELECT p.*,
r.collection,
r.pipeline,
r.endpoint,
r.endpoint_url,
r.licence,
r.resource,
r.latest_status,
r.latest_exception,
r.endpoint_entry_date,
r.endpoint_end_date,
r.resource_start_date,
r.resource_end_date,
r.latest_log_entry_date

from
provision_data p
left join reporting_data r on p.organisation = r.organisation and p.dataset = r.pipeline
"""

ISSUE_MERGED_DATA_SQL = """
SELECT pr.*,
i.count_issues, i.date,
i.issue_type, i.severity, i.responsibility,i.field


from
provision_reporting_data pr
left join issue_data i on pr.resource = i.resource and pr.dataset = i.dataset
"""

CF_MERGED_DATA_SQL = """
SELECT pr.*,
cf.mapping_field,
cf.non_mapping_field


from
provision_reporting_data pr
left join column_field_data cf on pr.resource = cf.resource and pr.dataset = cf.dataset
"""


class ReportingTablesPipeline(BasePipeline):
    """Writes the reporting and performance tables to Delta."""

    def execute(self):
        spark = self.config.spark

        for delta_name, view_name in INPUT_TABLES.items():
            self._read(delta_name).createOrReplaceTempView(view_name)

        spark.sql(SOURCE_PIPELINE_SQL).createOrReplaceTempView("source_pipeline")

        # digital-land tables (inputs only)
        df = spark.sql(REPORTING_MOST_RECENT_LOG_SQL)
        self._write(df, "reporting_most_recent_log")
        df = spark.sql(REPORTING_HISTORIC_ENDPOINTS_SQL)
        self._write(df, "reporting_historic_endpoints")
        df = spark.sql(REPORTING_LATEST_ENDPOINTS_SQL)
        self._write(df, "reporting_latest_endpoints")

        # performance reporting tables
        historic = spark.sql(PERFORMANCE_HISTORIC_ENDPOINTS_SQL)
        historic.cache()
        self._write(historic, "performance_reporting_historic_endpoints")
        historic.createOrReplaceTempView("performance_reporting_historic_endpoints")

        df = spark.sql(PERFORMANCE_LATEST_ENDPOINTS_SQL)
        self._write(df, "performance_reporting_latest_endpoints")

        # pandas port: fetch views, then merge views
        for view_name, sql in [
            ("provision_data", PROVISION_DATA_SQL),
            ("issue_data", ISSUE_DATA_SQL),
            ("column_field_data", COLUMN_FIELD_DATA_SQL),
            ("reporting_data", REPORTING_DATA_SQL),
            ("provision_reporting_data", PROVISION_REPORTING_DATA_SQL),
            ("issue_merged_data", ISSUE_MERGED_DATA_SQL),
            ("cf_merged_data", CF_MERGED_DATA_SQL),
        ]:
            spark.sql(sql).createOrReplaceTempView(view_name)

        # the 4 performance outputs
        df = spark.sql(ENDPOINT_DATASET_SUMMARY_SQL)
        self._write(df, "performance_endpoint_dataset_summary")
        df = spark.sql(ENDPOINT_DATASET_RESOURCE_SUMMARY_SQL)
        self._write(df, "performance_endpoint_dataset_resource_summary")
        df = spark.sql(ENDPOINT_DATASET_ISSUE_TYPE_SUMMARY_SQL)
        self._write(df, "performance_endpoint_dataset_issue_type_summary")
        df = spark.sql(PROVISION_SUMMARY_SQL)
        self._write(df, "performance_provision_summary")

    def _path(self, table):
        return str(AnyPath(self.config.parquet_datasets_path) / table)

    def _read(self, table):
        return (
            self.config.spark.read.format("delta").load(self._path(table)).na.fill("")
        )

    def _write(self, df, table):
        df = get_schema(table).enforce(df)
        df.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(self._path(table))
        logger.info(f"ReportingTablesPipeline: wrote {table}")
