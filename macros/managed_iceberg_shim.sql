{#-
    Managed Iceberg shim (dbt 2.0.20, dbt-databricks macros).

    For a managed Iceberg model (Databricks target, table_format='iceberg',
    use_managed_iceberg flag on), partition_by and liquid clustering are
    decoupled:

      * partition_by is always the REPLACE ON column list that
        incremental_strategy='insert_overwrite' replaces on.
      * The table layout is CLUSTER BY liquid_clustered_by (or CLUSTER BY
        AUTO with auto_liquid_cluster=true) when set; otherwise
        PARTITIONED BY partition_by, as before.

    Upstream, partition_by always becomes PARTITIONED BY, which Databricks
    rejects together with CLUSTER BY, and REPLACE ON uses partition_by plus
    liquid_clustered_by, so the replace and clustering columns can't differ.

    Everything else (other targets, Delta tables, Iceberg models without
    clustering) renders exactly as the built-in macros do.
-#}

{#- True when the current model is a managed Iceberg table on Databricks. -#}
{% macro is_managed_iceberg_model() -%}
  {{ return(
      target.type == 'databricks'
      and config.get('table_format') == 'iceberg'
      and adapter.behavior.use_managed_iceberg
  ) }}
{%- endmacro %}

{#- True when the model sets liquid clustering (explicit columns or AUTO). -#}
{% macro has_liquid_clustering() -%}
  {{ return(
      config.get('liquid_clustered_by') not in (none, [], '')
      or config.get('auto_liquid_cluster') is true
  ) }}
{%- endmacro %}

{#- Normalize partition_by (string or list) to a list; none stays none. -#}
{% macro _partition_by_list() -%}
  {%- set cols = config.get('partition_by', validator=validation.any[list, basestring]) -%}
  {%- if cols is string -%}
    {%- set cols = [cols] -%}
  {%- endif -%}
  {{ return(cols) }}
{%- endmacro %}

{#-
    Override of partition_cols (Databricks; also the dbt-spark entry point,
    which renders the same thing). Suppresses PARTITIONED BY in CREATE TABLE
    for managed Iceberg models that use liquid clustering; the CLUSTER BY
    clause comes from dbt's liquid_clustered_cols().
-#}
{% macro partition_cols(label, required=false) -%}
  {%- set cols = _partition_by_list() -%}
  {%- if cols is not none
        and not (label | lower == 'partitioned by'
                 and is_managed_iceberg_model()
                 and has_liquid_clustering()) %}
    {{ label }} ({{ cols | join(', ') }})
  {%- endif %}
{%- endmacro %}

{#-
    Override of dbt-databricks' get_insert_replace_on_sql (used by
    insert_overwrite on SQL warehouses / DBR 17.1+). For managed Iceberg
    models with partition_by, REPLACE ON uses only the partition_by columns.
    Otherwise it keeps upstream behaviour: partition_by + liquid_clustered_by,
    falling back to a full INSERT OVERWRITE when neither is set.
-#}
{% macro get_insert_replace_on_sql(source_relation, target_relation) -%}
  {%- set replace_columns = [] -%}
  {%- set partition_by = _partition_by_list() -%}
  {%- if is_managed_iceberg_model() and partition_by -%}
    {%- do add_columns_to_list(replace_columns, partition_by) -%}
  {%- else -%}
    {%- do add_columns_to_list(replace_columns, partition_by) -%}
    {%- do add_columns_to_list(replace_columns, config.get('liquid_clustered_by')) -%}
  {%- endif -%}

  {%- if replace_columns -%}
    {%- set replace_conditions = [] -%}
    {%- for col in replace_columns -%}
      {%- do replace_conditions.append('t.' ~ adapter.quote(col) ~ ' <=> s.' ~ adapter.quote(col)) -%}
    {%- endfor -%}
    {#- Select target columns by name from the source, NULL for any missing. -#}
    {%- set source_columns = adapter.get_columns_in_relation(source_relation) | map(attribute='name') | list -%}
    {%- set dest_columns = adapter.get_columns_in_relation(target_relation) | map(attribute='name') | list -%}
    {%- set select_columns = [] -%}
    {%- for dest_col in dest_columns -%}
      {%- set matched = namespace(value=none) -%}
      {%- for src_col in source_columns -%}
        {%- if src_col | lower == dest_col | lower and matched.value is none -%}
          {%- set matched.value = src_col -%}
        {%- endif -%}
      {%- endfor -%}
      {%- if matched.value is not none -%}
        {%- do select_columns.append(adapter.quote(matched.value)) -%}
      {%- else -%}
        {%- do select_columns.append('NULL as ' ~ adapter.quote(dest_col)) -%}
      {%- endif -%}
    {%- endfor -%}
    insert into table {{ target_relation }} AS t
    replace on ({{ replace_conditions | join(' AND ') }})
    (select {{ select_columns | join(', ') }} from {{ source_relation }}) AS s
  {%- else -%}
    {%- set has_insert_by_name = adapter.has_dbr_capability('insert_by_name') -%}
    insert overwrite table {{ target_relation }}
    {%- if has_insert_by_name %} by name{% endif %}
    select * from {{ source_relation }}
  {%- endif -%}
{%- endmacro %}
