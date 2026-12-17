{#-
    Override of dbt-databricks' apply_tblproperties (dbt 2.0.20).

    For table_format='iceberg', dbt adds the UniForm properties
    delta.enableIcebergCompatV2 / delta.universalFormat.enabledFormats to the
    ALTER TABLE ... SET TBLPROPERTIES it runs on every incremental run, even
    with the use_managed_iceberg flag on. The tables are created as managed
    Iceberg (USING ICEBERG), which rejects those properties with
    MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED, so drop them for managed Iceberg
    models and pass everything else through unchanged.

    Remove this override once dbt stops adding them for managed Iceberg.
-#}
{% macro apply_tblproperties(relation, tblproperties) -%}
  {%- set uniform_properties = [
      'delta.enableIcebergCompatV2',
      'delta.universalFormat.enabledFormats',
  ] -%}
  {%- set managed_iceberg = config.get('table_format') == 'iceberg'
                            and adapter.behavior.use_managed_iceberg -%}
  {%- set props = {} -%}
  {%- for key, value in (tblproperties or {}).items() -%}
    {%- if not (managed_iceberg and key in uniform_properties) -%}
      {%- do props.update({key: value}) -%}
    {%- endif -%}
  {%- endfor -%}

  {% set tblproperty_statement = databricks__tblproperties_clause(props) %}
  {% if tblproperty_statement %}
    {%- call statement('main') -%}
      ALTER {{ render_type(relation.type) }} {{ relation.render() }} SET {{ tblproperty_statement }}
    {%- endcall -%}
  {% endif %}
{%- endmacro %}
