{{
  config(
    materialized = 'ephemeral',
    tags = ['stg', 'facebook', 'ad']
  )
}}

{% set company = var('company') %}
{% set raw_schema = company ~ '_dataset_facebook_api_raw' %}
{% set table_prefix = company ~ '_table_facebook_' %}

{% if execute %}

    {% set tables_query %}
        select table_name
        from `{{ target.project }}.{{ raw_schema }}.INFORMATION_SCHEMA.TABLES`
        where table_name like '{{ table_prefix }}%_adset_metadata'
    {% endset %}

    {% set results = run_query(tables_query) %}
    {% set table_names = results.columns[0].values() if results is not none else [] %}

{% else %}
    {% set table_names = [] %}
{% endif %}

{% if table_names | length == 0 %}

select
    cast(null as string) as department,
    cast(null as string) as account,

    cast(null as string) as account_id,
    cast(null as string) as adset_id,

    cast(null as string) as location,
    cast(null as string) as gender,
    cast(null as string) as age,
    cast(null as string) as audience,
    cast(null as string) as `format`,
    cast(null as string) as strategy,
    cast(null as string) as angle,
    cast(null as string) as content,
    cast(null as string) as `type`

from (select 1)
where false

{% else %}

{% for table_name in table_names %}

select
    split('{{ table_name }}', '_')[offset(3)] as department,
    split('{{ table_name }}', '_')[offset(4)] as account,

    cast(account_id as string) as account_id,
    cast(adset_id as string) as adset_id,

    cast(location as string) as location,
    cast(gender as string) as gender,
    cast(age as string) as age,
    cast(audience as string) as audience,
    cast(`format` as string) as `format`,
    cast(strategy as string) as strategy,
    cast(angle as string) as angle,
    cast(content as string) as content,
    cast(`type` as string) as `type`

from `{{ target.project }}.{{ raw_schema }}.{{ table_name }}`
{% if not loop.last %} union all {% endif %}

{% endfor %}

{% endif %}
