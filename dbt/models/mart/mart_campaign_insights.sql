{{ 
  config(
    alias = var('company') ~ '_table_facebook_all_all_campaign_performance',
    partition_by = {
      "field": "date",
      "data_type": "date"
    },
    cluster_by = ["account_id", "campaign_id"],
    tags = ['mart', 'facebook', 'campaign']    
  ) 
}}

select
    date,
    month,
    year,
    time_zone,

    department,
    account,

    account_id,
    account_name,
    campaign_id,
    campaign_name,
    campaign_status,
    
    impressions,
    clicks,
    spend,
    currency,
    
    result,
    result_type,
    messaging_conversations_started,
    purchase,

    platform,
    objective,
    budget_group,
    region,
    category_level_1,
    optimization,
    track,
    pillar,
    `group`
from {{ ref('int_campaign_insights') }}