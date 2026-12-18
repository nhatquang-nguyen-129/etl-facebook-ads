{{ 
  config(
    materialized = 'ephemeral',
    tags = ['int', 'facebook', 'ad']
  ) 
}}

select
    date,
    month,
    year,
    ad.time_zone,

    insights.department,
    insights.account,
    insights.account_id,
    insights.campaign_id,
    insights.adset_id,
    insights.ad_id,

    insights.impressions,
    insights.clicks,
    insights.spend,
    ad.currency,

    insights.result,
    insights.result_type,

    insights.messaging_conversations_started,
    insights.purchase,

    ad.ad_name,

    case
        when ad.status = 'ACTIVE'                 then '🟢'
        when ad.status = 'PAUSED'                 then '⚪'
        when ad.status in ('ARCHIVED','DELETED')  then '🔴'
        else '❓'
    end as ad_status,

    campaign.platform,
    campaign.objective,
    campaign.budget_group,
    campaign.region,
    campaign.category_level_1,
    campaign.track,
    campaign.pillar,
    campaign.`group`,

    adset.location,
    adset.gender,
    adset.age,
    adset.audience,
    adset.`format`,
    adset.strategy,
    adset.angle,
    adset.content,
    adset.`type`,

    creative.thumbnail_url

from {{ ref('stg_ad_insights') }} insights

left join {{ ref('stg_ad_metadata') }} ad
    on insights.department = ad.department
   and insights.account    = ad.account
   and insights.account_id = ad.account_id
   and insights.ad_id      = ad.ad_id

left join {{ ref('stg_campaign_metadata') }} campaign
    on insights.department  = campaign.department
   and insights.account     = campaign.account
   and insights.account_id  = campaign.account_id
   and insights.campaign_id = campaign.campaign_id

left join {{ ref('stg_adset_metadata') }} adset
    on insights.department = adset.department
   and insights.account    = adset.account
   and insights.account_id = adset.account_id
   and insights.adset_id   = adset.adset_id

left join {{ ref('stg_ad_creative') }} creative
    on insights.department = creative.department
   and insights.account    = creative.account
   and insights.account_id = creative.account_id
   and insights.ad_id      = creative.ad_id
