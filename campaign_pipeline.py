"""
Campaign Analytics Pipeline — AWS-Style Data Engineering
=========================================================
Simulates a production-grade campaigning data pipeline for a
telecoms/retail business. Demonstrates data engineering skills
relevant to AWS-based campaigning environments.

Skills demonstrated:
- Data pipeline design and orchestration
- Data quality monitoring and alerting
- Campaign performance analytics
- ETL from operational to analytical systems
- Incident detection and automated reporting

Author: Mitesh Patole
Dataset: Synthetic campaign data (reproducible, seed=42)
Inspired by: AWS Glue / Step Functions / Lambda pipeline patterns
"""

import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.gridspec as gridspec
from datetime import datetime, timedelta
import json
import warnings
warnings.filterwarnings('ignore')

NAVY, STEEL, TEAL, CORAL, AMBER, GREEN, MUTED = (
    '#0D2B4E','#1A3A5C','#2E86AB','#E84855','#F59E0B','#10B981','#6B7280')

print("="*65)
print("  Campaign Analytics Pipeline — freenet-style Campaigning Engine")
print("="*65)

np.random.seed(42)

# ── STAGE 1: EXTRACT ────────────────────────────────────────────
# Simulates pulling raw campaign events from operational systems
print("\n[STAGE 1] EXTRACT — Loading raw campaign events...")

n_customers  = 50000
n_campaigns  = 12
start_date   = datetime(2024, 1, 1)

channels     = ['Email', 'SMS', 'Push Notification', 'In-App', 'Direct Mail']
campaign_types = ['Upsell', 'Retention', 'Reactivation', 'Cross-sell', 'Welcome']
products     = ['Mobile Tariff', 'Internet Bundle', 'TV Entertainment', 'Kombi-Paket']
segments     = ['Premium', 'Standard', 'Budget', 'At-Risk', 'New']

# Generate customer base
customers = pd.DataFrame({
    'CustomerID':  [f'CUST-{i:06d}' for i in range(n_customers)],
    'Segment':     np.random.choice(segments, n_customers, p=[0.15,0.35,0.25,0.15,0.10]),
    'Tenure_months': np.random.randint(1, 120, n_customers),
    'ARPU_monthly':  np.round(np.random.uniform(9.99, 79.99, n_customers), 2),
    'HasMobile':   np.random.choice([True, False], n_customers, p=[0.85, 0.15]),
    'HasInternet': np.random.choice([True, False], n_customers, p=[0.60, 0.40]),
    'HasTV':       np.random.choice([True, False], n_customers, p=[0.40, 0.60]),
})

# Generate campaign sends
n_sends = 180000
send_dates = [start_date + timedelta(days=int(d)) for d in np.random.randint(0, 365, n_sends)]
campaign_ids = [f'CAMP-{np.random.randint(1, n_campaigns+1):03d}' for _ in range(n_sends)]

open_prob   = np.random.uniform(0.15, 0.45, n_sends)
click_prob  = open_prob * np.random.uniform(0.10, 0.35, n_sends)
conv_prob   = click_prob * np.random.uniform(0.05, 0.25, n_sends)

opened    = np.random.binomial(1, np.clip(open_prob,  0, 1), n_sends).astype(bool)
clicked   = np.where(opened,   np.random.binomial(1, np.clip(click_prob, 0, 1), n_sends), False).astype(bool)
converted = np.where(clicked,  np.random.binomial(1, np.clip(conv_prob,  0, 1), n_sends), False).astype(bool)
revenue   = np.where(converted, np.random.uniform(9.99, 59.99, n_sends), 0.0)

raw_events = pd.DataFrame({
    'EventID':     [f'EVT-{i:07d}' for i in range(n_sends)],
    'CustomerID':  np.random.choice(customers['CustomerID'], n_sends),
    'CampaignID':  campaign_ids,
    'Channel':     np.random.choice(channels, n_sends, p=[0.40,0.25,0.20,0.10,0.05]),
    'CampaignType': np.random.choice(campaign_types, n_sends),
    'Product':     np.random.choice(products, n_sends),
    'SendDate':    send_dates,
    'Opened':      opened,
    'Clicked':     clicked,
    'Converted':   converted,
    'Revenue_EUR': np.round(revenue, 2),
})

# Inject data quality issues (realistic)
raw_events.loc[np.random.choice(n_sends, 320, replace=False), 'Channel']     = np.nan
raw_events.loc[np.random.choice(n_sends, 180, replace=False), 'CustomerID']  = 'UNKNOWN'
raw_events.loc[np.random.choice(n_sends, 95,  replace=False), 'Revenue_EUR'] = -1.0
dup_idx = np.random.choice(n_sends, 150, replace=False)
raw_events = pd.concat([raw_events, raw_events.iloc[dup_idx]], ignore_index=True)

print(f"    Raw events loaded:  {len(raw_events):,}")
print(f"    Customers:          {n_customers:,}")
print(f"    Date range:         2024-01-01 → 2024-12-31")

# ── STAGE 2: DATA QUALITY MONITORING ────────────────────────────
print("\n[STAGE 2] DATA QUALITY — Monitoring & Alerting...")

dq_checks = {}

# Completeness
missing_channel  = raw_events['Channel'].isna().sum()
unknown_customer = (raw_events['CustomerID'] == 'UNKNOWN').sum()
dq_checks['missing_channel']    = missing_channel
dq_checks['unknown_customer_id'] = unknown_customer

# Validity
neg_revenue = (raw_events['Revenue_EUR'] < 0).sum()
dq_checks['negative_revenue']   = neg_revenue

# Uniqueness
duplicates = raw_events.duplicated(subset=['EventID']).sum()
dq_checks['duplicate_events']   = duplicates

# Click without open (logic violation)
logic_violation = (raw_events['Clicked'] & ~raw_events['Opened']).sum()
dq_checks['click_without_open'] = logic_violation

total_issues = sum(dq_checks.values())
dq_score = round(max(0, 100 - (total_issues / len(raw_events) * 100 * 3)), 1)

print(f"    {'Check':<30} {'Issues':>8} {'Severity':>10}")
print(f"    {'-'*50}")
severity_map = {
    'missing_channel':    'WARN',
    'unknown_customer_id':'WARN',
    'negative_revenue':   'ALERT',
    'duplicate_events':   'ALERT',
    'click_without_open': 'INFO',
}
for check, count in dq_checks.items():
    sev = severity_map.get(check, 'INFO')
    print(f"    {check:<30} {count:>8,} {sev:>10}")
print(f"\n    Pipeline DQ Score:  {dq_score}/100")

# Alert simulation
alerts = [k for k, v in dq_checks.items() if severity_map[k] == 'ALERT' and v > 0]
if alerts:
    print(f"\n    ⚠ ALERTS TRIGGERED: {', '.join(alerts)}")
    print(f"    → Incident logged | Downstream systems notified")

# ── STAGE 3: TRANSFORM ──────────────────────────────────────────
print("\n[STAGE 3] TRANSFORM — Cleaning & enriching pipeline...")

df = raw_events.copy()
df = df.drop_duplicates(subset=['EventID'])
df = df[df['CustomerID'] != 'UNKNOWN']
df = df[df['Revenue_EUR'] >= 0]
df = df.assign(Channel=df['Channel'].fillna('Unknown'))
df = df[~(df['Clicked'] & ~df['Opened'])]

# Enrich with customer segments
df = df.merge(customers[['CustomerID','Segment','ARPU_monthly','Tenure_months']],
              on='CustomerID', how='left')

# Derived fields
df['Month']     = pd.to_datetime(df['SendDate']).dt.to_period('M')
df['Weekday']   = pd.to_datetime(df['SendDate']).dt.day_name()
df['IsWeekend'] = pd.to_datetime(df['SendDate']).dt.dayofweek >= 5

print(f"    Clean events:       {len(df):,}  (removed {len(raw_events)-len(df):,} issues)")
print(f"    Enriched with:      customer segment, ARPU, tenure, time features")

# ── STAGE 4: CAMPAIGN PERFORMANCE ANALYTICS ─────────────────────
print("\n[STAGE 4] ANALYTICS — Campaign KPI calculation...")

# Overall KPIs
total_sends     = len(df)
open_rate       = df['Opened'].mean() * 100
click_rate      = df['Clicked'].mean() * 100
conv_rate       = df['Converted'].mean() * 100
total_revenue   = df['Revenue_EUR'].sum()
rpc             = total_revenue / total_sends  # Revenue per contact

print(f"\n    CAMPAIGN PERFORMANCE KPIs")
print(f"    {'Total Sends:':<28} {total_sends:>12,}")
print(f"    {'Open Rate:':<28} {open_rate:>11.1f}%")
print(f"    {'Click Rate:':<28} {click_rate:>11.1f}%")
print(f"    {'Conversion Rate:':<28} {conv_rate:>11.2f}%")
print(f"    {'Total Revenue:':<28} €{total_revenue:>11,.0f}")
print(f"    {'Revenue per Contact:':<28} €{rpc:>11.4f}")

# By channel
print(f"\n    BY CHANNEL:")
channel_kpi = df.groupby('Channel').agg(
    Sends      =('EventID','count'),
    OpenRate   =('Opened','mean'),
    ClickRate  =('Clicked','mean'),
    ConvRate   =('Converted','mean'),
    Revenue    =('Revenue_EUR','sum'),
).reset_index().sort_values('Revenue', ascending=False)
channel_kpi['OpenRate']  *= 100
channel_kpi['ClickRate'] *= 100
channel_kpi['ConvRate']  *= 100

print(f"    {'Channel':<20} {'Sends':>8} {'Open%':>7} {'Click%':>8} {'Conv%':>7} {'Revenue':>12}")
print(f"    {'-'*66}")
for _, r in channel_kpi.iterrows():
    print(f"    {r['Channel']:<20} {int(r['Sends']):>8,} {r['OpenRate']:>6.1f}% "
          f"{r['ClickRate']:>7.1f}% {r['ConvRate']:>6.2f}% €{r['Revenue']:>10,.0f}")

# By segment
print(f"\n    BY CUSTOMER SEGMENT:")
seg_kpi = df.groupby('Segment').agg(
    Sends   =('EventID','count'),
    ConvRate=('Converted','mean'),
    Revenue =('Revenue_EUR','sum'),
).reset_index().sort_values('Revenue', ascending=False)
seg_kpi['ConvRate'] *= 100
for _, r in seg_kpi.iterrows():
    print(f"    {r['Segment']:<12} {int(r['Sends']):>8,} sends  "
          f"Conv: {r['ConvRate']:>5.2f}%  Revenue: €{r['Revenue']:>10,.0f}")

# Monthly trend
monthly = df.groupby('Month').agg(
    Sends  =('EventID','count'),
    Revenue=('Revenue_EUR','sum'),
    ConvRate=('Converted','mean')
).reset_index()
monthly['Month_str'] = monthly['Month'].astype(str)
monthly['ConvRate'] *= 100

# ── STAGE 5: LOAD / OUTPUT ──────────────────────────────────────
print("\n[STAGE 5] LOAD — Exporting to analytical systems...")

# Export clean pipeline output
df.to_csv('campaign_events_clean.csv', index=False)
channel_kpi.to_csv('channel_performance.csv', index=False)

# DQ report as JSON (simulates Lambda alert payload)
dq_report = {
    'pipeline_run':    datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
    'dq_score':        float(dq_score),
    'total_issues':    int(total_issues),
    'alerts':          [str(a) for a in alerts],
    'checks':          {str(k): int(v) for k, v in dq_checks.items()},
    'records_cleaned': int(len(raw_events) - len(df)),
    'records_loaded':  int(len(df)),
}
with open('dq_report.json', 'w') as f:
    json.dump(dq_report, f, indent=2)

print(f"    campaign_events_clean.csv  → {len(df):,} records")
print(f"    channel_performance.csv    → {len(channel_kpi)} channel summaries")
print(f"    dq_report.json             → DQ score {dq_score}/100, {len(alerts)} alerts")

# ── STAGE 6: DASHBOARD ──────────────────────────────────────────
fig = plt.figure(figsize=(16, 11))
fig.suptitle('Campaign Analytics Pipeline — Performance Dashboard',
             fontsize=14, fontweight='bold', color=NAVY)
gs = gridspec.GridSpec(3, 3, figure=fig, hspace=0.50, wspace=0.35)

# KPI cards
kpi_data = [
    (f'{total_sends/1000:.0f}K', 'Total Sends',    NAVY),
    (f'{open_rate:.1f}%',        'Open Rate',       TEAL),
    (f'{conv_rate:.2f}%',        'Conversion Rate', GREEN),
    (f'€{total_revenue/1000:.0f}K', 'Total Revenue', NAVY),
    (f'€{rpc:.3f}',              'Revenue/Contact', STEEL),
    (f'{dq_score}/100',          'Pipeline DQ Score', CORAL if dq_score < 90 else GREEN),
]
positions = [(0,0),(0,1),(0,2),(1,0),(1,1),(1,2)]
for (row,col), (val, lbl, clr) in zip(positions, kpi_data):
    ax = fig.add_subplot(gs[row, col])
    ax.set_facecolor('#F0F4F8')
    ax.text(0.5, 0.60, val,  ha='center', va='center', fontsize=18,
            fontweight='bold', color=clr, transform=ax.transAxes)
    ax.text(0.5, 0.25, lbl,  ha='center', va='center', fontsize=10,
            color=MUTED, transform=ax.transAxes)
    ax.set_xticks([]); ax.set_yticks([])

# Monthly revenue trend
ax7 = fig.add_subplot(gs[2, :2])
x = range(len(monthly))
ax7.bar(x, monthly['Revenue']/1000, color=TEAL, alpha=0.85, edgecolor='white')
ax7.set_xticks(list(x))
ax7.set_xticklabels(monthly['Month_str'], rotation=45, ha='right', fontsize=8)
ax7.set_title('Monthly Campaign Revenue (€ thousands)', color=NAVY, fontweight='bold')
ax7.set_ylabel('Revenue (€k)')

# Channel performance
ax8 = fig.add_subplot(gs[2, 2])
ch = channel_kpi.sort_values('ConvRate', ascending=True)
ax8.barh(ch['Channel'], ch['ConvRate'], color=STEEL, edgecolor='white')
ax8.set_title('Conversion Rate by Channel (%)', color=NAVY, fontweight='bold')
ax8.set_xlabel('Conversion Rate (%)')

plt.savefig('campaign_dashboard.png', dpi=150, bbox_inches='tight')
plt.close()
print("\n[STAGE 6] Dashboard saved → campaign_dashboard.png")

print("\n" + "="*65)
print("  PIPELINE COMPLETE")
print(f"  Processed: {len(raw_events):,} raw events → {len(df):,} clean records")
print(f"  DQ Score:  {dq_score}/100  |  Alerts: {len(alerts)}  |  Revenue: €{total_revenue:,.0f}")
print("="*65)
