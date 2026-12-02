using './main.bicep'

// Prod instance, deployed only through Ev2 (ev2/telemetry). The region comes from
// the Ev2 rollout via the resource group, so location is intentionally not set.
// The workspace keeps AzCopy events two years: 180 days searchable (the Application Insights
// ingestion price includes the first 90, the rest cost $0.10/GB-month), then long-term retention to
// 730 days at $0.02/GB-month, read with search jobs or restore. The Application Insights component
// takes the same searchable value and accepts only 30, 60, 90, 120, 180, 270, 365, 550 or 730 days.
// Kusto keeps the same two years (kustoRetentionDays) at about 300 bytes an event against ~2 KB here.
param environmentName = 'prod'
param retentionInDays = 180
param totalRetentionInDays = 730
// Prod billed ~177 GB on 2026-12-01 and ~215 GB on 2026-12-02 (~2 KB an event), growing as
// installations upgrade; the old 100 GB/day cap stopped the workspace every day. 600 GB/day leaves
// ~2.8x headroom and allows about $42k/month of ingestion at $2.30/GB.
param dailyQuotaGb = '600'
// Above the workspace cap, so the workspace cap, which raises the alert, normally binds first. The caps
// reset at different hours (Application Insights about 15:00 UTC, the workspace 20:00 UTC), so one
// Application Insights day spans two workspace days and can still reach this cap first; when it does,
// it drops events for every destination, the Kusto export included, and no alert fires. The 200 GB/day
// cap did that on 2026-12-02 from 14:31 to 14:56 UTC. Up to 1,000 GB/day can be set without a support request.
param appInsightsDailyCapGb = 650
// Pay-as-you-go at $2.30/GB: ~215 GB/day is about $15k/month of ingestion plus ~$0.7k of export
// ($0.10/GB). The budget alerts at 80% and 100% of $7,500 spent and when the month's forecast passes it.
param monthlyBudget = 7500
// The month the budget was created (Ev2 run 32328, 2026-11-20); its start date can't change on later deployments.
param budgetStartDate = '2026-11-01T00:00:00Z'
// Cap and budget alerts go only to sharankur for now; add rajpathak, shnayak, srilanka and
// azcopydev@microsoft.com once the new caps and budget have settled.
param capAlertEmails = [
  'sharankur@microsoft.com'
]
param lockResources = true
// Set to true to stop AzCopy telemetry in an emergency.
param disableIngestion = false

// Raw-event export to Storage Mover's prod Kusto cluster. Before the first Ev2 rollout with this:
// - Privacy review: the approved design covered aggregates only; a raw copy needs sign-off.
// - Managed SDP deploys as the release approver, who needs Owner (JIT) on both XDataMove-AzCopy-Prod
//   and XDataMove-Prod while the rollout runs, since the Kusto module deploys into the cluster's
//   resource group.
// - After the first rollout, the completeness alert identity (output exportCompletenessAlertPrincipalId)
//   needs Reader on the cluster; that alert's evaluations fail until it has it.
// - After the first rollout, copy the history into Kusto with kusto/backfill.ps1 while the workspace can
//   still query it (180 days; events from 2026-10-20 stay searchable until about 2027-04-18).
// Confirmed in the AME portal (2026-11-18): the cluster's system-assigned identity, which reads the
// Event Hub, is enabled (principal 95233fe0-b157-4f3f-a65c-246d75078ab3).
param kustoClusterResourceId = '/subscriptions/ccd84cb7-896e-441a-8981-8b48ac987b1c/resourceGroups/rg-sm-ur-prd-common/providers/Microsoft.Kusto/clusters/sm-prd-westeurope'
// AP-XDataMove (AME) administers the database; the deploying approver must be an admin for Kusto schema
// scripts, and the approver whose rollout creates the database becomes one automatically.
param kustoDatabaseAdmins = [
  {
    // sharankur@microsoft.com
    principalId: '234aee49-ff5b-4d36-9228-3c261158d363'
    principalType: 'User'
    tenantId: '72f988bf-86f1-41af-91ab-2d7cd011db47'
  }
  {
    // AP-XDataMove (AME)
    principalId: '27481453-793e-4fe5-9923-f077ba9f06ed'
    principalType: 'Group'
    tenantId: '33e01921-4d64-4f8c-a055-5bdaffd5e33d'
  }
]
// Query access for the XDataMove team: the AME group for @ame.gbl sign-ins, the Corp groups for
// @microsoft.com ones. Kusto roles are per database, so cluster access alone doesn't cover this one.
// The storagemoverprod Grafana queries this database as the signed-in viewer (current-user auth), so
// its viewers (the TM-XDataMove-Telemetry entitlement group) need query access here too.
param kustoDatabaseViewers = [
  {
    // TM-XDataMove (AME)
    principalId: '8f281328-3fe9-4982-922d-30f9cbc2606c'
    principalType: 'Group'
    tenantId: '33e01921-4d64-4f8c-a055-5bdaffd5e33d'
  }
  {
    // TM-XDataMove (Corp)
    principalId: '5a9467e3-a9b8-44af-9efb-4fbc78e48d41'
    principalType: 'Group'
    tenantId: '72f988bf-86f1-41af-91ab-2d7cd011db47'
  }
  {
    // AP-XDataMove (Corp)
    principalId: '1581b753-86c6-42f6-9eaf-fc27567cde31'
    principalType: 'Group'
    tenantId: '72f988bf-86f1-41af-91ab-2d7cd011db47'
  }
  {
    // CRG-tmxdatamovet-ac5x-Reader-prx3 (Corp): CoreIdentity entitlement TM-XDataMove-Telemetry, the Grafana viewers
    principalId: '6f1f46c4-d261-483e-8168-68d0e6f58bb1'
    principalType: 'Group'
    tenantId: '72f988bf-86f1-41af-91ab-2d7cd011db47'
  }
]
// Kusto keeps the 2-year history at about 0.12 GB compressed per billed GB: about 18 TB at ~215 GB/day,
// about 55 TB at the 650 GB/day Application Insights cap's pace, which bounds the export. Seven days stay
// in the cluster's SSD cache (about 175 GB at ~215 GB/day); older data is read from storage.
param kustoRetentionDays = 730
param kustoHotCacheDays = 7
// The hub carries ~1.31 bytes per billed byte: ~280 GB/day at ~215 GB billed, about 3.3 MB/s on average
// and 4.2 MB/s in the busiest hour of 2026-12-02. The diagnostic stream ignores the workspace cap, so only
// the 650 GB/day Application Insights cap bounds it: ~10 MB/s on average at that pace and ~13 MB/s in a
// busy hour, so auto-inflate may reach 20 throughput units (1 MB/s in each; ThrottledRequests alerts
// past that). A Standard partition takes about 1 MB/s and the count can't change after creation, so use
// the maximum (no extra cost). Auto-inflate never scales back down, so each throughput unit it reaches
// (about $22/month) stays until lowered by hand.
param exportEventHubPartitionCount = 32
param exportEventHubMaxThroughputUnits = 20
// Three days covers a weekend Kusto outage. Each throughput unit includes 84 GB of storage; the excess
// (~850 GB of three days at ~215 GB/day) is billed at blob storage rates, tens of dollars a month at most.
param exportEventHubRetentionHours = 72
// Alerts go only to sharankur while the export stabilizes; send them to azcopydev@microsoft.com once it has.
param exportAlertEmails = [
  'sharankur@microsoft.com'
]
// The busiest hour of 2026-12-02 put ~15 GB on the hub. 25 GB/hour (~19 GB billed, a ~460 GB/day pace)
// warns before the 600 GB/day workspace and 650 GB/day Application Insights caps bind.
param exportHourlyVolumeAlertMb = 25000
