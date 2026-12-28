package cloud

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// --- Cloud sync outbox ---

var (
	cloudOutboxPending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "cluster_cloud_outbox_pending",
		Help: "Un-acked effects held in the cloud upload outbox (each pins its vertex in the pool)",
	})

	cloudOutboxEnqueuedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cluster_cloud_outbox_enqueued_total",
		Help: "Effects enqueued for cloud upload, including local mints, ancestry backfills, and fetch replies",
	})

	cloudAncestryUploadedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cluster_cloud_ancestry_uploaded_total",
		Help: "Dep-ancestors enqueued alongside a mint because the cloud was missing them (a hole being healed)",
	})

	cloudEffectsSentTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cluster_cloud_effects_sent_total",
		Help: "Effect envelopes handed to the upload stream (includes re-sends after reconnect)",
	})

	cloudEffectsAckedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cluster_cloud_effects_acked_total",
		Help: "Effects durably acked by the cloud",
	})

	cloudEffectsNackedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cluster_cloud_effects_nacked_total",
		Help: "Effects the cloud failed to store (scheduled for re-send)",
	})

	cloudStreamReconnectsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cluster_cloud_stream_reconnects_total",
		Help: "WriteEffects stream failures that triggered a reconnect",
	})

	cloudSidecarEffectsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cluster_cloud_sidecar_effects_total",
		Help: "Closure effects delivered inline by GetTips responses (installed without per-blob CDN fetches)",
	})

	cloudCDNFetchesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cluster_cloud_cdn_fetch_total",
		Help: "Per-blob CDN GETs (sidecar stragglers and PreferCDN fetches; excludes outbox-served reads)",
	})
)
