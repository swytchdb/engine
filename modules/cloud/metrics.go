/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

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
		Help: "Per-blob CDN GETs (sidecar stragglers and effect lookups; excludes outbox-served reads)",
	})
)
