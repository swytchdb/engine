package cluster

// Version is the application build sent in Cloud metadata.
var Version = "dev"

// The 1.8 wire format is incompatible with earlier clusters. Select it
// before exchanging any application frames, including on inbound joins.
const clusterALPN = "swytch-cluster/1.8"
