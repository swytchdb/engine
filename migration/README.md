# Importing SWYTCH01 data directories

On the first open of a data directory without `graphs/`, the engine holds the
directory lock and uses this package to read the old effect files. A directory
with an existing graph store uses that store directly.

The files are `<node>/<offset % 64>.swytch`. The reader checks the version,
byte order, bucket identity, linked table of contents and record checksums.
It skips unpublished and deleted entries. Each callback receives the original
node and offset plus a read-only view of the payload.

The engine reconstructs the frontiers and publishes a staged graph store.
Migration can require enough memory for the old history. If it fails, the
original files remain available for retry. A successful import also leaves
the old files untouched.
