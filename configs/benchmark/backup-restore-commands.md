# Isolated VictoriaMetrics backup and restore example

Examples only. Replace every path with fresh, isolated test directories after A4 has ended. Never point these commands at an active benchmark or production data. Run tools from the same VictoriaMetrics Community release as the test server. Keep the backup destination outside `-storageDataPath`.

Create a snapshot-backed local filesystem backup while the isolated vmsingle is running:

```sh
vmbackup \
  -storageDataPath=/var/tmp/hm-bench/vm-data \
  -snapshot.createURL=http://127.0.0.1:18428/snapshot/create \
  -dst=fs:///var/tmp/hm-bench/backup
```

Stop only that isolated vmsingle before restoring into a fresh destination:

```sh
vmrestore \
  -src=fs:///var/tmp/hm-bench/backup \
  -storageDataPath=/var/tmp/hm-bench/vm-restore
```

Start the isolated server against `/var/tmp/hm-bench/vm-restore`, then compare the known synthetic series count and query values before/after restore. A local backup on the same physical disk does not protect against disk loss. Back up HomeMonitor configuration, queue, and incident journal separately; vmbackup only contains VictoriaMetrics data.
