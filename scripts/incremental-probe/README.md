# Single-file sync and crash-recovery check (macOS)

```sh
python3 scripts/incremental-probe/run.py 1500 40960
```

Requires the installed Bun dependencies and Subduction binary. Runs the real daemon, workers, filesystem watches and server in two temporary homes over loopback. Initial enrollment uses full sync. Only the temporary checkout loads `fault.ts`; the installed daemon and live store are not used by the test.

1. Change an existing file. Check that the host pushes it and the other peer polls it using only two document handles (directory and file).
2. Stop B and edit one line in its mirror. On A, edit another line from the same base and publish it.
3. Restart B. The fault observer kills the worker only after the server confirms the file contains its saved change hash, before the worker can update the directory notice. Check that the confirmed text already contains both edits and that the pending journal still exists.
4. Restart B again. Verify recovery, matching final revision heads, the exact expected contents of every file in both home and store copies, and journal removal.

The reported memory upper bounds sum Darwin lifetime peak physical footprints for measured single-file workers, the corresponding daemon and, on the host, the server. Initial enrollment is excluded. This is not a long soak, a power-loss simulation, or a hard memory limit for large files or deep histories.
