# Engine-build parity (mandatory check before any A/B or deploy)

**Why this doc exists:** `sbt stageNatives` bakes whatever engine `SENZING_DIR` (default
`/opt/senzing`) holds into the FAT jar, silently. In one measured case the Spark feeder ran ~20% slower
than a native Rust consumer on the same database. After ruling out host, executors, connections, network
and contention, the cause was a **stale engine build bundled in the FAT jar**: the jar carried an older
release, while the Rust consumer ran a newer build with fewer database round-trips per record. Same
feeder, same DB, same concurrency. Rebuilding the jar against the consumer's engine restored parity
(host CPU 44% → 55.5%, matching the Rust consumer's 57%). **Run the same engine build on every node.**
This is the check and the rebuild procedure that keep it from regressing.

## The rule
Before any A/B or deploy, the feeder's engine `apiVersion` (from `get_stats`) MUST equal that of
whatever you compare it with or deploy it beside. Check both:
```
# feeder (once a get_stats sample logs):
docker logs sz-spark-feeder | grep -oE '"apiVersion":"[^"]+"' | tail -1
# the other consumer:
docker logs <consumer-container> | grep -oE '"apiVersion":"[^"]+"' | tail -1
```
If they differ, the jar was built against the wrong engine; rebuild (below).

## Build against a specific engine install
`stageNatives` needs a `SENZING_DIR` in the `/opt/senzing` layout (`er/lib`, `er/resources`,
`er/sdk/java/sz-sdk.jar`, `data/`) whose **natives AND `sz-sdk.jar` come from the same release**. The
JNI symbol set can change between builds, so an old jar with new natives fails with
`UnsatisfiedLinkError`.
```
# 1. Point SENZING_DIR at the install whose engine you need, and confirm its version
export SENZING_DIR=/path/to/senzing      # /opt/senzing layout
strings $SENZING_DIR/er/lib/libSz.so | grep -oE '[0-9]+\.[0-9]+\.[0-9]+\.[0-9A-Z_]+' | sort -u

# 2. Build the FAT jar against it, then VERIFY the bundled engine version
sbt stageNatives assembly verifyAssembly
unzip -p target/scala-2.13/sz-spark-assembly.jar native/linux-x86_64/lib/libSz.so \
  | strings | grep -oE '[0-9]+\.[0-9]+\.[0-9]+\.[0-9A-Z_]+' | sort -u   # must match step 1
```
Then build the image, deploy, and re-check that the runtime `apiVersion` matches (the rule above).

## ⚠ Gotchas learned the hard way
- The per-build "native drift gate" (comparing a new sz_spark jar's native CRC manifest to the PRIOR
  sz_spark jar) only proves consistency *with the last sz_spark build*. It will NOT catch a mismatch
  against another consumer if every sz_spark build used the same stale `SENZING_DIR`. Use the
  `apiVersion` check, not the drift gate, for parity.
- Old jar + new natives → `UnsatisfiedLinkError` (JNI surface differs). Jar and natives must match.
- `run-redo.sh` sources `env.sh` ONCE at loop start, so an `IMAGE` change needs a full loop restart;
  stale loops keep launching the old image and fight the new one over the `sz-spark-redo` name.
