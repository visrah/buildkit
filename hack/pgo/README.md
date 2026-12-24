# buildkitd.pgo

CPU profile used for [profile-guided optimization](https://go.dev/doc/pgo) of
release builds of `buildkitd`. The `Dockerfile` passes it with `-pgo`. It only
affects speed, so an outdated profile is not a correctness problem.

To replace it, run a `buildkitd` started with `--debugaddr 127.0.0.1:6060`
through a mix of cold and cached builds, image pulls, exports, cache export and
import, and prune, while recording:

```
curl -o buildkitd.pgo "http://127.0.0.1:6060/debug/pprof/profile?seconds=75"
```

Merge several recordings with `go tool pprof -proto a.pprof b.pprof > buildkitd.pgo`.

Do not move it to `cmd/buildkitd/default.pgo`: `go test -cover` over several
packages then fails to link with a fingerprint mismatch.
