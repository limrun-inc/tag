# Carried ocache modules

`storage/` is a copy of `github.com/tigrisdata/ocache/storage` at v1.14.2,
wired in by the `replace` line in the root `go.mod`. It exists because the
value we need to change is a constant upstream, not a setting.

## Local changes

- `storage/orphan_sweep.go`: `orphanSweepInterval` is 1 hour instead of 24.
  Concurrent writes of one key leave raw files that no row references
  (tigrisdata/ocache#188, closed as not planned), and this sweep is the only
  thing that reclaims them. With multi-GB build snapshots written by several
  gateways at once they filled the cache volumes within hours.

## Updating

When the other ocache modules are bumped, replace `storage/` with the same
version from the module cache and reapply the changes listed above:

```bash
go mod download github.com/tigrisdata/ocache/storage@<version>
rm -rf third_party/ocache/storage
cp -R "$(go env GOMODCACHE)/github.com/tigrisdata/ocache/storage@<version>" third_party/ocache/storage
chmod -R u+w third_party/ocache/storage
```
