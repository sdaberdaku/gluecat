# Development

JDK 17 or later builds every module (CI builds the Scaladoc on JDK 17; only the compatibility suites use JDK 21).

## Layout

- Shared Scala sources in `src/main/scala` and `src/test/scala`, compiled once per artifact.
- One Maven module per artifact under `modules/spark-<minor>_<scala>/`. Each module pins its Spark, Delta and Scala
  versions as properties; CI overrides them per matrix row.
- `matrix.json` is the single source of the Spark x Delta x JDK test matrix. Pull requests that are ready for review
  run every row, the compatibility suites and the docs build; the `ci-ok` job summarises them and is the required
  status check of the `main` branch protection, so nothing merges without a green matrix. On a draft nothing runs and
  `ci-ok` is red; marking the pull request ready for review starts the run. Pushes to `main` run no tests (the merged
  tree is the one the pull request tested; `pages.yml` publishes the site). `workflow_dispatch` with `full=false` runs
  the smoke rows only.
- Maven dependencies come from the Actions cache. `deps.yml` builds each module once with a single unit test, on
  every Spark and Delta version of its rows, and saves one cache per module; the rows restore it. Without it every
  row downloads from Maven Central at the same time, and Central answers that with 429. `deps.yml` also runs on `main`
  when a POM, `matrix.json` or the Maven wrapper changes and once a week, because a pull request can read only its own
  caches and those of `main`, and an unused cache is removed after seven days.
- The AWS SDK v2 modules `glue` and `sts` are `provided` dependencies: the jar contains no SDK classes, and the
  published POM (the module's own `pom.xml`) lists them as `provided` and nothing from the SDK at compile or runtime
  scope (`PackagingIT` and `PublishedPomSuite` check both).

## Make targets

```
make ministack-up    # Glue/STS/IAM emulator on localhost:4566
make test            # unit tests of one module (MODULE=spark-4.1_2.13 by default)
make verify          # unit tests, the jar, and integration tests against the jar
make package         # every module's jar
make matrix          # full CI matrix on GitHub Actions for the current branch
make compat-up       # MiniStack, Trino and Spark 4.1 with the Glue Hive client (replaces ministack-up's)
make compat          # Trino and that Spark read gluecat's tables, and gluecat reads theirs
make compat-down     # stops them and empties /tmp/gluecat-compat; make ministack-up brings back the emulator
make docs            # serve this site locally with mkdocs
```

Other Spark lines: `make verify MODULE=spark-3.5_2.12`; override versions with `-Dspark.version=...
-Ddelta.version=...`.

## Tests

Unit tests are `*Suite` classes (surefire, run against `target/classes`); integration tests are `*IT` classes
(failsafe, run against the module's jar) and use MiniStack, a local AWS emulator for Glue, STS and IAM
(`ministackorg/ministack`, version pinned in the `Makefile` and `ci.yml`). Real AWS is never used.

## Dependency updates

Renovate (`renovate.json`) opens pull requests on Monday mornings for GitHub Actions, Maven plugins and test
libraries, and the container images in `ci.yml`, `docker/docker-compose.yml` and the `Makefile`, and keeps at most
four of them open at a time. Patch, pin and digest updates arrive as one "patch updates" pull request that merges
itself once `ci-ok` passes. Minor updates arrive as one "minor updates" pull request that a person reviews. GitHub
Actions updates of any size are their own pull request and merge by themselves. Major updates wait for review,
including every new Trino release, whose tags are plain integers. Renovate never touches Spark, Delta, Scala,
hadoop-aws or the AWS SDK versions: the discovery workflow owns the first four, and the SDK is the `provided` floor.
The `spark-with-glue` legacy image is pinned by hand.

## Discovery

`discover.yml` runs every day at 05:30 UTC. It asks Maven Central for new Spark and Delta releases, runs
`scripts/discover.py`, and opens a pull request that updates the module POMs, `matrix.json` and the version tables
(`scripts/render_tables.py` renders the tables and the example command in the README and quickstart). The pull
request runs the full matrix and merges itself once `ci-ok` is green. The same run repairs an open discovery pull
request: it rebases one that is behind, closes and redoes one that conflicts (only when the bot wrote every commit),
reruns a failed CI once, and fails with an error naming the pull request when the second run fails too, which sends
the owner an email. It also dispatches `pages.yml` when no Pages run followed the latest documentation commit.

`scripts/discover.py` owns the Spark, Delta, Scala and hadoop-aws versions in the module POMs and in `matrix.json`.
Every module keeps at least one row on its own Spark and Delta versions, and every row names an existing module;
`python scripts/render_tables.py --check` (run by CI) fails with the module's name otherwise. After editing those
files by hand, rerun `python scripts/render_tables.py`.

When a discovery pull request fails, fix the code, or pin the failing rows to the old Spark patch in `matrix.json`.
Reverting an update by hand does not stick: the next run proposes it again. To decline an update, add it to
`scripts/discover-ignore.txt` (one entry per line, `#` starts a comment; the file explains the formats): `spark 4.3`,
`spark 4.2.1`, `delta 4.5.0`, `delta 4.5.0 spark-4.0_2.13` or `module spark-4.3_2.13`. A new module is not
published by the pull request. It needs a release tag, which includes it in the next release.

## Compatibility containers

`docker/docker-compose.yml` starts MiniStack, Trino 484 and a legacy Spark 4.1 (Spark 4.1.3 with the Glue Hive
client for Spark 4; Delta 4.4.1 is downloaded on its first run) for the `TrinoCompat*IT` and `LegacyHiveGlueCompat*IT`
suites. `make compat-up` creates `/tmp/gluecat-compat` (mode 0777), where the tests write table data that both
readers see at the same path, and starts the stack; `make compat` runs the suites; `make compat-down` stops it.
Without the `TRINO_URL` and `LEGACY_SPARK_CONTAINER` environment variables the suites are skipped.

## This site

`make docs` copies the logo and `CHANGELOG.md` into `docs/site/` (both copies are git-ignored), installs the pinned
`mkdocs` and `mkdocs-material` and serves the site. `mkdocs build --strict` must pass with no warnings; CI runs it on
every pull request. The Scaladoc is built from the Spark 4.1 module in `pages.yml` and published under `/api/`.
