#!/usr/bin/env bash

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Mounts LazyFS at /mzdata, backed by /mzdata-lazyfs, then runs the regular
# entrypoint. The built-in Postgres, the persist file blob and the secrets all
# live in /mzdata, so killing the container, which kills LazyFS with it, loses
# every write to them that was not fsynced.

set -euo pipefail

# libeatmydata acknowledges fsync without passing it on to LazyFS, so every
# kill would lose all data written since the container started.
export MZ_EAT_MY_DATA=0

# LazyFS holds a descriptor for every file open through the mount, and
# Postgres alone exceeds the default soft limit of 1024. Out of descriptors,
# LazyFS acknowledges fsync without writing anything: it marks the cached data
# clean and then ignores the failed open of the backing file.
ulimit -n "$(ulimit -Hn)"

# Single-threaded (-s), because concurrent file operations race in LazyFS's
# cache and crash or hang it (dsrhaslab/lazyfs#19). LazyFS prints a line per
# truncate to stdout, which would flood the container log. Its own log goes to
# the file set in lazyfs.toml.
lazyfs /mzdata --config-path /etc/lazyfs.toml \
    -o modules=subdir -o subdir=/mzdata-lazyfs -f -s > /dev/null &
# NOTE: `mountpoint /mzdata` is true before LazyFS is up, since the volume is
# mounted there too. Postgres changes into its data directory at startup and
# uses relative paths from then on, so starting it early puts all its I/O on
# the volume underneath, out of LazyFS's reach.
until grep -qs " /mzdata fuse.lazyfs " /proc/mounts; do
    # Fails, and so exits the script, once LazyFS has died.
    kill -0 $!
    sleep 0.1
done

exec entrypoint.sh "$@"
