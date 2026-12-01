#!/usr/bin/env nu

# Undoes the filesystem store's 256-way content split, for a rollback to a
# build from before it.
#
# A build from before the split reads only `<content_path>/d2/<hash>-<size>-<generation>`.
# It sees the shard folders `<content_path>/d2/00` to `ff` as names it cannot
# parse, so the blobs inside them are never loaded and their space is never
# reclaimed. This moves every blob from its shard back to `<content_path>/d2/`,
# deletes the temporary files (`.tmp-*`) a stopped process left in the shards,
# and removes the emptied shard folders.
#
# Run it only while NativeLink is stopped: a running store keeps writing into
# the shards. A move is a rename within one filesystem, so no data is copied.
#
# Usage: nu tools/cas-unshard.nu <content_path>
#   e.g. nu tools/cas-unshard.nu ~/.cache/nativelink/cas/content

def main [content_path: path] {
    let d2 = ($content_path | path join "d2")
    if not ($d2 | path exists) {
        error make { msg: $"($d2) does not exist" }
    }
    let shards = (
        ls $d2
        | where type == dir
        | where { |it| ($it.name | path basename) =~ '^[0-9a-f]{2}$' }
        | get name
    )
    mut moved = 0
    mut removed = 0
    for shard in $shards {
        for file in (ls --all $shard | where type == file | get name) {
            if (($file | path basename) | str starts-with ".tmp-") {
                rm $file
                $removed += 1
            } else {
                mv --no-clobber $file $d2
                $moved += 1
            }
        }
        if (ls --all $shard | is-empty) {
            rm $shard
        } else {
            print $"($shard) is not empty after the move; left in place"
        }
    }
    print $"moved ($moved) blobs to ($d2), removed ($removed) temporary files, from ($shards | length) shards"
}
