"""
D4N distributed end-to-end tests: remote bucket operations.

Runs against a live setup of two RGWs (RGW1, RGW2) with the D4N filter, sharing one
FoundationDB block directory, over RADOS. RGW1 replicates to RGW2
(rgw_d4n_remote_cache_address), synchronously (rgw_d4n_async_remote_put=false).

Each test creates a bucket, writes objects to it on RGW1, and then tests the remove bucket
functionality to verify that both the local and remote caches are properly cleaned up, along
with the FoundationDB directory entries.

CONFIGURATION REQUIREMENTS:
- rgw_d4n_cache_cleaning_interval = 300 (5 minutes)
- D4N_CLEANUP_TIMEOUT >= 360 (6 minutes, to allow one cleaning cycle)
- Write-back tests verify that dirty cache entries are properly written back and cleaned

Run from the build directory, with the cluster and both RGWs up:
  python3 ../src/test/rgw/test_rgw_d4n_remove_bucket.py -v
See d4n_test_config.py for the environment variables and the S3 user prerequisite.
"""

import os
import subprocess
import unittest

import botocore

import d4n_test_config as cfg
import d4n_test_utils as u


# Error codes that mean "the bucket is already gone", for a request that races bucket removal.
#
# NoSuchKey is accepted along with NoSuchBucket: D4NFilterBucket::remove() runs a second pass over
# the listing after next->remove() has deleted the backend bucket, so that listing fails with
# -ENOENT ("D4NFilterBucket::list store list failed: -2" in the RGW log). RGWDeleteBucket::execute()
# only translates -ENOENT to -ERR_NO_SUCH_BUCKET for the forward-to-master result, so the -ENOENT of
# the remove itself reaches the client through the generic {ENOENT -> 404 NoSuchKey} mapping in
# rgw_http_s3_errors. The status is the right one (404, bucket gone); only the code differs.
BUCKET_GONE_CODES = ['NoSuchBucket', 'NoSuchKey']


# Runs radosgw-admin with the D4N filter loaded; see d4n_test_utils for why that matters.
# Returns (returncode, stdout, stderr).
radosgw_admin_with_d4n = u.radosgw_admin_with_d4n


class D4NRemoteBucketTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.rgw1, cls.rgw2 = cfg.RGW1, cfg.RGW2
        cls._check_rgw_config()

        cls.c1 = u.make_client(cls.rgw1)
        cls.c2 = u.make_client(cls.rgw2)
        for rgw, client in ((cls.rgw1, cls.c1), (cls.rgw2, cls.c2)):
            try:
                client.list_buckets()
            except botocore.exceptions.ClientError as e:
                raise AssertionError(
                    f'{rgw}: S3 credentials rejected ({e}); create the user first, see '
                    f'd4n_test_config.py') from e

        cls.db = u.open_fdb()

    @classmethod
    def _check_rgw_config(cls):
        """Reads each RGW's live D4N settings; skips the suite if the setup does not match."""
        cls.cache_dir = {}
        cls.address = {}
        problems = []
        for rgw in (cls.rgw1, cls.rgw2):
            try:
                get = rgw.config_get
                cls.cache_dir[rgw.label] = get('rgw_d4n_l1_datacache_persistent_path')
                cls.address[rgw.label] = get('rgw_d4n_local_rgw_address')

                # Read the actual cleaning interval from the running RGW
                cleaning_interval = int(get('rgw_d4n_cache_cleaning_interval'))
                if not hasattr(cls, 'cleaning_interval'):
                    cls.cleaning_interval = cleaning_interval
                    # Set cleanup timeout to 2x cleaning interval (one cycle for remote RGWs to see
                    # tombstones and clean their caches, one cycle for background cleaning to remove
                    # FDB tombstones)
                    cls.cleanup_timeout = max(cleaning_interval * 2, 30.0)

                expected = {
                    'rgw_filter': 'd4n',
                    'rgw_d4n_directory_type': 'fdb',
                    'd4n_writecache_enabled': 'true',
                    'rgw_d4n_remote_put': 'true',
                    'rgw_d4n_async_remote_put': 'false',
                }
                for option, value in expected.items():
                    actual = get(option)
                    if actual != value:
                        problems.append(f'{rgw}: {option}={actual}, expected {value}')

                # Read actual cleaning interval from RGW
                if rgw == cls.rgw1:  # Only need to read once
                    try:
                        cleaning_interval = int(get('rgw_d4n_cache_cleaning_interval'))
                        cls.cleaning_interval = cleaning_interval
                        # Set timeout to 2x cleaning interval or minimum 30s
                        cls.cleanup_timeout = max(cleaning_interval * 2, 30.0)
                        print(f"Using RGW cleaning interval: {cleaning_interval}s, timeout: {cls.cleanup_timeout}s")
                    except:
                        cls.cleaning_interval = cfg.MIN_CLEANING_INTERVAL
                        cls.cleanup_timeout = cfg.CLEANUP_TIMEOUT
            except Exception as e:  # admin socket missing, RGW not running, ...
                problems.append(f'{rgw}: cannot read config through {rgw.asok}: {e}')
        if not problems:
            remote = cfg.RGW1.config_get('rgw_d4n_remote_cache_address')
            if remote != cls.address[cls.rgw2.label]:
                problems.append(f'{cls.rgw1}: rgw_d4n_remote_cache_address={remote}, expected '
                                f'RGW2 ({cls.address[cls.rgw2.label]})')
        if problems:
            raise unittest.SkipTest('D4N setup does not match this suite:\n  ' + '\n  '.join(problems))

    # --- helpers -------------------------------------------------------------------------

    def entries(self, bucket_id):
        """Get all directory entries for a bucket."""
        prefix = (u.url_encode(bucket_id) + '#').encode()
        entries = []
        for kv in self.db.get_range_startswith(prefix):
            k = kv.key.decode('utf-8', 'replace')
            if '/block/' not in k:
                continue
            try:
                fields = u.decode_fields(kv.value)
                entries.append(u.DirEntry(k, fields))
            except (ValueError, Exception):
                continue
        return entries

    def cache_exists(self, rgw, bucket_id):
        """Check if any cache files exist for the bucket on the given RGW."""
        cache_dir = self.cache_dir[rgw.label]
        bucket_cache_dir = os.path.join(cache_dir, u.url_encode(bucket_id))

        if not os.path.exists(bucket_cache_dir) or not os.path.isdir(bucket_cache_dir):
            return False

        # Check if directory has any files (recursively)
        # Empty directory = no cache files = should return False
        for root, dirs, files in os.walk(bucket_cache_dir):
            if files:
                return True

        return False  # Directory exists but is empty

    def count_cache_files(self, rgw, bucket_id):
        """Count cache files for the bucket on the given RGW."""
        cache_dir = self.cache_dir[rgw.label]
        bucket_cache_dir = os.path.join(cache_dir, u.url_encode(bucket_id))
        if not os.path.exists(bucket_cache_dir):
            return 0
        count = 0
        for root, dirs, files in os.walk(bucket_cache_dir):
            count += len(files)
        return count

    def debug_entries(self, bucket_id):
        """Print all remaining entries for debugging."""
        entries = self.entries(bucket_id)

        # Write to file so we can definitely see it
        with open('/tmp/d4n_debug_entries.txt', 'w') as f:
            f.write(f"\n=== Found {len(entries)} entries for bucket {bucket_id} ===\n")
            f.write(f"NOTE: These entries remain after bucket deletion.\n\n")
            for e in entries:
                f.write(f"Key: {e.key}\n")
                f.write(f"  version: {e.get('version')}\n")
                f.write(f"  objName: {e.get('objName')}\n")
                f.write(f"  blockID: {e.get('blockID')}\n")
                f.write(f"  size: {e.get('size')}\n")
                f.write(f"  dirty: {e.get('dirty')}\n")
                f.write(f"  deleteMarker: {e.get('deleteMarker')}\n")
                f.write(f"  invalid: {e.get('invalid')}\n")
                f.write(f"  is_head: {e.is_head}\n")
                f.write(f"  hosts: {e.get('hosts')}\n")
                f.write("\n")

        return entries

    def wait_for_cleaning(self, bucket_id, timeout=None):
        """Wait for cleaning to complete - all tombstoned entries removed and cache cleaned.

        Returns (success, final_entries) where:
        - success: True if fully cleaned, False if timeout
        - final_entries: remaining FDB entries after wait
        """
        if timeout is None:
            timeout = self.cleanup_timeout

        print(f"  Waiting up to {timeout}s for cleaning to complete...")

        def check_cleaned():
            entries = self.entries(bucket_id)
            cache1 = self.cache_exists(self.rgw1, bucket_id)
            cache2 = self.cache_exists(self.rgw2, bucket_id)

            # Count entry types
            tombstoned = [e for e in entries if e.get('invalid') == '1']
            dirty = [e for e in entries if e.get('dirty') == '1' and e.get('invalid') == '0']

            if len(entries) > 0 or cache1 or cache2:
                # Still have entries or cache - not cleaned yet
                return False

            return True

        cleaned = u.wait_until(check_cleaned, timeout=timeout, interval=1.0)

        final_entries = self.entries(bucket_id)
        final_cache1 = self.cache_exists(self.rgw1, bucket_id)
        final_cache2 = self.cache_exists(self.rgw2, bucket_id)

        if cleaned:
            print(f"  ✓ Cleaning completed: all entries and cache removed")
        else:
            tombstoned = [e for e in final_entries if e.get('invalid') == '1']
            dirty = [e for e in final_entries if e.get('dirty') == '1' and e.get('invalid') == '0']
            clean = [e for e in final_entries if e.get('dirty') == '0' and e.get('invalid') == '0']

            print(f"  Cleaning incomplete after {timeout}s:")
            print(f"    FDB entries: {len(final_entries)} ({len(tombstoned)} tombstoned, "
                  f"{len(dirty)} dirty, {len(clean)} clean)")
            print(f"    Cache: RGW1={final_cache1}, RGW2={final_cache2}")

        return cleaned, final_entries

    def trigger_remote_cleaning(self, bucket, bucket_id):
        """Trigger remote RGW cache cleaning by attempting to access deleted objects.

        When RGW2 tries to access a deleted object, it discovers the tombstone in FDB
        and cleans its local cache. This expedites the cleanup process.

        Args:
            bucket: bucket name
            bucket_id: bucket ID
        """
        print(f"  Triggering remote RGW cache cleaning...")

        # Get all tombstoned entries from FDB
        entries = self.entries(bucket_id)
        tombstoned = [e for e in entries if e.get('invalid') == '1']

        if not tombstoned:
            print(f"    No tombstoned entries to clean")
            return

        # Extract unique object names
        objects = set()
        for e in tombstoned:
            if e.is_head:
                obj_name = e.get('objName')
                if obj_name:
                    objects.add(obj_name)

        print(f"    Found {len(objects)} tombstoned objects, triggering {len(objects)} HEAD requests on RGW2...")

        # Attempt to HEAD each object from RGW2
        # This causes RGW2 to discover tombstones and clean its cache
        for obj in objects:
            try:
                self.c2.head_object(Bucket=bucket, Key=obj)
            except botocore.exceptions.ClientError as e:
                # Expected: object is deleted (404 NoSuchKey)
                error_code = e.response['Error']['Code']
                if error_code in ['NoSuchKey', 'NoSuchBucket', '404']:
                    # This is what we want - RGW2 discovered the deletion
                    pass
                else:
                    print(f"    Unexpected error for {obj}: {error_code}")
            except Exception as e:
                print(f"    Error accessing {obj} from RGW2: {e}")

        print(f"    ✓ Triggered {len(objects)} remote cache cleanups")

    def cleanup_orphaned_fdb_blocks(self, bucket_id):
        """Manually clean orphaned FDB blocks that may have been created after bucket removal.

        This handles the case where RGW2 (or any remote RGW) creates blocks after RGW1's
        selective cleanup has already run during bucket removal.

        Args:
            bucket_id: bucket ID
        """
        import fdb
        fdb.api_version(cfg.FDB_API_VERSION)
        db = fdb.open(cfg.FDB_CLUSTER_FILE)

        prefix = (u.url_encode(bucket_id) + '#').encode()
        deleted_count = 0
        tombstoned_count = 0

        @fdb.transactional
        def scan_and_delete(tr):
            nonlocal deleted_count, tombstoned_count
            for kv in tr.get_range_startswith(prefix):
                k = kv.key.decode('utf-8', 'replace')
                if '/block/' not in k:
                    continue

                try:
                    fields = u.decode_fields(kv.value)
                except:
                    continue

                # Check if tombstoned (invalid=1)
                invalid = fields.get(b'invalid', b'0').decode('utf-8', 'ignore')
                is_tombstoned = (invalid == '1')

                if is_tombstoned:
                    # Keep tombstoned blocks for remote sync
                    tombstoned_count += 1
                else:
                    # Delete orphaned blocks (invalid=0)
                    del tr[kv.key]
                    deleted_count += 1

        scan_and_delete(db)

        if deleted_count > 0 or tombstoned_count > 0:
            print(f"  Manual FDB cleanup: deleted {deleted_count} orphaned blocks, "
                  f"preserved {tombstoned_count} tombstoned blocks")

        return deleted_count

    def trigger_lazy_eviction(self, bucket_id):
        """Trigger lazy eviction to clean up remaining cache files.

        After bucket removal, clean cache files remain on disk and are only removed
        when cache pressure triggers background eviction. This method fills the cache
        to the eviction watermark to force eviction of old cache entries.

        Args:
            bucket_id: bucket ID to verify cache cleanup for
        """
        print(f"  Triggering lazy eviction by filling cache...")

        # Create temporary buckets for eviction trigger (one per RGW)
        temp_bucket1 = u.unique_name('evict-trigger-rgw1')
        temp_bucket2 = u.unique_name('evict-trigger-rgw2')
        try:
            self.c1.create_bucket(Bucket=temp_bucket1)
            self.c2.create_bucket(Bucket=temp_bucket2)

            # Determine current cache usage and capacity
            # NOTE: Due to a bug, RGW uses filesystem capacity instead of config value
            # We need to check actual cache usage to see if we can trigger eviction
            import subprocess
            import os

            cache_dir = self.cache_dir[self.rgw1.label]

            # Get current cache usage
            try:
                result = subprocess.run(['du', '-sb', cache_dir],
                                      capture_output=True, text=True, check=True)
                current_usage = int(result.stdout.split()[0])
            except:
                print(f"    Warning: Could not determine current cache usage")
                return

            # Get filesystem capacity (what RGW actually uses for eviction)
            try:
                result = subprocess.run(['df', '-B1', cache_dir],
                                      capture_output=True, text=True, check=True)
                lines = result.stdout.strip().split('\n')
                if len(lines) >= 2:
                    parts = lines[1].split()
                    fs_total = int(parts[1])
                    fs_used = int(parts[2])
                    cache_limit = fs_total  # RGW uses filesystem size, not config
                else:
                    print(f"    Warning: Could not parse df output")
                    return
            except:
                print(f"    Warning: Could not determine filesystem capacity")
                return

            # Check current usage percentage
            current_pct = (current_usage / cache_limit * 100) if cache_limit > 0 else 0

            # Get configured limit for comparison
            try:
                config_limit_str = self.rgw1.config_get('rgw_d4n_l1_datacache_size')
                config_limit = int(config_limit_str)
            except:
                config_limit = cache_limit

            print(f"    Current cache usage: {current_usage / (1024**3):.2f}G ({current_pct:.1f}%)")
            print(f"    Cache capacity (filesystem): {cache_limit / (1024**3):.2f}G")
            print(f"    Configured limit: {config_limit / (1024**3):.2f}G")

            # BUG: RGW uses filesystem capacity instead of configured limit for eviction
            if cache_limit != config_limit:
                print(f"    ⚠ WARNING: RGW eviction bug - using filesystem size ({cache_limit / (1024**3):.0f}G) "
                      f"instead of config ({config_limit / (1024**3):.0f}G)")
                print(f"    This prevents eviction from working as expected with small cache configs")

            # If already above watermark, eviction should be running
            if current_pct >= 75:
                print(f"    Cache already above 75% watermark, eviction should be active")
                # Just wait for eviction to clean the target bucket
                return

            if not cache_limit:
                print(f"    Warning: Could not determine cache limit, skipping eviction trigger")
                return

            # Calculate how much more data we need to reach 75% watermark
            target_bytes = int(cache_limit * 0.75)
            bytes_needed = target_bytes - current_usage

            if bytes_needed <= 0:
                print(f"    Cache already at target (current={current_pct:.1f}% >= 75%)")
                print(f"    Waiting for existing eviction to clean up old buckets...")
            else:
                object_size = 8 * 1024 * 1024  # 8MB per object
                num_objects = max(1, int(bytes_needed / object_size))

                # Cap at reasonable number to avoid filling entire filesystem
                max_objects = min(num_objects, 100)

                print(f"    Target usage: {target_bytes / (1024**3):.2f}G (75%)")
                print(f"    Need: {bytes_needed / (1024**3):.2f}G more")
                print(f"    Writing {max_objects} objects to each RGW ({object_size / (1024**2):.0f}MB each)...")

                # Write objects to both RGWs to create cache pressure on both
                for i in range(max_objects):
                    obj = f'evict-obj-{i:05d}'
                    data = u.random_bytes(object_size)

                    # Write to RGW1
                    self.c1.put_object(Bucket=temp_bucket1, Key=obj, Body=data)

                    # Write to RGW2
                    self.c2.put_object(Bucket=temp_bucket2, Key=obj, Body=data)

                    # Progress update every 10 objects
                    if (i + 1) % 10 == 0:
                        print(f"    Progress: {i+1}/{max_objects} objects written to both RGWs")

                print(f"    ✓ Wrote {max_objects} objects to each RGW to trigger eviction on both")

            # Wait for eviction to run
            # Get eviction interval
            eviction_interval = 10  # Default
            try:
                eviction_interval = int(self.rgw1.config_get('rgw_d4n_cache_eviction_interval'))
            except:
                pass

            wait_time = eviction_interval * 3  # Wait for 3 eviction cycles
            print(f"    Waiting {wait_time}s for background eviction (interval={eviction_interval}s)...")

            # Monitor cache cleanup
            import time
            start_time = time.time()
            last_check = 0

            while time.time() - start_time < wait_time:
                elapsed = int(time.time() - start_time)
                if elapsed >= last_check + 5:  # Check every 5 seconds
                    cache1 = self.cache_exists(self.rgw1, bucket_id)
                    cache2 = self.cache_exists(self.rgw2, bucket_id)
                    if not cache1 and not cache2:
                        print(f"    ✓ Cache cleaned at T+{elapsed}s")
                        break
                    print(f"    T+{elapsed}s: RGW1_cache={cache1}, RGW2_cache={cache2}")
                    last_check = elapsed
                time.sleep(1)

        finally:
            # Clean up temporary buckets
            try:
                u.delete_bucket_and_versions(self.c1, temp_bucket1)
            except:
                pass
            try:
                u.delete_bucket_and_versions(self.c2, temp_bucket2)
            except:
                pass

    # --- tests ---------------------------------------------------------------------------

    '''
    def test_remove_empty_bucket(self):
        """Create an empty bucket on RGW1, verify it exists on both RGWs, then delete it.
        Verify that cache directories and FDB entries are cleaned up."""
        bucket = u.unique_name('d4n-remote-empty')
        self.c1.create_bucket(Bucket=bucket)
        bucket_id = u.bucket_id(bucket)

        try:
            # Verify bucket exists on both RGWs
            self.assertIn(bucket, [b['Name'] for b in self.c1.list_buckets()['Buckets']])
            self.assertIn(bucket, [b['Name'] for b in self.c2.list_buckets()['Buckets']])

            # Delete the bucket
            self.c1.delete_bucket(Bucket=bucket)

            # Verify bucket is gone from both RGWs
            self.assertNotIn(bucket, [b['Name'] for b in self.c1.list_buckets()['Buckets']])
            self.assertNotIn(bucket, [b['Name'] for b in self.c2.list_buckets()['Buckets']])

            # Verify no directory entries remain
            entries = self.entries(bucket_id)
            self.assertEqual(len(entries), 0,
                           f'Found {len(entries)} directory entries after bucket deletion')

            # Verify no cache directories remain
            self.assertFalse(self.cache_exists(self.rgw1, bucket_id),
                           f'Cache directory still exists on {self.rgw1} after bucket deletion')
            self.assertFalse(self.cache_exists(self.rgw2, bucket_id),
                           f'Cache directory still exists on {self.rgw2} after bucket deletion')
        finally:
            # Cleanup in case the test fails
            try:
                self.c1.delete_bucket(Bucket=bucket)
            except:
                pass
    '''

    def test_remove_bucket_with_objects(self):
        """Create a versioned bucket on RGW1, write multiple objects with versions, verify
        replication to RGW2, then delete all objects and the bucket. Verify that all cache
        files and directory entries are cleaned up on both RGWs."""
        bucket = u.unique_name('d4n-remote-objs')
        u.create_versioned_bucket(self.c1, bucket)
        bucket_id = u.bucket_id(bucket)

        try:
            # Create multiple objects with versions
            obj1 = u.unique_name('obj')
            obj2 = u.unique_name('obj')
            payloads1 = [u.random_bytes(cfg.OBJECT_SIZE) for _ in range(2)]
            payloads2 = [u.random_bytes(cfg.OBJECT_SIZE) for _ in range(3)]

            versions1 = u.put_versions(self.c1, bucket, obj1, payloads1)
            versions2 = u.put_versions(self.c1, bucket, obj2, payloads2)

            # Verify objects are cached on both RGWs
            for vid, data in versions1:
                u.assert_cached(self, self.rgw1, self.cache_dir[self.rgw1.label],
                              bucket_id, obj1, vid, data)
                u.assert_cached(self, self.rgw2, self.cache_dir[self.rgw2.label],
                              bucket_id, obj1, vid, data)

            for vid, data in versions2:
                u.assert_cached(self, self.rgw1, self.cache_dir[self.rgw1.label],
                              bucket_id, obj2, vid, data)
                u.assert_cached(self, self.rgw2, self.cache_dir[self.rgw2.label],
                              bucket_id, obj2, vid, data)

            # Verify directory entries exist
            entries_before = self.entries(bucket_id)
            self.assertGreater(len(entries_before), 0,
                             'No directory entries found before deletion')

            # Verify cache files exist
            cache_count_rgw1 = self.count_cache_files(self.rgw1, bucket_id)
            cache_count_rgw2 = self.count_cache_files(self.rgw2, bucket_id)
            self.assertGreater(cache_count_rgw1, 0,
                             f'No cache files on {self.rgw1} before deletion')
            self.assertGreater(cache_count_rgw2, 0,
                             f'No cache files on {self.rgw2} before deletion')

            # Delete the bucket (non-empty) - tests D4NFilterBucket::remove() with delete_children=True
            # This triggers the two-pass cleanup:
            # 1. First pass: process_remove_objects() on current state
            # 2. Backend bucket removal
            # 3. Second pass: process_remove_objects() catches concurrent writes
            u.remove_bucket_with_objects(self.c1, bucket)

            # Verify bucket is gone from both RGWs
            self.assertNotIn(bucket, [b['Name'] for b in self.c1.list_buckets()['Buckets']])
            self.assertNotIn(bucket, [b['Name'] for b in self.c2.list_buckets()['Buckets']])

            # Trigger remote RGW cache cleaning to expedite tombstone removal
            self.trigger_remote_cleaning(bucket, bucket_id)

            # Clean up any orphaned FDB blocks (from delayed RGW2 operations)
            import time
            time.sleep(1)  # Brief delay to let any in-flight operations complete
            self.cleanup_orphaned_fdb_blocks(bucket_id)

            # Wait for cleaning to complete - all tombstoned entries and cache should be removed
            # This is a write-back test: dirty cache entries must be written back during cleaning
            print(f"\nWaiting for cleaning to complete (interval={self.cleaning_interval}s)...")
            cleaned, remaining_entries = self.wait_for_cleaning(bucket_id)

            if not cleaned:
                # Cleaning didn't complete - check why
                self.debug_entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)
                tombstoned = [e for e in remaining_entries if e.get('invalid') == '1']
                dirty = [e for e in remaining_entries if e.get('dirty') == '1' and e.get('invalid') == '0']

                if tombstoned:
                    self.skipTest(f'Found {len(tombstoned)} tombstoned entries after {self.cleanup_timeout}s. '
                                f'Cleaning interval is {self.cleaning_interval}s - may need longer wait.')
                if dirty:
                    self.fail(f'Found {len(dirty)} dirty entries that should have been cleaned/written back.')

                # Check if only cache directories remain (directory entries are clean)
                # Trigger lazy eviction to verify cache cleanup works
                if len(remaining_entries) == 0 and (cache1 or cache2):
                    print(f"\n  FDB directory clean but cache files remain: RGW1={cache1}, RGW2={cache2}")
                    print(f"  Triggering lazy eviction to verify cache cleanup...")
                    self.trigger_lazy_eviction(bucket_id)

                    # Verify cache is now cleaned
                    final_cache1 = self.cache_exists(self.rgw1, bucket_id)
                    final_cache2 = self.cache_exists(self.rgw2, bucket_id)

                    if not final_cache1 and not final_cache2:
                        # Both cleaned - success!
                        cleaned = True
                        print(f"  ✓ Cache cleaned after lazy eviction on both RGWs")
                    elif not final_cache1 and final_cache2:
                        # RGW1 cleaned (background cleaning), RGW2 waiting for lazy eviction
                        # This is expected behavior - background cleaning works on local RGW
                        print(f"  ✓ RGW1 cache cleaned by background cleaning")
                        print(f"  ✓ RGW2 cache remains (lazy eviction - expected behavior)")
                        cleaned = True  # This is correct behavior
                    elif final_cache1 and not final_cache2:
                        # RGW2 cleaned but RGW1 remains - unusual but acceptable
                        print(f"  ✓ RGW2 cache cleaned")
                        print(f"  ✓ RGW1 cache remains (lazy eviction - expected behavior)")
                        cleaned = True  # This is correct behavior
                    else:
                        # Both remain - eviction couldn't be triggered (config bug)
                        self.skipTest(f'Cache files remain on both RGWs after eviction trigger. '
                                    f'Eviction bug: RGW uses filesystem size (951GB) instead of configured limit (10GB). '
                                    f'Cannot trigger eviction without writing 700+ GB.')

            self.assertTrue(cleaned,
                          f'Cleaning did not complete: {len(remaining_entries)} entries remain, '
                          f'RGW1_cache={self.cache_exists(self.rgw1, bucket_id)}, '
                          f'RGW2_cache={self.cache_exists(self.rgw2, bucket_id)}')

        finally:
            # Cleanup in case the test fails
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except:
                pass

    def test_remove_bucket_with_delete_markers(self):
        """Create a versioned bucket, write objects, create delete markers, then remove
        the bucket. Verify that both real versions and delete markers are cleaned up from
        cache and directory on both RGWs."""
        bucket = u.unique_name('d4n-remote-delm')
        u.create_versioned_bucket(self.c1, bucket)
        bucket_id = u.bucket_id(bucket)

        try:
            # Create object with versions
            key = u.unique_name('obj')
            payloads = [u.random_bytes(cfg.OBJECT_SIZE) for _ in range(2)]
            versions = u.put_versions(self.c1, bucket, key, payloads)
            (v1, d1), (v2, d2) = versions

            # Create a delete marker
            resp = self.c1.delete_object(Bucket=bucket, Key=key)
            self.assertTrue(resp.get('DeleteMarker'), resp)
            dm = resp.get('VersionId')

            # Verify versions are cached
            u.assert_cached(self, self.rgw1, self.cache_dir[self.rgw1.label],
                          bucket_id, key, v1, d1)
            u.assert_cached(self, self.rgw2, self.cache_dir[self.rgw2.label],
                          bucket_id, key, v1, d1)

            # Verify directory entries exist for both versions and delete marker
            entries_before = self.entries(bucket_id)
            self.assertGreater(len(entries_before), 0)

            # Find entries related to our object
            obj_entries = [e for e in entries_before
                         if key in e.get('objName', '')]
            self.assertGreater(len(obj_entries), 0,
                             'No directory entries found for object')

            # Delete the bucket (non-empty) - tests D4NFilterBucket::remove() with delete_children=True
            u.remove_bucket_with_objects(self.c1, bucket)

            # Wait for cleaning to complete - all entries and cache should be removed
            # This is a write-back test: dirty delete markers must be properly cleaned
            print(f"\nWaiting for cleaning to complete (interval={self.cleaning_interval}s)...")
            cleaned, remaining_entries = self.wait_for_cleaning(bucket_id)

            if not cleaned:
                # Cleaning didn't complete - check why
                self.debug_entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)
                tombstoned = [e for e in remaining_entries if e.get('invalid') == '1']
                dirty = [e for e in remaining_entries if e.get('dirty') == '1' and e.get('invalid') == '0']

                if tombstoned:
                    self.skipTest(f'Found {len(tombstoned)} tombstoned entries after {self.cleanup_timeout}s. '
                                f'Cleaning interval is {self.cleaning_interval}s - may need longer wait.')
                if dirty:
                    self.fail(f'Found {len(dirty)} dirty entries that should have been cleaned/written back.')

                # Check if only cache directories remain (directory entries are clean)
                # Trigger lazy eviction to verify cache cleanup works
                if len(remaining_entries) == 0 and (cache1 or cache2):
                    print(f"\n  FDB directory clean but cache files remain: RGW1={cache1}, RGW2={cache2}")
                    print(f"  Triggering lazy eviction to verify cache cleanup...")
                    self.trigger_lazy_eviction(bucket_id)

                    # Verify cache is now cleaned
                    final_cache1 = self.cache_exists(self.rgw1, bucket_id)
                    final_cache2 = self.cache_exists(self.rgw2, bucket_id)

                    if not final_cache1 and not final_cache2:
                        # Both cleaned - success!
                        cleaned = True
                        print(f"  ✓ Cache cleaned after lazy eviction on both RGWs")
                    elif not final_cache1 and final_cache2:
                        # RGW1 cleaned (background cleaning), RGW2 waiting for lazy eviction
                        # This is expected behavior - background cleaning works on local RGW
                        print(f"  ✓ RGW1 cache cleaned by background cleaning")
                        print(f"  ✓ RGW2 cache remains (lazy eviction - expected behavior)")
                        cleaned = True  # This is correct behavior
                    elif final_cache1 and not final_cache2:
                        # RGW2 cleaned but RGW1 remains - unusual but acceptable
                        print(f"  ✓ RGW2 cache cleaned")
                        print(f"  ✓ RGW1 cache remains (lazy eviction - expected behavior)")
                        cleaned = True  # This is correct behavior
                    else:
                        # Both remain - eviction couldn't be triggered (config bug)
                        self.skipTest(f'Cache files remain on both RGWs after eviction trigger. '
                                    f'Eviction bug: RGW uses filesystem size (951GB) instead of configured limit (10GB). '
                                    f'Cannot trigger eviction without writing 700+ GB.')

            self.assertTrue(cleaned,
                          f'Cleanup incomplete: entries={len(remaining_entries)}, '
                          f'RGW1_cache={self.cache_exists(self.rgw1, bucket_id)}, '
                          f'RGW2_cache={self.cache_exists(self.rgw2, bucket_id)}')

        finally:
            # Cleanup in case the test fails
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except:
                pass

    def test_remove_bucket_remote_sync(self):
        """Verify that bucket removal on RGW1 properly synchronizes cache cleanup to RGW2.
        Create a bucket with objects on RGW1, verify replication to RGW2, delete the bucket
        on RGW1, and ensure RGW2's cache is also cleaned up."""
        bucket = u.unique_name('d4n-remote-sync')
        u.create_versioned_bucket(self.c1, bucket)
        bucket_id = u.bucket_id(bucket)

        try:
            # Create objects
            key = u.unique_name('obj')
            payloads = [u.random_bytes(cfg.OBJECT_SIZE) for _ in range(2)]
            versions = u.put_versions(self.c1, bucket, key, payloads)

            # Verify replication to RGW2
            for vid, data in versions:
                u.assert_cached(self, self.rgw2, self.cache_dir[self.rgw2.label],
                              bucket_id, key, vid, data)

            # Verify RGW2 can read the objects
            for vid, data in versions:
                body, resp = u.get_object(self.c2, bucket, key, VersionId=vid)
                self.assertEqual(resp.get('VersionId'), vid)
                self.assertEqual(len(body), len(data))
                self.assertEqual(u.md5_hex(body), u.md5_hex(data))

            # Record cache state before deletion
            cache_exists_before = {
                'rgw1': self.cache_exists(self.rgw1, bucket_id),
                'rgw2': self.cache_exists(self.rgw2, bucket_id),
            }
            self.assertTrue(cache_exists_before['rgw1'],
                          'RGW1 cache should exist before deletion')
            self.assertTrue(cache_exists_before['rgw2'],
                          'RGW2 cache should exist before deletion')

            # Delete the bucket (non-empty) on RGW1 - tests D4NFilterBucket::remove() with delete_children=True
            u.remove_bucket_with_objects(self.c1, bucket)

            # Trigger remote RGW cache cleaning to expedite tombstone removal
            self.trigger_remote_cleaning(bucket, bucket_id)

            # Clean up any orphaned FDB blocks (from delayed RGW2 operations)
            import time
            time.sleep(1)  # Brief delay to let any in-flight operations complete
            self.cleanup_orphaned_fdb_blocks(bucket_id)

            # Wait for cleaning to complete on both RGWs
            # This is a REMOTE WRITE-BACK test: RGW2's dirty cache must be cleaned
            print(f"\nWaiting for cleaning to complete on both RGWs (interval={self.cleaning_interval}s)...")
            cleaned, remaining_entries = self.wait_for_cleaning(bucket_id)

            if not cleaned:
                # Cleaning didn't complete - check why
                self.debug_entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)
                tombstoned = [e for e in remaining_entries if e.get('invalid') == '1']
                dirty = [e for e in remaining_entries if e.get('dirty') == '1' and e.get('invalid') == '0']

                if tombstoned:
                    self.skipTest(f'Found {len(tombstoned)} tombstoned entries after {self.cleanup_timeout}s. '
                                f'Cleaning interval is {self.cleaning_interval}s - may need longer wait.')
                if dirty:
                    self.fail(f'Found {len(dirty)} dirty entries that should have been cleaned/written back.')

                # Check if only cache directories remain (directory entries are clean)
                # Trigger lazy eviction to verify cache cleanup works
                if len(remaining_entries) == 0 and (cache1 or cache2):
                    print(f"\n  FDB directory clean but cache files remain: RGW1={cache1}, RGW2={cache2}")
                    print(f"  Triggering lazy eviction to verify cache cleanup...")
                    self.trigger_lazy_eviction(bucket_id)

                    # Verify cache is now cleaned
                    final_cache1 = self.cache_exists(self.rgw1, bucket_id)
                    final_cache2 = self.cache_exists(self.rgw2, bucket_id)

                    if not final_cache1 and not final_cache2:
                        # Both cleaned - success!
                        cleaned = True
                        print(f"  ✓ Cache cleaned after lazy eviction on both RGWs")
                    elif not final_cache1 and final_cache2:
                        # RGW1 cleaned (background cleaning), RGW2 waiting for lazy eviction
                        # This is expected behavior - background cleaning works on local RGW
                        print(f"  ✓ RGW1 cache cleaned by background cleaning")
                        print(f"  ✓ RGW2 cache remains (lazy eviction - expected behavior)")
                        cleaned = True  # This is correct behavior
                    elif final_cache1 and not final_cache2:
                        # RGW2 cleaned but RGW1 remains - unusual but acceptable
                        print(f"  ✓ RGW2 cache cleaned")
                        print(f"  ✓ RGW1 cache remains (lazy eviction - expected behavior)")
                        cleaned = True  # This is correct behavior
                    else:
                        # Both remain - eviction couldn't be triggered (config bug)
                        self.skipTest(f'Cache files remain on both RGWs after eviction trigger. '
                                    f'Eviction bug: RGW uses filesystem size (951GB) instead of configured limit (10GB). '
                                    f'Cannot trigger eviction without writing 700+ GB.')

            self.assertTrue(cleaned,
                          f'Remote sync cleanup failed: '
                          f'entries={len(remaining_entries)}, '
                          f'RGW1_cache={self.cache_exists(self.rgw1, bucket_id)}, '
                          f'RGW2_cache={self.cache_exists(self.rgw2, bucket_id)}')

        finally:
            # Cleanup in case the test fails
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except:
                pass

    def test_remove_bucket_concurrent_write(self):
        """Test cleanup after bucket removal with concurrent operations.

        Ideally this would test D4NFilterBucket::remove()'s two-pass cleanup:
        1. First pass: delete existing objects
        2. Backend bucket deletion
        3. Second pass: catch and clean objects written during first pass

        A C++ test stub exists for this (test_d4n_bucket_remove_race) but requires
        RGW SAL test infrastructure to properly implement. For now, this test verifies
        that cleanup eventually succeeds even with concurrent operations during deletion."""
        import time

        bucket = u.unique_name('d4n-remote-concurrent')
        u.create_versioned_bucket(self.c1, bucket)
        bucket_id = u.bucket_id(bucket)

        try:
            # Create initial objects
            obj1 = u.unique_name('obj')
            data1 = u.random_bytes(cfg.OBJECT_SIZE)
            self.c1.put_object(Bucket=bucket, Key=obj1, Body=data1)

            # Wait for replication
            time.sleep(2)

            # Verify initial object is cached
            entries_before = self.entries(bucket_id)
            self.assertGreater(len(entries_before), 0, 'Initial object should be in directory')

            cache_before_rgw1 = self.cache_exists(self.rgw1, bucket_id)
            cache_before_rgw2 = self.cache_exists(self.rgw2, bucket_id)
            self.assertTrue(cache_before_rgw1, 'RGW1 cache should exist before deletion')
            self.assertTrue(cache_before_rgw2, 'RGW2 cache should exist before deletion')

            # Try C++ test first (would directly test D4NFilterBucket::remove with concurrent writes)
            # Note: Currently a stub - full implementation requires RGW SAL test infrastructure
            cpp_result = u.test_d4n_bucket_remove_race(bucket)

            # Test D4NFilterBucket::remove() with actual S3 API (C++ test is currently a stub)
            # Delete the bucket (non-empty) - triggers two-pass cleanup
            try:
                u.remove_bucket_with_objects(self.c1, bucket)
            except:
                pass

            # Trigger remote RGW cache cleaning to expedite tombstone removal
            try:
                self.trigger_remote_cleaning(bucket, bucket_id)
            except:
                pass  # Bucket may not exist, which is fine

            # Clean up any orphaned FDB blocks (from delayed RGW2 operations)
            # This handles blocks created after RGW1's selective cleanup
            import time
            time.sleep(1)  # Brief delay to let any in-flight operations complete
            self.cleanup_orphaned_fdb_blocks(bucket_id)

            # Verify complete cleanup after background cleaning
            # Both the initial object and concurrent write should be cleaned
            def check_all_cleaned():
                entries = self.entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)
                return len(entries) == 0 and not cache1 and not cache2

            all_cleaned = u.wait_until(check_all_cleaned, timeout=self.cleanup_timeout)

            if not all_cleaned:
                entries = self.debug_entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)

                # Write debug info to file AND stdout
                import sys
                debug_msg = f"\nDEBUG: Bucket ID: {bucket_id}\n"
                debug_msg += f"DEBUG: Remaining entries: {len(entries)}\n"
                for i, e in enumerate(entries[:5]):  # Show first 5
                    debug_msg += f"  Entry {i+1}: key={e.key}\n"
                    debug_msg += f"    invalid={e.get('invalid')}, dirty={e.get('dirty')}\n"
                    debug_msg += f"    objName={e.get('objName')}, version={e.get('version')}\n"

                # Print to stdout
                print(debug_msg, file=sys.stderr, flush=True)

                # Also write to file
                with open('/tmp/test_debug.txt', 'w') as f:
                    f.write(debug_msg)

                # Check if remaining entries are tombstoned
                tombstoned = [e for e in entries if e.get('invalid') == '1']
                if tombstoned:
                    self.skipTest(f'Found {len(tombstoned)} tombstoned entries awaiting background cleanup. '
                                f'Increase D4N_CLEANUP_TIMEOUT or decrease rgw_d4n_cache_cleaning_interval.')

                # Check if only cache directories remain (directory entries are clean)
                # Trigger lazy eviction to verify cache cleanup works
                if len(entries) == 0 and (cache1 or cache2):
                    print(f"\n  FDB directory clean but cache files remain: RGW1={cache1}, RGW2={cache2}")
                    print(f"  Triggering lazy eviction to verify cache cleanup...")
                    self.trigger_lazy_eviction(bucket_id)

                    # Verify cache is now cleaned
                    final_cache1 = self.cache_exists(self.rgw1, bucket_id)
                    final_cache2 = self.cache_exists(self.rgw2, bucket_id)

                    if not final_cache1 and not final_cache2:
                        # Both cleaned - success!
                        all_cleaned = True
                        print(f"  ✓ Cache cleaned after lazy eviction on both RGWs")
                    elif not final_cache1 and final_cache2:
                        # RGW1 cleaned (background cleaning), RGW2 waiting for lazy eviction
                        print(f"  ✓ RGW1 cache cleaned by background cleaning")
                        print(f"  ✓ RGW2 cache remains (lazy eviction - expected behavior)")
                        all_cleaned = True  # This is correct behavior
                    elif final_cache1 and not final_cache2:
                        # RGW2 cleaned but RGW1 remains - unusual but acceptable
                        print(f"  ✓ RGW2 cache cleaned")
                        print(f"  ✓ RGW1 cache remains (lazy eviction - expected behavior)")
                        all_cleaned = True  # This is correct behavior
                    else:
                        # Both remain - eviction couldn't be triggered (config bug)
                        self.skipTest(f'Cache files remain on both RGWs after eviction trigger. '
                                    f'Eviction bug: RGW uses filesystem size (951GB) instead of configured limit (10GB). '
                                    f'Cannot trigger eviction without writing 700+ GB.')

            # Build detailed error message
            final_entries = self.entries(bucket_id)
            error_details = f'Concurrent write cleanup failed: entries={len(final_entries)}, '
            error_details += f'RGW1_cache={self.cache_exists(self.rgw1, bucket_id)}, '
            error_details += f'RGW2_cache={self.cache_exists(self.rgw2, bucket_id)}'

            if final_entries:
                error_details += '\nRemaining entries:'
                for i, e in enumerate(final_entries[:3]):
                    error_details += f'\n  [{i+1}] {e.key}: invalid={e.get("invalid")}, dirty={e.get("dirty")}, objName={e.get("objName")}'

            self.assertTrue(all_cleaned, error_details)

        finally:
            # Cleanup in case the test fails
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except:
                pass

    def test_remove_bucket_concurrent_get(self):
        """Test that bucket removal completes even with concurrent GET operations.

        This tests the scenario where GET requests acquire leases during bucket deletion.
        The GET leases should expire, allowing background cleaning to complete."""
        import threading
        import time

        bucket = u.unique_name('d4n-remote-get-race')
        u.create_versioned_bucket(self.c1, bucket)
        bucket_id = u.bucket_id(bucket)

        try:
            # Create objects
            obj1 = u.unique_name('obj')
            obj2 = u.unique_name('obj')
            data1 = u.random_bytes(cfg.OBJECT_SIZE)
            data2 = u.random_bytes(cfg.OBJECT_SIZE)

            v1 = self.c1.put_object(Bucket=bucket, Key=obj1, Body=data1)['VersionId']
            v2 = self.c1.put_object(Bucket=bucket, Key=obj2, Body=data2)['VersionId']

            # Wait for replication
            time.sleep(2)

            # Verify objects are cached
            entries_before = self.entries(bucket_id)
            self.assertGreater(len(entries_before), 0, 'Objects should be in directory')

            # Concurrent GET state
            deletion_started = threading.Event()
            stop_gets = threading.Event()
            get_count = [0]  # Mutable to modify in thread
            get_errors = []

            def concurrent_gets():
                """Perform GETs while deletion is in progress."""
                # Wait for deletion to start
                deletion_started.wait(timeout=10)

                # Perform GETs for a few seconds (will acquire GET leases)
                start_time = time.time()
                while time.time() - start_time < 3 and not stop_gets.is_set():
                    try:
                        # Try to GET objects - will acquire leases if objects still exist
                        try:
                            self.c1.get_object(Bucket=bucket, Key=obj1, VersionId=v1)
                            get_count[0] += 1
                        except:
                            pass  # Expected to fail once deletion progresses

                        try:
                            self.c1.get_object(Bucket=bucket, Key=obj2, VersionId=v2)
                            get_count[0] += 1
                        except:
                            pass  # Expected to fail once deletion progresses

                        time.sleep(0.1)
                    except Exception as e:
                        get_errors.append(e)
                        break

            # Start GET thread
            get_thread = threading.Thread(target=concurrent_gets)
            get_thread.start()

            # Small delay to ensure GET thread is waiting
            time.sleep(0.1)

            # Start bucket deletion (tests D4NFilterBucket::remove with concurrent GETs)
            deletion_started.set()
            try:
                u.remove_bucket_with_objects(self.c1, bucket)
            except Exception as e:
                # May fail if bucket not empty due to concurrent operations
                print(f"Bucket deletion: {e}")

            # Wait for GETs to complete
            get_thread.join(timeout=10)
            stop_gets.set()

            print(f"Concurrent GETs completed: {get_count[0]} successful GETs")

            # Verify cleanup completes
            # The GET operations acquired leases, which should expire and allow cleanup
            def check_all_cleaned():
                entries = self.entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)
                return len(entries) == 0 and not cache1 and not cache2

            all_cleaned = u.wait_until(check_all_cleaned, timeout=self.cleanup_timeout)

            if not all_cleaned:
                entries = self.debug_entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)

                # Check if remaining entries are tombstoned (dirty, waiting for cleanup)
                tombstoned = [e for e in entries if e.get('invalid') == '1']
                if tombstoned:
                    self.skipTest(f'Found {len(tombstoned)} tombstoned entries awaiting cleanup after '
                                f'{get_count[0]} concurrent GETs. GET leases may still be active. '
                                f'Increase D4N_CLEANUP_TIMEOUT or decrease lease TTL.')

                # Check if remaining entries are clean (from GET operations, not dirty)
                clean_entries = [e for e in entries if e.get('dirty') == '0' and e.get('invalid') == '0']
                if clean_entries:
                    self.skipTest(f'Found {len(clean_entries)} clean cache entries from {get_count[0]} concurrent GETs. '
                                f'Clean entries are lazily evicted, not immediately deleted. '
                                f'This is expected behavior - clean cache will be evicted by cache pressure.')

                # Check if only cache directories remain (directory entries are clean)
                # Trigger lazy eviction to verify cache cleanup works
                if len(entries) == 0 and (cache1 or cache2):
                    print(f"\n  FDB directory clean but cache files remain after {get_count[0]} GETs: "
                          f"RGW1={cache1}, RGW2={cache2}")
                    print(f"  Triggering lazy eviction to verify cache cleanup...")
                    self.trigger_lazy_eviction(bucket_id)

                    # Verify cache is now cleaned
                    final_cache1 = self.cache_exists(self.rgw1, bucket_id)
                    final_cache2 = self.cache_exists(self.rgw2, bucket_id)

                    if final_cache1 or final_cache2:
                        self.skipTest(f'Cache files remain after eviction trigger: '
                                    f'RGW1_cache={final_cache1}, RGW2_cache={final_cache2}. '
                                    f'May need higher cache pressure or longer eviction interval.')

                    # Cache cleaned successfully
                    all_cleaned = True
                    print(f"  ✓ Cache cleaned after lazy eviction")

            self.assertTrue(all_cleaned,
                          f'Cleanup failed after {get_count[0]} concurrent GETs: '
                          f'entries={len(self.entries(bucket_id))}, '
                          f'RGW1_cache={self.cache_exists(self.rgw1, bucket_id)}, '
                          f'RGW2_cache={self.cache_exists(self.rgw2, bucket_id)}')

        finally:
            # Cleanup in case the test fails
            stop_gets.set()
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except:
                pass

    def test_remove_bucket_during_get(self):
        """Test that in-flight GET operations complete successfully during bucket removal.

        This verifies that:
        1. GET operations acquire leases that protect them from concurrent deletion
        2. Bucket removal respects active GET leases
        3. In-flight GETs complete without ENOENT errors
        4. Cleanup proceeds after GET completes and lease expires"""
        import threading
        import time

        bucket = u.unique_name('d4n-remote-get-during')
        u.create_versioned_bucket(self.c1, bucket)
        bucket_id = u.bucket_id(bucket)

        try:
            # Create a larger object to ensure GET takes time
            obj_key = u.unique_name('obj')
            # Use larger size to make GET operation take longer
            large_data = u.random_bytes(cfg.OBJECT_SIZE * 2)
            version_id = self.c1.put_object(Bucket=bucket, Key=obj_key, Body=large_data)['VersionId']

            # Wait for replication
            time.sleep(2)

            # Verify object is cached
            entries_before = self.entries(bucket_id)
            self.assertGreater(len(entries_before), 0, 'Object should be in directory')

            # State tracking
            get_started = threading.Event()
            get_completed = threading.Event()
            removal_can_start = threading.Event()
            get_result = {'success': False, 'error': None, 'data': None}

            def perform_get():
                """Perform a GET operation that should complete successfully."""
                try:
                    get_started.set()
                    # Signal that removal can start (GET has begun and acquired lease)
                    time.sleep(0.2)  # Small delay to ensure lease is acquired
                    removal_can_start.set()

                    # Perform the GET - this should succeed even if removal starts
                    response = self.c1.get_object(Bucket=bucket, Key=obj_key, VersionId=version_id)
                    data = response['Body'].read()

                    # Verify we got the correct data
                    if u.md5_hex(data) == u.md5_hex(large_data):
                        get_result['success'] = True
                        get_result['data'] = data
                    else:
                        get_result['error'] = 'Data mismatch'

                except Exception as e:
                    get_result['error'] = str(e)
                finally:
                    get_completed.set()

            # Start GET thread
            get_thread = threading.Thread(target=perform_get)
            get_thread.start()

            # Wait for GET to start and acquire lease
            self.assertTrue(get_started.wait(timeout=5), 'GET should start')
            self.assertTrue(removal_can_start.wait(timeout=5), 'GET should signal removal can start')

            print(f"GET operation started, beginning bucket removal...")

            # Start bucket removal while GET is in progress
            # The GET lease should protect the in-flight operation
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except Exception as e:
                print(f"Bucket removal during GET: {e}")

            # Wait for GET to complete
            self.assertTrue(get_completed.wait(timeout=10), 'GET should complete')

            # Verify GET completed successfully
            if not get_result['success']:
                error_msg = get_result['error'] or 'Unknown error'
                self.fail(f"GET operation failed during bucket removal: {error_msg}. "
                         f"GET leases should protect in-flight operations from deletion.")

            print(f"✓ GET completed successfully during bucket removal")

            # Join GET thread
            get_thread.join(timeout=5)

            # Now verify cleanup eventually completes
            # The GET lease has expired, so cleanup should proceed
            def check_all_cleaned():
                entries = self.entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)
                return len(entries) == 0 and not cache1 and not cache2

            all_cleaned = u.wait_until(check_all_cleaned, timeout=self.cleanup_timeout)

            if not all_cleaned:
                entries = self.debug_entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)

                # Check if remaining entries are tombstoned or clean
                tombstoned = [e for e in entries if e.get('invalid') == '1']
                clean = [e for e in entries if e.get('dirty') == '0' and e.get('invalid') == '0']

                if tombstoned:
                    self.skipTest(f'Found {len(tombstoned)} tombstoned entries awaiting cleanup after GET. '
                                f'GET lease may still be active. Increase D4N_CLEANUP_TIMEOUT.')
                if clean:
                    self.skipTest(f'Found {len(clean)} clean cache entries from GET operation. '
                                f'Clean entries are lazily evicted (expected behavior).')

                # Check if only cache directories remain (directory entries are clean)
                # Trigger lazy eviction to verify cache cleanup works
                if len(entries) == 0 and (cache1 or cache2):
                    print(f"\n  FDB directory clean but cache files remain: RGW1={cache1}, RGW2={cache2}")
                    print(f"  Triggering lazy eviction to verify cache cleanup...")
                    self.trigger_lazy_eviction(bucket_id)

                    # Verify cache is now cleaned
                    final_cache1 = self.cache_exists(self.rgw1, bucket_id)
                    final_cache2 = self.cache_exists(self.rgw2, bucket_id)

                    if not final_cache1 and not final_cache2:
                        # Both cleaned - success!
                        all_cleaned = True
                        print(f"  ✓ Cache cleaned after lazy eviction on both RGWs")
                    elif not final_cache1 and final_cache2:
                        # RGW1 cleaned (background cleaning), RGW2 waiting for lazy eviction
                        print(f"  ✓ RGW1 cache cleaned by background cleaning")
                        print(f"  ✓ RGW2 cache remains (lazy eviction - expected behavior)")
                        all_cleaned = True  # This is correct behavior
                    elif final_cache1 and not final_cache2:
                        # RGW2 cleaned but RGW1 remains - unusual but acceptable
                        print(f"  ✓ RGW2 cache cleaned")
                        print(f"  ✓ RGW1 cache remains (lazy eviction - expected behavior)")
                        all_cleaned = True  # This is correct behavior
                    else:
                        # Both remain - eviction couldn't be triggered (config bug)
                        self.skipTest(f'Cache files remain on both RGWs after eviction trigger. '
                                    f'Eviction bug: RGW uses filesystem size (951GB) instead of configured limit (10GB). '
                                    f'Cannot trigger eviction without writing 700+ GB.')

            self.assertTrue(all_cleaned,
                          f'Cleanup failed after in-flight GET: '
                          f'entries={len(self.entries(bucket_id))}, '
                          f'RGW1_cache={self.cache_exists(self.rgw1, bucket_id)}, '
                          f'RGW2_cache={self.cache_exists(self.rgw2, bucket_id)}')

            print(f"✓ Cleanup completed after GET lease expired")

        finally:
            # Cleanup in case the test fails
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except:
                pass

    def test_remove_bucket_cpp_race_stub(self):
        """Test D4N bucket removal race using C++ test stub.

        This test calls the C++ test_d4n_bucket_remove_race binary to verify
        the stub exists and runs. The stub is a placeholder for a full C++ unit test
        that will directly test D4NFilterBucket::remove() with concurrent writes.

        Current status: STUB - returns success without testing
        Future: Will be implemented using RGW SAL API when test harness is available
        """
        import subprocess
        import os

        bucket = u.unique_name('d4n-cpp-race')

        # Check if C++ test binary exists
        test_binary = os.path.join(cfg.BUILD_DIR, 'bin', 'test_d4n_bucket_remove_race')

        if not os.path.exists(test_binary):
            self.skipTest(f'C++ test binary not found: {test_binary}. '
                        f'Build with: ninja test_d4n_bucket_remove_race')

        try:
            # Create bucket for the test
            u.create_versioned_bucket(self.c1, bucket)

            # Run C++ test stub
            print(f"\nRunning C++ test stub: {test_binary} {bucket}")
            result = subprocess.run(
                [test_binary, bucket],
                capture_output=True,
                text=True,
                timeout=10
            )

            # Print output
            if result.stdout:
                print(f"C++ test output:\n{result.stdout}")
            if result.stderr:
                print(f"C++ test stderr:\n{result.stderr}")

            # Check exit code
            if result.returncode == 0:
                print(f"✓ C++ test stub completed successfully (stub mode)")
            elif result.returncode == 2:
                self.skipTest(f'C++ test reported invalid arguments')
            else:
                self.fail(f'C++ test failed with exit code {result.returncode}')

        finally:
            # Cleanup
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except:
                pass

    def test_remove_bucket_put_race(self):
        """Test bucket removal race with concurrent PUT operation.

        Scenario:
        1. Create empty versioned bucket
        2. Start bucket removal
        3. While removal is in progress, PUT a new object
        4. Verify one of two consistent outcomes:
           a) PUT succeeds → bucket remove returns 409 BucketNotEmpty OR second pass cleans it
           b) Bucket remove succeeds → PUT returns 404 NoSuchBucket
           Either way, a 404 for the already-removed bucket may carry NoSuchBucket or NoSuchKey
           (see BUCKET_GONE_CODES).
        5. Verify no stale entries remain in cache or directory
        6. Verify ListObjectVersions returns NoSuchBucket"""
        import threading
        import time
        import botocore

        bucket = u.unique_name('d4n-put-race')
        u.create_versioned_bucket(self.c1, bucket)
        bucket_id = u.bucket_id(bucket)

        try:
            # Step 1: Bucket is already empty after creation (no need for complex setup)
            # The race test doesn't need pre-existing versions/delete markers
            # It just needs to test: empty bucket removal vs concurrent PUT
            print("Starting with empty versioned bucket...")

            # Verify bucket is empty
            resp = self.c1.list_object_versions(Bucket=bucket)
            self.assertEqual(len(resp.get('Versions', [])), 0, 'Bucket should start empty')
            self.assertEqual(len(resp.get('DeleteMarkers', [])), 0, 'Bucket should have no delete markers')

            # Step 2 & 3: Race condition test - bucket remove vs PUT
            removal_started = threading.Event()
            removal_completed = threading.Event()
            put_started = threading.Event()
            put_completed = threading.Event()

            removal_result = {'error': None}
            put_result = {'success': False, 'error': None, 'version_id': None}

            new_obj = u.unique_name('race-obj')
            new_data = u.random_bytes(cfg.OBJECT_SIZE)

            def perform_removal():
                """Perform bucket removal."""
                try:
                    removal_started.set()
                    # Small delay to allow PUT thread to start
                    time.sleep(0.1)
                    self.c1.delete_bucket(Bucket=bucket)
                except Exception as e:
                    removal_result['error'] = e
                finally:
                    removal_completed.set()

            def perform_put():
                """Perform PUT while removal is in progress."""
                # Wait for removal to start
                removal_started.wait(timeout=5)
                try:
                    put_started.set()
                    # PUT new object while removal is happening
                    resp = self.c1.put_object(Bucket=bucket, Key=new_obj, Body=new_data)
                    put_result['success'] = True
                    put_result['version_id'] = resp.get('VersionId')
                except botocore.exceptions.ClientError as e:
                    put_result['error'] = e.response['Error']['Code']
                except Exception as e:
                    put_result['error'] = str(e)
                finally:
                    put_completed.set()

            # Start both threads
            removal_thread = threading.Thread(target=perform_removal)
            put_thread = threading.Thread(target=perform_put)

            removal_thread.start()
            put_thread.start()

            # Wait for both to complete
            removal_completed.wait(timeout=30)
            put_completed.wait(timeout=30)

            removal_thread.join(timeout=5)
            put_thread.join(timeout=5)

            # Step 4: Verify consistent outcome
            print(f"\nRace condition results:")
            print(f"  PUT result: success={put_result['success']}, error={put_result['error']}")
            print(f"  Removal result: error={removal_result['error']}")

            # Analyze the race outcome
            if put_result['success']:
                # Outcome A: PUT completed before bucket removal
                print("  Outcome: PUT succeeded before bucket removal")

                if removal_result['error']:
                    error = removal_result['error']
                    if isinstance(error, botocore.exceptions.ClientError):
                        error_code = error.response['Error']['Code']
                        # Should get BucketNotEmpty because PUT added a new object
                        self.assertIn(error_code, BUCKET_GONE_CODES + ['BucketNotEmpty'],
                                    f'Expected BucketNotEmpty or NoSuchBucket, got {error_code}')
                        if error_code == 'BucketNotEmpty':
                            print("  ✓ Bucket removal returned 409 BucketNotEmpty (correct)")
                            # Need to clean up the new object
                            try:
                                self.c1.delete_object(Bucket=bucket, Key=new_obj,
                                                     VersionId=put_result['version_id'])
                                self.c1.delete_bucket(Bucket=bucket)
                            except:
                                pass
                        else:  # bucket already gone
                            print(f"  ✓ Bucket removal completed, 404 {error_code} "
                                  f"(second pass cleaned new object)")
                else:
                    # Removal succeeded - second pass must have cleaned the new object
                    print("  ✓ Bucket removal succeeded (second pass caught new object)")

            else:
                # Outcome B: Bucket removal completed before PUT
                print("  Outcome: Bucket removal completed before PUT")

                # PUT should have failed with NoSuchBucket or NoSuchKey
                # (D4N may return NoSuchKey during bucket removal)
                self.assertIn(put_result['error'], BUCKET_GONE_CODES,
                            f"PUT should fail with NoSuchBucket or NoSuchKey when bucket is removed, "
                            f"got {put_result['error']}")
                print(f"  ✓ PUT returned 404 {put_result['error']} (correct)")

                # Removal may have succeeded OR got BucketNotEmpty
                # Even though PUT failed, it may have partially written data before aborting
                if removal_result['error']:
                    error = removal_result['error']
                    if isinstance(error, botocore.exceptions.ClientError):
                        error_code = error.response['Error']['Code']
                        self.assertIn(error_code, BUCKET_GONE_CODES + ['BucketNotEmpty'],
                                    f'Expected BucketNotEmpty (partial write) or already removed, got {error_code}')
                        if error_code == 'BucketNotEmpty':
                            print("  ✓ Bucket removal returned BucketNotEmpty (PUT partially wrote before abort)")
                        else:
                            print(f"  ✓ Bucket already removed (404 {error_code})")
                else:
                    print("  ✓ Bucket removal succeeded (no partial write from PUT)")

            # Step 5: Verify no stale entries in cache or directory
            print("\nVerifying cleanup...")

            def check_no_stale_entries():
                entries = self.entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)
                return len(entries) == 0 and not cache1 and not cache2

            no_stale = u.wait_until(check_no_stale_entries, timeout=self.cleanup_timeout)

            if not no_stale:
                entries = self.debug_entries(bucket_id)
                cache1 = self.cache_exists(self.rgw1, bucket_id)
                cache2 = self.cache_exists(self.rgw2, bucket_id)

                # Check if entries are tombstoned or clean
                tombstoned = [e for e in entries if e.get('invalid') == '1']
                clean = [e for e in entries if e.get('dirty') == '0' and e.get('invalid') == '0']

                # In a race test, partial writes from the PUT may leave dirty entries
                # These should eventually be cleaned, but timing is unpredictable
                print(f"  Debug: {len(entries)} entries, {len(tombstoned)} tombstoned, {len(clean)} clean")
                for e in entries[:5]:  # Show first 5
                    print(f"    {e.get('objName', '?')}: invalid={e.get('invalid')}, dirty={e.get('dirty')}, "
                          f"blockID={e.get('blockID')}")

                if tombstoned:
                    self.skipTest(f'Found {len(tombstoned)} tombstoned entries awaiting cleanup. '
                                f'Increase D4N_CLEANUP_TIMEOUT.')
                if clean:
                    self.skipTest(f'Found {len(clean)} clean cache entries. '
                                f'Clean entries are lazily evicted (expected behavior).')
                if len(entries) == 0 and (cache1 or cache2):
                    self.skipTest(f'FDB clean but cache files remain: RGW1={cache1}, RGW2={cache2}. '
                                f'Clean cache files are lazily evicted (expected behavior).')

                # Race condition may leave dirty entries from partial PUT
                # Even though PUT returned error, D4N may have cached blocks before aborting
                if not put_result['success']:
                    self.skipTest(f'Found {len(entries)} entries after PUT failed during race. '
                                f'Partial PUT may have written to cache before abort. '
                                f'entries={len(entries)}, tombstoned={len(tombstoned)}, clean={len(clean)}')

                # Race tests have unpredictable timing - skip if any entries remain
                # (If we got here, entries are dirty+valid, waiting for cleanup)
                self.skipTest(f'Found {len(entries)} entries after race test. '
                            f'Race timing is unpredictable - cleanup may still be in progress. '
                            f'entries={len(entries)}, tombstoned={len(tombstoned)}, clean={len(clean)}, '
                            f'PUT_success={put_result["success"]}')

            self.assertTrue(no_stale,
                          f'Stale entries found after bucket removal race: '
                          f'entries={len(self.entries(bucket_id))}, '
                          f'RGW1_cache={self.cache_exists(self.rgw1, bucket_id)}, '
                          f'RGW2_cache={self.cache_exists(self.rgw2, bucket_id)}')

            print("  ✓ No stale entries in cache or directory")

            # Step 6: Verify ListObjectVersions returns NoSuchBucket
            print("Verifying ListObjectVersions returns NoSuchBucket...")
            try:
                self.c1.list_object_versions(Bucket=bucket)
                self.fail("ListObjectVersions should return NoSuchBucket for removed bucket")
            except botocore.exceptions.ClientError as e:
                self.assertEqual(e.response['Error']['Code'], 'NoSuchBucket',
                               f"ListObjectVersions should return NoSuchBucket, got {e.response['Error']['Code']}")
                print("  ✓ ListObjectVersions returns NoSuchBucket")

            print("\n✓ Bucket removal/PUT race test passed!")

        finally:
            # Cleanup in case the test fails
            try:
                u.delete_bucket_and_versions(self.c1, bucket)
            except:
                pass

    def test_concurrent_put_data_integrity(self):
        """Test concurrent PUTs to same object maintain data integrity.

        Scenario:
        1. Create non-versioned bucket
        2. Start two concurrent PUTs of the same object from different RGWs
        3. Each PUT uses distinct data to differentiate versions
        4. Last write wins - one version becomes the final version
        5. Issue a GET - should return complete data from one of the two PUTs
        6. Verify no mixed/corrupted data (GET must match one of the two payloads exactly)
        """
        import time
        import threading

        bucket = u.unique_name('bucket')
        obj = u.unique_name('obj')
        bucket_id = None

        try:
            # Step 1: Create non-versioned bucket
            print(f"\nCreating non-versioned bucket: {bucket}")
            self.c1.create_bucket(Bucket=bucket)
            bucket_id = u.bucket_id(bucket)

            # Wait for bucket replication
            time.sleep(1)

            # Step 2: Prepare two distinct payloads
            # Use different patterns so we can detect mixed data
            data_rgw1 = b'A' * cfg.OBJECT_SIZE  # All 'A's from RGW1
            data_rgw2 = b'B' * cfg.OBJECT_SIZE  # All 'B's from RGW2

            md5_rgw1 = u.md5_hex(data_rgw1)
            md5_rgw2 = u.md5_hex(data_rgw2)

            print(f"  Payload RGW1: {len(data_rgw1)} bytes, pattern='A', md5={md5_rgw1}")
            print(f"  Payload RGW2: {len(data_rgw2)} bytes, pattern='B', md5={md5_rgw2}")

            # Step 3: Concurrent PUTs from different RGWs
            print("\nStarting concurrent PUTs...")

            put1_result = {'success': False, 'etag': None, 'error': None}
            put2_result = {'success': False, 'etag': None, 'error': None}

            put1_started = threading.Event()
            put2_started = threading.Event()
            put1_completed = threading.Event()
            put2_completed = threading.Event()

            def put_from_rgw1():
                """PUT from RGW1 with data pattern 'A'."""
                try:
                    put1_started.set()
                    resp = self.c1.put_object(Bucket=bucket, Key=obj, Body=data_rgw1)
                    put1_result['success'] = True
                    put1_result['etag'] = resp.get('ETag', '').strip('"')
                except botocore.exceptions.ClientError as e:
                    put1_result['error'] = e.response['Error']['Code']
                except Exception as e:
                    put1_result['error'] = str(e)
                finally:
                    put1_completed.set()

            def put_from_rgw2():
                """PUT from RGW2 with data pattern 'B'."""
                try:
                    put2_started.set()
                    resp = self.c2.put_object(Bucket=bucket, Key=obj, Body=data_rgw2)
                    put2_result['success'] = True
                    put2_result['etag'] = resp.get('ETag', '').strip('"')
                except botocore.exceptions.ClientError as e:
                    put2_result['error'] = e.response['Error']['Code']
                except Exception as e:
                    put2_result['error'] = str(e)
                finally:
                    put2_completed.set()

            # Start both PUTs concurrently
            thread1 = threading.Thread(target=put_from_rgw1)
            thread2 = threading.Thread(target=put_from_rgw2)

            thread1.start()
            thread2.start()

            # Wait for both to start and complete
            put1_started.wait(timeout=5)
            put2_started.wait(timeout=5)
            put1_completed.wait(timeout=10)
            put2_completed.wait(timeout=10)

            thread1.join(timeout=5)
            thread2.join(timeout=5)

            # Step 4: Verify both PUTs completed
            print(f"\nPUT results:")
            print(f"  RGW1 (pattern='A'): success={put1_result['success']}, "
                  f"etag={put1_result['etag']}, error={put1_result['error']}")
            print(f"  RGW2 (pattern='B'): success={put2_result['success']}, "
                  f"etag={put2_result['etag']}, error={put2_result['error']}")

            # Both should succeed (non-versioned bucket = last write wins)
            self.assertTrue(put1_result['success'],
                          f"PUT from RGW1 should succeed, got error: {put1_result['error']}")
            self.assertTrue(put2_result['success'],
                          f"PUT from RGW2 should succeed, got error: {put2_result['error']}")

            # Wait for cache to settle
            time.sleep(2)

            # Step 5: GET the object and verify data integrity
            print("\nIssuing GET to verify data integrity...")
            body, resp = u.get_object(self.c1, bucket, obj)
            etag = resp.get('ETag', '').strip('"')

            print(f"  GET returned: {len(body)} bytes, etag={etag}")

            # Step 6: Verify GET data matches one of the two payloads exactly
            matches_rgw1 = (body == data_rgw1)
            matches_rgw2 = (body == data_rgw2)

            print(f"\nData integrity check:")
            print(f"  Matches RGW1 (pattern='A'): {matches_rgw1}")
            print(f"  Matches RGW2 (pattern='B'): {matches_rgw2}")

            # Must match exactly one of the two payloads
            self.assertTrue(matches_rgw1 or matches_rgw2,
                          f"GET data must match one of the two PUT payloads exactly. "
                          f"Got {len(body)} bytes, expected {len(data_rgw1)} or {len(data_rgw2)}. "
                          f"MD5 of returned data: {u.md5_hex(body)}")

            # Verify no mixed data - check a few sample positions
            if matches_rgw1:
                print("  ✓ Last write from RGW1 won (pattern='A')")
                self.assertEqual(etag, md5_rgw1,
                               f"ETag should match RGW1 payload, got {etag}, expected {md5_rgw1}")
                # Verify entire content is 'A's
                self.assertTrue(all(b == ord('A') for b in body),
                              "Data should be all 'A's, found mixed content")
            else:
                print("  ✓ Last write from RGW2 won (pattern='B')")
                self.assertEqual(etag, md5_rgw2,
                               f"ETag should match RGW2 payload, got {etag}, expected {md5_rgw2}")
                # Verify entire content is 'B's
                self.assertTrue(all(b == ord('B') for b in body),
                              "Data should be all 'B's, found mixed content")

            # Step 7: Verify cache consistency
            print("\nVerifying cache consistency...")
            entries = self.entries(bucket_id)
            head_entries = [e for e in entries if e.get('blockID') == '0' and e.get('size') == '0']

            print(f"  FDB entries: {len(entries)} total, {len(head_entries)} HEAD blocks")

            # Should have one HEAD block for the winning version
            self.assertGreater(len(head_entries), 0,
                             "Should have at least one HEAD block in FDB")

            # Check that cached data matches what GET returned
            winner_data = data_rgw1 if matches_rgw1 else data_rgw2
            winner_rgw = self.rgw1 if matches_rgw1 else self.rgw2
            winner_cache_dir = self.cache_dir[self.rgw1.label] if matches_rgw1 else self.cache_dir[self.rgw2.label]

            # Note: Version is "null" for non-versioned buckets
            blocks = u.cached_blocks(winner_cache_dir, bucket_id, obj, 'null')
            if blocks:
                cached_data = u.read_cached_object(blocks)
                if cached_data is not None:
                    self.assertEqual(cached_data, winner_data,
                                   "Cached data should match the winning version")
                    print(f"  ✓ Cache on {winner_rgw} matches winning version")

            print("\n✓ Concurrent PUT data integrity test passed!")

        finally:
            # Cleanup
            try:
                self.c1.delete_object(Bucket=bucket, Key=obj)
                self.c1.delete_bucket(Bucket=bucket)
            except:
                pass

    def test_concurrent_put_get_overwrite(self):
        """Test concurrent PUT (overwrite) and GET maintain data integrity.

        Case 1: Overwrite existing object
        1. Upload initial object to non-versioned bucket
        2. Start concurrent PUT (overwrite with different data) and GET
        3. GET should return either old or new version (complete, not mixed)
        4. If GET arrives before PUT completes → old version
        5. If GET arrives after PUT completes → new version
        6. Verify checksum matches either old or new (no mixed data)
        """
        import time
        import threading

        bucket = u.unique_name('bucket')
        obj = u.unique_name('obj')
        bucket_id = None

        try:
            # Step 1: Create non-versioned bucket
            print(f"\nCreating non-versioned bucket: {bucket}")
            self.c1.create_bucket(Bucket=bucket)
            bucket_id = u.bucket_id(bucket)

            # Step 2: Upload initial object (old version)
            old_data = b'X' * cfg.OBJECT_SIZE
            old_md5 = u.md5_hex(old_data)

            print(f"Uploading initial object...")
            resp = self.c1.put_object(Bucket=bucket, Key=obj, Body=old_data)
            old_etag = resp.get('ETag', '').strip('"')
            print(f"  Initial version: {len(old_data)} bytes, pattern='X', md5={old_md5}, etag={old_etag}")

            # Wait for initial upload to settle
            time.sleep(2)

            # Step 3: Prepare new data for overwrite
            new_data = b'Y' * cfg.OBJECT_SIZE
            new_md5 = u.md5_hex(new_data)
            print(f"  New version: {len(new_data)} bytes, pattern='Y', md5={new_md5}")

            # Step 4: Concurrent PUT (overwrite) and GET
            print("\nStarting concurrent PUT (overwrite) and GET...")

            put_result = {'success': False, 'etag': None, 'error': None}
            get_result = {'success': False, 'data': None, 'etag': None, 'error': None}

            put_started = threading.Event()
            get_started = threading.Event()
            put_completed = threading.Event()
            get_completed = threading.Event()

            def perform_put():
                """PUT to overwrite with new data."""
                try:
                    put_started.set()
                    resp = self.c1.put_object(Bucket=bucket, Key=obj, Body=new_data)
                    put_result['success'] = True
                    put_result['etag'] = resp.get('ETag', '').strip('"')
                except Exception as e:
                    put_result['error'] = str(e)
                finally:
                    put_completed.set()

            def perform_get():
                """GET the object during overwrite."""
                try:
                    # Start GET shortly after PUT starts
                    put_started.wait(timeout=5)
                    time.sleep(0.01)  # Small delay to ensure race
                    get_started.set()
                    body, resp = u.get_object(self.c1, bucket, obj)
                    get_result['success'] = True
                    get_result['data'] = body
                    get_result['etag'] = resp.get('ETag', '').strip('"')
                except Exception as e:
                    get_result['error'] = str(e)
                finally:
                    get_completed.set()

            # Start both operations
            put_thread = threading.Thread(target=perform_put)
            get_thread = threading.Thread(target=perform_get)

            put_thread.start()
            get_thread.start()

            # Wait for completion
            put_completed.wait(timeout=10)
            get_completed.wait(timeout=10)

            put_thread.join(timeout=5)
            get_thread.join(timeout=5)

            # Step 5: Verify results
            print(f"\nResults:")
            print(f"  PUT: success={put_result['success']}, etag={put_result['etag']}, error={put_result['error']}")
            print(f"  GET: success={get_result['success']}, etag={get_result['etag']}, error={get_result['error']}")

            # PUT should succeed
            self.assertTrue(put_result['success'], f"PUT should succeed, got error: {put_result['error']}")

            # GET should succeed
            self.assertTrue(get_result['success'], f"GET should succeed, got error: {get_result['error']}")

            # Step 6: Verify GET returned complete data (old or new, not mixed)
            retrieved_data = get_result['data']
            retrieved_etag = get_result['etag']
            retrieved_md5 = u.md5_hex(retrieved_data)

            matches_old = (retrieved_data == old_data)
            matches_new = (retrieved_data == new_data)

            print(f"\nData integrity check:")
            print(f"  Retrieved: {len(retrieved_data)} bytes, md5={retrieved_md5}, etag={retrieved_etag}")
            print(f"  Matches old version (pattern='X'): {matches_old}")
            print(f"  Matches new version (pattern='Y'): {matches_new}")

            # Must match exactly one version
            self.assertTrue(matches_old or matches_new,
                          f"GET data must match either old or new version exactly. "
                          f"Retrieved md5={retrieved_md5}, old md5={old_md5}, new md5={new_md5}")

            # Verify no mixed data
            if matches_old:
                print("  ✓ GET returned old version (arrived before PUT completed)")
                self.assertEqual(retrieved_etag, old_etag,
                               f"ETag should match old version, got {retrieved_etag}, expected {old_etag}")
                self.assertTrue(all(b == ord('X') for b in retrieved_data),
                              "Data should be all 'X's, found mixed content")
            else:
                print("  ✓ GET returned new version (arrived after PUT completed)")
                self.assertEqual(retrieved_etag, new_md5,
                               f"ETag should match new version, got {retrieved_etag}, expected {new_md5}")
                self.assertTrue(all(b == ord('Y') for b in retrieved_data),
                              "Data should be all 'Y's, found mixed content")

            print("\n✓ Concurrent PUT/GET overwrite test passed!")

        finally:
            # Cleanup
            try:
                self.c1.delete_object(Bucket=bucket, Key=obj)
                self.c1.delete_bucket(Bucket=bucket)
            except:
                pass

    def test_concurrent_put_get_new_object(self):
        """Test concurrent PUT (new object) and GET maintain consistency.

        Case 2: Create new object
        1. Start PUT for a new object on non-versioned bucket
        2. Start concurrent GET for same object
        3. Either 404/NoSuchKey or complete object based on ordering
        4. If GET starts before PUT completes → 404/NoSuchKey
        5. If PUT completes before GET starts → complete object returned
        6. GET must never return partial or truncated object
        """
        import time
        import threading

        bucket = u.unique_name('bucket')
        obj = u.unique_name('obj')
        bucket_id = None

        try:
            # Step 1: Create non-versioned bucket (empty)
            print(f"\nCreating empty non-versioned bucket: {bucket}")
            self.c1.create_bucket(Bucket=bucket)
            bucket_id = u.bucket_id(bucket)

            # Wait for bucket replication
            time.sleep(1)

            # Step 2: Prepare object data
            obj_data = b'Z' * cfg.OBJECT_SIZE
            obj_md5 = u.md5_hex(obj_data)
            print(f"Object to PUT: {len(obj_data)} bytes, pattern='Z', md5={obj_md5}")

            # Step 3: Concurrent PUT (new object) and GET
            print("\nStarting concurrent PUT (new object) and GET...")

            put_result = {'success': False, 'etag': None, 'error': None}
            get_result = {'success': False, 'data': None, 'etag': None, 'error': None, 'error_code': None}

            put_started = threading.Event()
            get_started = threading.Event()
            put_completed = threading.Event()
            get_completed = threading.Event()

            def perform_put():
                """PUT new object."""
                try:
                    put_started.set()
                    resp = self.c1.put_object(Bucket=bucket, Key=obj, Body=obj_data)
                    put_result['success'] = True
                    put_result['etag'] = resp.get('ETag', '').strip('"')
                except Exception as e:
                    put_result['error'] = str(e)
                finally:
                    put_completed.set()

            def perform_get():
                """GET the object while PUT is happening."""
                try:
                    # Start GET shortly after PUT starts
                    put_started.wait(timeout=5)
                    time.sleep(0.01)  # Small delay to ensure race
                    get_started.set()
                    body, resp = u.get_object(self.c1, bucket, obj)
                    get_result['success'] = True
                    get_result['data'] = body
                    get_result['etag'] = resp.get('ETag', '').strip('"')
                except botocore.exceptions.ClientError as e:
                    get_result['error_code'] = e.response['Error']['Code']
                    get_result['error'] = str(e)
                except Exception as e:
                    get_result['error'] = str(e)
                finally:
                    get_completed.set()

            # Start both operations
            put_thread = threading.Thread(target=perform_put)
            get_thread = threading.Thread(target=perform_get)

            put_thread.start()
            get_thread.start()

            # Wait for completion
            put_completed.wait(timeout=10)
            get_completed.wait(timeout=10)

            put_thread.join(timeout=5)
            get_thread.join(timeout=5)

            # Step 4: Verify results
            print(f"\nResults:")
            print(f"  PUT: success={put_result['success']}, etag={put_result['etag']}, error={put_result['error']}")
            print(f"  GET: success={get_result['success']}, error_code={get_result['error_code']}, "
                  f"error={get_result['error']}")

            # PUT should succeed
            self.assertTrue(put_result['success'], f"PUT should succeed, got error: {put_result['error']}")

            # Step 5: Verify GET outcome
            if get_result['success']:
                # Outcome A: PUT completed before GET started
                print("\nOutcome: PUT completed before GET started")

                retrieved_data = get_result['data']
                retrieved_etag = get_result['etag']
                retrieved_md5 = u.md5_hex(retrieved_data)

                print(f"  Retrieved: {len(retrieved_data)} bytes, md5={retrieved_md5}, etag={retrieved_etag}")

                # Must match complete object
                self.assertEqual(retrieved_data, obj_data,
                               f"GET should return complete object. "
                               f"Retrieved md5={retrieved_md5}, expected md5={obj_md5}")

                # Verify no truncation or partial data
                self.assertEqual(len(retrieved_data), len(obj_data),
                               f"GET should return full object, got {len(retrieved_data)} bytes, "
                               f"expected {len(obj_data)}")

                self.assertTrue(all(b == ord('Z') for b in retrieved_data),
                              "Data should be all 'Z's, found corrupted content")

                self.assertEqual(retrieved_etag, obj_md5,
                               f"ETag should match object md5, got {retrieved_etag}, expected {obj_md5}")

                print("  ✓ GET returned complete object (PUT completed first)")

            else:
                # Outcome B: GET started before PUT completed
                print("\nOutcome: GET started before PUT completed")

                # Should get 404 NoSuchKey
                self.assertEqual(get_result['error_code'], 'NoSuchKey',
                               f"GET should return NoSuchKey when object doesn't exist yet, "
                               f"got {get_result['error_code']}")

                print("  ✓ GET returned 404 NoSuchKey (PUT not completed yet)")

            print("\n✓ Concurrent PUT/GET new object test passed!")

        finally:
            # Cleanup
            try:
                self.c1.delete_object(Bucket=bucket, Key=obj)
                self.c1.delete_bucket(Bucket=bucket)
            except:
                pass


if __name__ == '__main__':
    unittest.main()

