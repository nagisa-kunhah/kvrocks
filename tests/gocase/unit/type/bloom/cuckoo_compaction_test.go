/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package bloom

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func getCFInfoMap(t *testing.T, ctx context.Context, rdb *redis.Client, key string) map[string]int64 {
	t.Helper()
	raw, err := rdb.Do(ctx, "cf.info", key).Result()
	require.NoError(t, err)
	out := make(map[string]int64)
	switch v := raw.(type) {
	case map[interface{}]interface{}:
		for k, val := range v {
			out[fmt.Sprint(k)] = val.(int64)
		}
	case []interface{}:
		require.Equal(t, 0, len(v)%2)
		for i := 0; i < len(v); i += 2 {
			out[fmt.Sprint(v[i])] = v[i+1].(int64)
		}
	default:
		t.Fatalf("unexpected CF.INFO response type %T: %#v", raw, raw)
	}
	return out
}

func TestCuckooFilterCompaction(t *testing.T) {
	configOptions := []util.ConfigOptions{
		{
			Name:    "txn-context-enabled",
			Options: []string{"yes", "no"},
		},
	}

	configsMatrix, err := util.GenerateConfigsMatrix(configOptions)
	require.NoError(t, err)

	for _, configs := range configsMatrix {
		testCuckooCompactionStandalone(t, configs)
	}
}

func testCuckooCompactionStandalone(t *testing.T, configs util.KvrocksServerConfigs) {
	srv := util.StartServer(t, configs)
	defer srv.Close()
	ctx := context.Background()
	rdb := srv.NewClient()
	defer func() { require.NoError(t, rdb.Close()) }()

	t.Run("CF.COMPACT argument, missing key, wrong type, and single-filter no-op", func(t *testing.T) {
		require.Error(t, rdb.Do(ctx, "cf.compact").Err())
		require.Error(t, rdb.Do(ctx, "cf.compact", "k1", "extra").Err())
		require.ErrorContains(t, rdb.Do(ctx, "cf.compact", "cf_missing_key").Err(), "Not found")

		require.NoError(t, rdb.Set(ctx, "cf_wrong_type", "str", 0).Err())
		requireWrongType(t, rdb.Do(ctx, "cf.compact", "cf_wrong_type").Err())

		require.NoError(t, rdb.Do(ctx, "cf.reserve", "cf_single", 64).Err())
		require.Equal(t, "OK", rdb.Do(ctx, "cf.compact", "cf_single").Val())
		info := getCFInfoMap(t, ctx, rdb, "cf_single")
		require.Equal(t, int64(1), info["Number of filters"])
	})

	t.Run("CF.DEL O(1) fast path collapses filters immediately and preserves TTL", func(t *testing.T) {
		key := "cf_fast_path_del"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, 64, "BUCKETSIZE", 2, "EXPANSION", 2).Err())
		items := make([]string, 0, 500)
		for i := 0; i < 500; i++ {
			item := fmt.Sprintf("fp_%d", i)
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, item).Val())
			items = append(items, item)
		}
		infoBefore := getCFInfoMap(t, ctx, rdb, key)
		require.GreaterOrEqual(t, infoBefore["Number of filters"], int64(3))

		require.NoError(t, rdb.PExpire(ctx, key, 10*time.Minute).Err())

		for _, item := range items {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, item).Val())
		}

		// Synchronous O(1) fast path: immediately collapsed to 1 filter on the last delete.
		infoAfter := getCFInfoMap(t, ctx, rdb, key)
		require.Equal(t, int64(1), infoAfter["Number of filters"])
		require.Equal(t, int64(0), infoAfter["Number of items inserted"])
		require.Equal(t, int64(len(items)), infoAfter["Number of items deleted"])
		require.Greater(t, rdb.PTTL(ctx, key).Val(), 5*time.Minute)
	})

	t.Run("CF.COMPACT shrinks multi-layer filter, preserves duplicates, TTL, and RedisBloom CF.INFO schema", func(t *testing.T) {
		key := "cf_manual_compact"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, 64, "BUCKETSIZE", 2, "EXPANSION", 2).Err())

		var fillers []string
		for i := 0; i < 320; i++ {
			item := fmt.Sprintf("item_%d", i)
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, item).Val())
			fillers = append(fillers, item)
		}
		// Add 4 duplicate copies after expansion so copies sit in tail layers.
		const dupItem = "dup_item_preserve"
		for c := 0; c < 4; c++ {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, dupItem).Val())
		}
		dupCountBefore := rdb.Do(ctx, "cf.count", key, dupItem).Val().(int64)
		require.GreaterOrEqual(t, dupCountBefore, int64(4))

		require.NoError(t, rdb.PExpire(ctx, key, 10*time.Minute).Err())

		var live []string
		deletedCount := int64(0)
		for i, item := range fillers {
			if i%9 == 0 {
				live = append(live, item)
			} else {
				require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, item).Val())
				deletedCount++
			}
		}

		infoBefore := getCFInfoMap(t, ctx, rdb, key)
		require.GreaterOrEqual(t, infoBefore["Number of filters"], int64(2))

		require.Equal(t, "OK", rdb.Do(ctx, "cf.compact", key).Val())

		require.Eventually(t, func() bool {
			info := getCFInfoMap(t, ctx, rdb, key)
			return info["Number of filters"] == 1
		}, 10*time.Second, 25*time.Millisecond)

		infoAfter := getCFInfoMap(t, ctx, rdb, key)
		// CF.INFO must remain strictly RedisBloom-compatible (8 standard fields only).
		require.Len(t, infoAfter, 8)
		require.Equal(t, int64(1), infoAfter["Number of filters"])
		require.Less(t, infoAfter["Size"], infoBefore["Size"])
		require.Equal(t, infoBefore["Number of items inserted"], infoAfter["Number of items inserted"])
		require.Equal(t, deletedCount, infoAfter["Number of items deleted"])
		require.Greater(t, rdb.PTTL(ctx, key).Val(), 5*time.Minute)

		for _, item := range live {
			require.Equal(t, true, rdb.Do(ctx, "cf.exists", key, item).Val())
		}
		require.Equal(t, dupCountBefore, rdb.Do(ctx, "cf.count", key, dupItem).Val().(int64))
		for c := int64(0); c < dupCountBefore; c++ {
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, dupItem).Val())
		}
		require.Equal(t, int64(0), rdb.Do(ctx, "cf.del", key, dupItem).Val())

		// Diagnostic INFO stats counters should report at least one shrunk compaction.
		shrunkStr := util.FindInfoEntry(rdb, "cuckoo_compaction_shrunk", "stats")
		shrunkVal, err := strconv.ParseInt(shrunkStr, 10, 64)
		require.NoError(t, err)
		require.GreaterOrEqual(t, shrunkVal, int64(1))
	})

	t.Run("CF.DEL automatically triggers background compaction without CF.COMPACT", func(t *testing.T) {
		key := "cf_auto_compact"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, 64, "BUCKETSIZE", 2, "EXPANSION", 2).Err())
		var items []string
		for i := 0; i < 500; i++ {
			item := fmt.Sprintf("auto_%d", i)
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, item).Val())
			items = append(items, item)
		}
		require.GreaterOrEqual(t, getCFInfoMap(t, ctx, rdb, key)["Number of filters"], int64(3))

		var live []string
		for i, item := range items {
			if i%10 == 0 {
				live = append(live, item)
			} else {
				require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, item).Val())
			}
		}

		// No CF.COMPACT called: debounce + cron auto-compaction should shrink n_filters to 1.
		require.Eventually(t, func() bool {
			return getCFInfoMap(t, ctx, rdb, key)["Number of filters"] == 1
		}, 10*time.Second, 50*time.Millisecond)

		for _, item := range live {
			require.Equal(t, true, rdb.Do(ctx, "cf.exists", key, item).Val())
		}
	})

	t.Run("Concurrent MULTI/EXEC and CF.EXISTS remain consistent during CF.COMPACT", func(t *testing.T) {
		key := "cf_concurrent_txn"
		require.NoError(t, rdb.Do(ctx, "cf.reserve", key, 256, "BUCKETSIZE", 2, "EXPANSION", 2).Err())
		var items []string
		for i := 0; i < 1200; i++ {
			item := fmt.Sprintf("txn_item_%d", i)
			require.Equal(t, int64(1), rdb.Do(ctx, "cf.add", key, item).Val())
			items = append(items, item)
		}
		var live []string
		for i, item := range items {
			if i%10 == 0 {
				live = append(live, item)
			} else {
				require.Equal(t, int64(1), rdb.Do(ctx, "cf.del", key, item).Val())
			}
		}
		require.GreaterOrEqual(t, getCFInfoMap(t, ctx, rdb, key)["Number of filters"], int64(2))

		var wg sync.WaitGroup
		errCh := make(chan error, 4)

		wg.Add(1)
		go func() {
			defer wg.Done()
			c := srv.NewClient()
			defer func() { _ = c.Close() }()
			for i := 0; i < 50; i++ {
				pipe := c.TxPipeline()
				pipe.Set(ctx, fmt.Sprintf("tx_k_%d", i), "v", 0)
				pipe.Incr(ctx, "tx_counter")
				if _, err := pipe.Exec(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			c := srv.NewClient()
			defer func() { _ = c.Close() }()
			for round := 0; round < 20; round++ {
				for _, item := range live[:20] {
					val, err := c.Do(ctx, "cf.exists", key, item).Bool()
					if err != nil {
						errCh <- err
						return
					}
					if !val {
						errCh <- fmt.Errorf("missing live item %s during compaction", item)
						return
					}
				}
			}
		}()

		require.Equal(t, "OK", rdb.Do(ctx, "cf.compact", key).Val())
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}

		require.Eventually(t, func() bool {
			return getCFInfoMap(t, ctx, rdb, key)["Number of filters"] == 1
		}, 10*time.Second, 25*time.Millisecond)
		require.Equal(t, "50", rdb.Get(ctx, "tx_counter").Val())
		for _, item := range live {
			require.Equal(t, true, rdb.Do(ctx, "cf.exists", key, item).Val())
		}
	})
}

func TestCuckooFilterCompactionReplicationWithTTL(t *testing.T) {
	ctx := context.Background()
	master := util.StartServer(t, map[string]string{})
	defer master.Close()
	masterClient := master.NewClient()
	defer func() { require.NoError(t, masterClient.Close()) }()

	replica := util.StartServer(t, map[string]string{})
	defer replica.Close()
	replicaClient := replica.NewClient()
	defer func() { require.NoError(t, replicaClient.Close()) }()

	require.NoError(t, replicaClient.SlaveOf(ctx, master.Host(), fmt.Sprintf("%d", master.Port())).Err())
	util.WaitForSync(t, replicaClient)

	key := "cf_repl_ttl"
	require.NoError(t, masterClient.Do(ctx, "cf.reserve", key, 64, "BUCKETSIZE", 2, "EXPANSION", 2).Err())
	var items []string
	for i := 0; i < 300; i++ {
		item := fmt.Sprintf("repl_item_%d", i)
		require.Equal(t, int64(1), masterClient.Do(ctx, "cf.add", key, item).Val())
		items = append(items, item)
	}
	require.NoError(t, masterClient.PExpire(ctx, key, 10*time.Minute).Err())

	var live []string
	for i, item := range items {
		if i%10 == 0 {
			live = append(live, item)
		} else {
			require.Equal(t, int64(1), masterClient.Do(ctx, "cf.del", key, item).Val())
		}
	}

	// Read-only replica must reject CF.COMPACT.
	util.WaitForOffsetSync(t, masterClient, replicaClient, 5*time.Second)
	require.ErrorContains(t, replicaClient.Do(ctx, "cf.compact", key).Err(), "READONLY")

	require.Equal(t, "OK", masterClient.Do(ctx, "cf.compact", key).Val())
	require.Eventually(t, func() bool {
		return getCFInfoMap(t, ctx, masterClient, key)["Number of filters"] == 1
	}, 10*time.Second, 25*time.Millisecond)

	util.WaitForOffsetSync(t, masterClient, replicaClient, 5*time.Second)

	masterInfo := getCFInfoMap(t, ctx, masterClient, key)
	replicaInfo := getCFInfoMap(t, ctx, replicaClient, key)
	require.Equal(t, masterInfo, replicaInfo)
	require.Greater(t, replicaClient.PTTL(ctx, key).Val(), 5*time.Minute)
	for _, item := range live {
		require.Equal(t, true, replicaClient.Do(ctx, "cf.exists", key, item).Val())
	}
}

func TestCuckooFilterCompactionClusterRawKVSlotMigrationWithTTL(t *testing.T) {
	ctx := context.Background()

	node0 := util.StartServer(t, map[string]string{
		"cluster-enabled": "yes",
		"migrate-type":    "raw-key-value",
	})
	defer node0.Close()
	c0 := node0.NewClient()
	defer func() { require.NoError(t, c0.Close()) }()

	node1 := util.StartServer(t, map[string]string{
		"cluster-enabled": "yes",
		"migrate-type":    "raw-key-value",
	})
	defer node1.Close()
	c1 := node1.NewClient()
	defer func() { require.NoError(t, c1.Close()) }()

	id0 := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx00"
	id1 := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx01"
	require.NoError(t, c0.Do(ctx, "clusterx", "SETNODEID", id0).Err())
	require.NoError(t, c1.Do(ctx, "clusterx", "SETNODEID", id1).Err())

	clusterNodes := fmt.Sprintf("%s %s %d master - 0-100\n%s %s %d master - 101-16383",
		id0, node0.Host(), node0.Port(), id1, node1.Host(), node1.Port())
	require.NoError(t, c0.Do(ctx, "clusterx", "SETNODES", clusterNodes, "1").Err())
	require.NoError(t, c1.Do(ctx, "clusterx", "SETNODES", clusterNodes, "1").Err())

	key := util.SlotTable[1]
	require.NoError(t, c0.Do(ctx, "cf.reserve", key, 64, "BUCKETSIZE", 2, "EXPANSION", 2).Err())
	var items []string
	for i := 0; i < 300; i++ {
		item := fmt.Sprintf("slot_item_%d", i)
		require.Equal(t, int64(1), c0.Do(ctx, "cf.add", key, item).Val())
		items = append(items, item)
	}
	require.NoError(t, c0.PExpire(ctx, key, 10*time.Minute).Err())

	var live []string
	for i, item := range items {
		if i%10 == 0 {
			live = append(live, item)
		} else {
			require.Equal(t, int64(1), c0.Do(ctx, "cf.del", key, item).Val())
		}
	}

	require.Equal(t, "OK", c0.Do(ctx, "cf.compact", key).Val())
	require.Eventually(t, func() bool {
		return getCFInfoMap(t, ctx, c0, key)["Number of filters"] == 1
	}, 10*time.Second, 25*time.Millisecond)
	infoBeforeMigrate := getCFInfoMap(t, ctx, c0, key)

	// Migrate slot 1 from node0 to node1 using raw-key-value migration.
	require.Equal(t, "OK", c0.Do(ctx, "clusterx", "migrate", 1, id1).Val())
	require.Eventually(t, func() bool {
		info, err := c0.ClusterInfo(ctx).Result()
		if err != nil {
			return false
		}
		return util.FindInfoEntry(c0, "migrating_state", "cluster") == "success" ||
			(info != "" && c1.Do(ctx, "cf.info", key).Err() == nil)
	}, 10*time.Second, 50*time.Millisecond)

	// Wait until migration completes and verify destination node1 has intact shrunk filter + TTL.
	require.Eventually(t, func() bool {
		res, err := c0.ClusterInfo(ctx).Result()
		return err == nil && len(res) > 0 && c1.Do(ctx, "cf.info", key).Err() == nil
	}, 10*time.Second, 50*time.Millisecond)

	infoOnDst := getCFInfoMap(t, ctx, c1, key)
	require.Equal(t, infoBeforeMigrate, infoOnDst)
	require.Greater(t, c1.PTTL(ctx, key).Val(), 5*time.Minute)
	for _, item := range live {
		require.Equal(t, true, c1.Do(ctx, "cf.exists", key, item).Val())
	}
}
