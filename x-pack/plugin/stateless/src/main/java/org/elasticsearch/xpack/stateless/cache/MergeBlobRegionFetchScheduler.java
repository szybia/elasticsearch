/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.RatioValue;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.function.Consumer;

/// Bounds how many merge blob regions are prefetched at a time across all shards of a search node, so that merge blob prefetching
/// leaves slots of the [SearchCommitPrefetcher.PrefetchExecutor] free for commit prefetching. Regions are held back before they are
/// allocated in the cache, so this also bounds how many merge blob regions are reserved in the cache at a time.
public class MergeBlobRegionFetchScheduler implements StatelessSharedBlobCacheService.RegionFetchScheduler {

    /// Share of the [SearchCommitPrefetcher.PrefetchExecutor] slots that merge blob regions may use at a time.
    public static final Setting<RatioValue> PREFETCH_SLOTS_RATIO_SETTING = Setting.ratioSetting(
        "stateless.search.prefetch_merge_blobs.prefetch_slots_ratio",
        RatioValue.ofPercent(75),
        Setting.Property.NodeScope
    );

    private final ThrottledTaskRunner runner;

    public MergeBlobRegionFetchScheduler(Settings settings, ThreadPool threadPool) {
        final int maxConcurrentRegions = Math.max(
            1,
            (int) (SearchCommitPrefetcher.PrefetchExecutor.maxRunningTasks(threadPool) * PREFETCH_SLOTS_RATIO_SETTING.get(settings).getAsRatio())
        );
        // generic, because the region fetch may evict regions from the cache, which takes a lock
        this.runner = new ThrottledTaskRunner(
            MergeBlobRegionFetchScheduler.class.getSimpleName(),
            maxConcurrentRegions,
            threadPool.generic()
        );
    }

    @Override
    public void schedule(long regionBlobOffset, Consumer<ActionListener<Boolean>> regionFetch, ActionListener<Boolean> listener) {
        runner.enqueueTask(new ActionListener<>() {
            @Override
            public void onResponse(Releasable releasable) {
                ActionListener.run(ActionListener.releaseAfter(listener, releasable), regionFetch::accept);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        });
    }
}
